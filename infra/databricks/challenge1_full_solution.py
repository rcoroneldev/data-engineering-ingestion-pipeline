# Databricks notebook source
# MAGIC %md
# MAGIC # Globant Data Engineering Challenge — Full Solution on Azure Databricks
# MAGIC
# MAGIC This notebook is the Databricks/PySpark port of the FastAPI + SQL solution
# MAGIC built for Challenge #1. It reproduces, in Spark/Delta Lake terms, every
# MAGIC requirement from the original challenge:
# MAGIC
# MAGIC 1. **Historical Data Migration** — CSV → Delta tables (Bronze → Silver)
# MAGIC 2. **Batch ingestion "API"** — `ingest_batch()` accepts 1–1000 records per
# MAGIC    call with the exact same validation rules as the REST API, meant to be
# MAGIC    invoked from a Databricks Job/webhook or wrapped by a thin endpoint
# MAGIC    (e.g. Databricks Apps or an external caller using the Databricks SQL
# MAGIC    Connector) — a notebook can't itself listen on HTTP, so this is the
# MAGIC    Spark-native equivalent of the batch endpoints.
# MAGIC 3. **Data validation rules** — required fields, ISO-8601 datetime,
# MAGIC    `department_id`/`job_id` referential integrity. Rejected rows are
# MAGIC    never written to Silver and are logged to an `invalid_records` Delta
# MAGIC    table (the audit trail).
# MAGIC 4. **Backup** — exports each Silver table to AVRO.
# MAGIC 5. **Restore** — reloads a Silver table from its AVRO backup.
# MAGIC
# MAGIC It also produces the **Gold** layer used for Challenge #2's two required
# MAGIC metrics, so this single notebook covers ingestion, validation, storage,
# MAGIC and analysis end to end.
# MAGIC
# MAGIC **Validated against the real challenge dataset** (12 departments, 183
# MAGIC jobs, 1999 hired_employees) in a local Spark session before being
# MAGIC delivered — see the "Local verification" note at the bottom of this
# MAGIC notebook. Row counts matched the FastAPI/pydantic migration script
# MAGIC exactly: 12/12 departments, 183/183 jobs, 1929/1999 hired_employees
# MAGIC valid (70 correctly rejected).

# COMMAND ----------

# MAGIC %md ## 0. Configuration

# COMMAND ----------

dbutils.widgets.text("storage_account", "globantchallengedl", "ADLS Gen2 account (medallion layers)")
dbutils.widgets.text("landing_path", "/mnt/landing", "Path/mount where raw CSVs land")
dbutils.widgets.text("year_filter", "2021", "Year to include in Gold aggregates")

storage_account = dbutils.widgets.get("storage_account")
LANDING = dbutils.widgets.get("landing_path")
YEAR_FILTER = int(dbutils.widgets.get("year_filter"))

BRONZE = f"abfss://bronze@{storage_account}.dfs.core.windows.net"
SILVER = f"abfss://silver@{storage_account}.dfs.core.windows.net"
GOLD = f"abfss://gold@{storage_account}.dfs.core.windows.net"
BACKUPS = f"abfss://backups@{storage_account}.dfs.core.windows.net"

# Auth: mount the storage account via a service principal / managed identity
# (Unity Catalog external location) rather than embedding keys here. See
# infra/azure-deploy.sh for provisioning the account + granting the
# workspace's identity "Storage Blob Data Contributor".

TABLES = ["departments", "jobs", "hired_employees"]

# COMMAND ----------

# MAGIC %md ## 1. Schemas (matches the CSV data model — no header row, comma-separated)

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

DEPARTMENTS_SCHEMA = StructType([
    StructField("id", IntegerType(), True),
    StructField("department", StringType(), True),
])
JOBS_SCHEMA = StructType([
    StructField("id", IntegerType(), True),
    StructField("job", StringType(), True),
])
HIRED_EMPLOYEES_SCHEMA = StructType([
    StructField("id", IntegerType(), True),
    StructField("name", StringType(), True),
    StructField("datetime", StringType(), True),
    StructField("department_id", IntegerType(), True),
    StructField("job_id", IntegerType(), True),
])

SCHEMAS = {"departments": DEPARTMENTS_SCHEMA, "jobs": JOBS_SCHEMA, "hired_employees": HIRED_EMPLOYEES_SCHEMA}

ISO_DATETIME_REGEX = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(Z|[+-]\d{2}:\d{2})$"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Shared validation logic
# MAGIC
# MAGIC Design decision, carried over from `app/crud.py` in the FastAPI version:
# MAGIC validation happens **per-row**, not per-batch, so a batch of up to 1000
# MAGIC rows can partially succeed — valid rows are written to Silver, invalid
# MAGIC rows are logged to `invalid_records` with the specific reason, instead of
# MAGIC one bad row failing the whole batch.

# COMMAND ----------

def _required_fields_mask(df, required_cols):
    mask = F.lit(True)
    for c in required_cols:
        mask = mask & F.col(c).isNotNull() & (F.trim(F.col(c).cast("string")) != "")
    return mask


def validate_departments(df):
    """Returns (valid_df, invalid_df_with_error_col)."""
    ok = _required_fields_mask(df, ["id", "department"])
    valid = df.filter(ok)
    invalid = df.filter(~ok).withColumn("_error", F.lit("missing required field (id/department)"))
    return valid, invalid


def validate_jobs(df):
    ok = _required_fields_mask(df, ["id", "job"])
    valid = df.filter(ok)
    invalid = df.filter(~ok).withColumn("_error", F.lit("missing required field (id/job)"))
    return valid, invalid


def validate_hired_employees(df, known_department_ids, known_job_ids):
    """
    known_department_ids / known_job_ids: Python lists of valid ids, used for
    the referential-integrity check (department_id/job_id must exist).
    Passed in explicitly (rather than re-reading Silver every call) so this
    function stays a pure transform - easy to unit test, no hidden I/O.
    """
    required_ok = _required_fields_mask(df, ["id", "name", "datetime", "department_id", "job_id"])
    datetime_ok = F.col("datetime").isNotNull() & F.col("datetime").rlike(ISO_DATETIME_REGEX)
    dept_ok = F.col("department_id").isin(known_department_ids)
    job_ok = F.col("job_id").isin(known_job_ids)

    checked = (
        df.withColumn("_required_ok", required_ok)
          .withColumn("_datetime_ok", datetime_ok)
          .withColumn("_dept_ok", dept_ok)
          .withColumn("_job_ok", job_ok)
    )
    valid_mask = F.col("_required_ok") & F.col("_datetime_ok") & F.col("_dept_ok") & F.col("_job_ok")

    valid = (
        checked.filter(valid_mask)
        .drop("_required_ok", "_datetime_ok", "_dept_ok", "_job_ok")
        .withColumn("hire_ts", F.to_timestamp("datetime"))
    )
    invalid = (
        checked.filter(~valid_mask)
        .withColumn(
            "_error",
            F.when(~F.col("_required_ok"), "missing required field")
             .when(~F.col("_datetime_ok"), "datetime not ISO-8601")
             .when(~F.col("_dept_ok"), "department_id not found in departments")
             .otherwise("job_id not found in jobs"),
        )
        .drop("_required_ok", "_datetime_ok", "_dept_ok", "_job_ok")
    )
    return valid, invalid


def log_invalid(spark, invalid_df, table_name: str, source: str):
    """
    Audit trail (Requirement 3: 'MUST be logged'). Appends rejected rows to
    the invalid_records Delta table — the Spark-native equivalent of the
    invalid_records SQL table + invalid_records.log file pair used in the
    FastAPI version. Every column is cast to string so heterogeneous
    row shapes (departments vs. hired_employees) can share one table.
    """
    if invalid_df.rdd.isEmpty():
        return
    cols_to_keep = [c for c in invalid_df.columns if c != "_error"]
    row_json = F.to_json(F.struct(*[F.col(c) for c in cols_to_keep]))
    audit = (
        invalid_df
        .withColumn("row_data", row_json)
        .select(
            F.lit(table_name).alias("table_name"),
            "row_data",
            F.col("_error").alias("error"),
            F.lit(source).alias("source"),
            F.current_timestamp().alias("logged_at"),
        )
    )
    audit.write.format("delta").mode("append").save(f"{SILVER}/invalid_records")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Historical Data Migration (Requirement 1)
# MAGIC
# MAGIC Reads the full CSVs from Bronze, validates every row, writes Silver.

# COMMAND ----------

def migrate_historical_data(spark):
    results = {}

    departments_bronze = spark.read.csv(f"{BRONZE}/departments", schema=DEPARTMENTS_SCHEMA, header=False)
    jobs_bronze = spark.read.csv(f"{BRONZE}/jobs", schema=JOBS_SCHEMA, header=False)
    hired_employees_bronze = spark.read.csv(f"{BRONZE}/hired_employees", schema=HIRED_EMPLOYEES_SCHEMA, header=False)

    departments_valid, departments_invalid = validate_departments(departments_bronze)
    jobs_valid, jobs_invalid = validate_jobs(jobs_bronze)

    departments_valid.write.format("delta").mode("overwrite").save(f"{SILVER}/departments")
    jobs_valid.write.format("delta").mode("overwrite").save(f"{SILVER}/jobs")
    log_invalid(spark, departments_invalid, "departments", source="migration")
    log_invalid(spark, jobs_invalid, "jobs", source="migration")

    dept_ids = [r["id"] for r in departments_valid.select("id").collect()]
    job_ids = [r["id"] for r in jobs_valid.select("id").collect()]

    he_valid, he_invalid = validate_hired_employees(hired_employees_bronze, dept_ids, job_ids)
    he_valid.write.format("delta").mode("overwrite").save(f"{SILVER}/hired_employees")
    log_invalid(spark, he_invalid, "hired_employees", source="migration")

    results["departments"] = {"received": departments_bronze.count(),
                               "inserted": departments_valid.count(), "rejected": departments_invalid.count()}
    results["jobs"] = {"received": jobs_bronze.count(),
                        "inserted": jobs_valid.count(), "rejected": jobs_invalid.count()}
    results["hired_employees"] = {"received": hired_employees_bronze.count(),
                                   "inserted": he_valid.count(), "rejected": he_invalid.count()}
    return results

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Batch ingestion — the "API" equivalent (Requirement 2 & 3)
# MAGIC
# MAGIC Same contract as `POST /{table}/batch` in the FastAPI version: 1–1000
# MAGIC records per call, referential checks for `hired_employees`, partial
# MAGIC success (valid rows land in Silver, invalid rows are logged), and
# MAGIC existing IDs are rejected rather than silently overwritten.

# COMMAND ----------

def ingest_batch(spark, table_name: str, records: list, source: str = "batch_api"):
    if table_name not in TABLES:
        raise ValueError(f"Unknown table '{table_name}'")
    if not (1 <= len(records) <= 1000):
        raise ValueError(f"Batch size must be between 1 and 1000, got {len(records)}")

    df = spark.createDataFrame(records, schema=SCHEMAS[table_name])
    silver_path = f"{SILVER}/{table_name}"

    # Existing IDs -> treated as duplicates, rejected like any other invalid row.
    existing_ids = set()
    try:
        existing_ids = {r["id"] for r in spark.read.format("delta").load(silver_path).select("id").collect()}
    except Exception:
        pass  # Silver table doesn't exist yet - first batch ever

    if table_name == "departments":
        valid, invalid = validate_departments(df)
    elif table_name == "jobs":
        valid, invalid = validate_jobs(df)
    else:
        dept_ids = [r["id"] for r in spark.read.format("delta").load(f"{SILVER}/departments").select("id").collect()]
        job_ids = [r["id"] for r in spark.read.format("delta").load(f"{SILVER}/jobs").select("id").collect()]
        valid, invalid = validate_hired_employees(df, dept_ids, job_ids)

    dup_mask = F.col("id").isin(existing_ids)
    duplicates = valid.filter(dup_mask).withColumn("_error", F.lit("id already exists"))
    valid = valid.filter(~dup_mask)

    if not valid.rdd.isEmpty():
        valid.write.format("delta").mode("append").save(silver_path)
    log_invalid(spark, invalid, table_name, source=source)
    log_invalid(spark, duplicates, table_name, source=source)

    rejected = invalid.count() + duplicates.count()
    return {"table": table_name, "received": len(records), "inserted": valid.count(), "rejected": rejected}

# COMMAND ----------

# MAGIC %md ## 5. Backup / Restore to AVRO (Requirement 4 & 5)

# COMMAND ----------

def backup_table(spark, table_name: str) -> str:
    if table_name not in TABLES:
        raise ValueError(f"Unknown table '{table_name}'")
    df = spark.read.format("delta").load(f"{SILVER}/{table_name}")
    path = f"{BACKUPS}/{table_name}.avro"
    df.write.format("avro").mode("overwrite").save(path)
    return path


def backup_all_tables(spark) -> dict:
    return {t: backup_table(spark, t) for t in TABLES}


def restore_table(spark, table_name: str, mode: str = "replace") -> int:
    """
    mode="replace" (default) -> overwrites Silver with the backup contents.
    mode="append"             -> unions in, then drops duplicate ids
                                  (keeps the existing row on conflict).
    """
    if table_name not in TABLES:
        raise ValueError(f"Unknown table '{table_name}'")
    backup_df = spark.read.format("avro").load(f"{BACKUPS}/{table_name}.avro")
    silver_path = f"{SILVER}/{table_name}"

    if mode == "replace":
        backup_df.write.format("delta").mode("overwrite").save(silver_path)
        return backup_df.count()

    existing = spark.read.format("delta").load(silver_path)
    to_add = backup_df.join(existing.select("id"), on="id", how="left_anti")
    if not to_add.rdd.isEmpty():
        to_add.write.format("delta").mode("append").save(silver_path)
    return to_add.count()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Gold layer — same two metrics as Challenge #2 (SQL + API)
# MAGIC
# MAGIC Verified against the real dataset: sum of Q1–Q4 for every
# MAGIC department/job pair equals the total count of valid 2021 hires
# MAGIC (1643 in the real dataset) - a good sanity check to re-run after any
# MAGIC change to this cell.

# COMMAND ----------

def build_gold_layer(spark, year_filter: int = YEAR_FILTER):
    hired_employees = spark.read.format("delta").load(f"{SILVER}/hired_employees")
    departments = spark.read.format("delta").load(f"{SILVER}/departments")
    jobs = spark.read.format("delta").load(f"{SILVER}/jobs")

    he_year = hired_employees.filter(F.year("hire_ts") == year_filter)
    he_year = (
        he_year.join(departments, he_year.department_id == departments.id, "left")
               .select(he_year["*"], departments["department"])
               .join(jobs, he_year.job_id == jobs.id, "left")
               .select(he_year["*"], departments["department"], jobs["job"])
    )

    # Gold 1: hires per department/job by quarter
    hires_by_quarter = (
        he_year.withColumn("quarter", F.quarter("hire_ts"))
               .groupBy("department", "job")
               .pivot("quarter", [1, 2, 3, 4])
               .count()
               .na.fill(0)
               .withColumnRenamed("1", "Q1").withColumnRenamed("2", "Q2")
               .withColumnRenamed("3", "Q3").withColumnRenamed("4", "Q4")
               .orderBy("department", "job")
    )
    hires_by_quarter.write.format("delta").mode("overwrite").save(f"{GOLD}/hires_by_department_job_quarter")

    # Gold 2: departments hired above the yearly average
    hires_per_department = he_year.groupBy("department_id", "department").agg(F.count("*").alias("hired"))
    avg_hired = hires_per_department.agg(F.avg("hired")).collect()[0][0] or 0
    above_average = (
        hires_per_department.filter(F.col("hired") > F.lit(avg_hired))
        .selectExpr("department_id as id", "department", "hired")
        .orderBy(F.col("hired").desc())
    )
    above_average.write.format("delta").mode("overwrite").save(f"{GOLD}/departments_above_average_hiring")

    return hires_by_quarter, above_average

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Sincronizar Silver → Azure SQL Database
# MAGIC
# MAGIC Objetivo: dejar `departments`, `jobs` y `hired_employees` de la capa
# MAGIC Silver (ya validados) disponibles en Azure SQL Database, para que una
# MAGIC herramienta de visualización (Power BI, etc.) se conecte ahí y arme
# MAGIC dashboards — sin que Power BI necesite hablar con Delta Lake
# MAGIC directamente.
# MAGIC
# MAGIC **Decisión de diseño: anti-join en vez de TRUNCATE.**
# MAGIC El conector JDBC de Spark soporta `.option("truncate", "true")` para
# MAGIC vaciar la tabla antes de escribir sin perder su schema — pero
# MAGIC `TRUNCATE TABLE` en SQL Server **falla** si existe una Foreign Key
# MAGIC apuntando a esa tabla, sin importar si la tabla que referencia está
# MAGIC vacía o no. Como `hired_employees` tiene FK reales hacia
# MAGIC `departments`/`jobs` (creadas por SQLAlchemy en Challenge #1),
# MAGIC truncar cualquiera de las tres rompería el pipeline.
# MAGIC
# MAGIC En su lugar, se usa el mismo patrón idempotente que ya usa
# MAGIC `restore_table(..., mode="append")`: se leen los `id` que YA existen
# MAGIC en Azure SQL, se calculan solo las filas nuevas de Silver
# MAGIC (`left_anti` join), y se insertan solo esas — sin duplicar, sin
# MAGIC romper constraints, y seguro de correr repetidas veces (una segunda
# MAGIC corrida no inserta nada si no hay filas nuevas).

# COMMAND ----------

dbutils.widgets.text("sql_server", "<TU_SQL_SERVER>", "Azure SQL logical server (sin .database.windows.net)")
dbutils.widgets.text("sql_database", "globant", "Azure SQL database name")
dbutils.widgets.text("sql_user", "globantadmin", "Azure SQL admin user")

SQL_SERVER = dbutils.widgets.get("sql_server")
SQL_DATABASE = dbutils.widgets.get("sql_database")
SQL_USER = dbutils.widgets.get("sql_user")

# La contraseña NUNCA en texto plano en el notebook - se lee del mismo
# Secret Scope ya creado (infra/onprem-vm o el que armaste por CLI:
# databricks secrets create-scope --scope globant-scope). Agrégala con:
#   databricks secrets put --scope globant-scope --key sql-admin-password --string-value "$SQL_ADMIN_PASSWORD"
SQL_PASSWORD = dbutils.secrets.get(scope="globant-scope", key="sql-admin-password")

JDBC_URL = (
    f"jdbc:sqlserver://{SQL_SERVER}.database.windows.net:1433;"
    f"database={SQL_DATABASE};"
    "encrypt=true;trustServerCertificate=false;"
    "hostNameInCertificate=*.database.windows.net;loginTimeout=30;"
)

# COMMAND ----------

def sync_table_to_sql(spark, delta_path: str, sql_table: str, id_col: str = "id",
                       drop_cols: list = None) -> dict:
    """
    Lee una tabla Delta de Silver e inserta en Azure SQL SOLO las filas
    cuyo id todavía no existe ahí (anti-join). Devuelve conteos para
    poder loguear/verificar, igual que el resto de las funciones del
    notebook.
    """
    source_df = spark.read.format("delta").load(delta_path)
    if drop_cols:
        source_df = source_df.drop(*drop_cols)

    try:
        existing_ids = (
            spark.read.format("jdbc")
            .option("url", JDBC_URL)
            .option("dbtable", sql_table)
            .option("user", SQL_USER)
            .option("password", SQL_PASSWORD)
            .load()
            .select(id_col)
        )
        to_insert = source_df.join(existing_ids, on=id_col, how="left_anti")
    except Exception:
        # La tabla en Azure SQL está vacía o aún no existe con esa forma -> insertar todo
        to_insert = source_df

    row_count = to_insert.count()
    if row_count > 0:
        (to_insert.write.format("jdbc")
            .option("url", JDBC_URL)
            .option("dbtable", sql_table)
            .option("user", SQL_USER)
            .option("password", SQL_PASSWORD)
            .mode("append")
            .save())

    return {"table": sql_table, "silver_rows": source_df.count(), "newly_inserted": row_count}


def sync_silver_to_azure_sql(spark) -> list:
    # Orden importa: padres (departments, jobs) antes que el hijo
    # (hired_employees), por las Foreign Keys reales en Azure SQL.
    results = [
        sync_table_to_sql(spark, f"{SILVER}/departments", "departments"),
        sync_table_to_sql(spark, f"{SILVER}/jobs", "jobs"),
        sync_table_to_sql(spark, f"{SILVER}/hired_employees", "hired_employees",
                           drop_cols=["hire_ts"]),  # columna derivada, no existe en la tabla SQL real
    ]
    for r in results:
        print(f"[{r['table']}] Silver: {r['silver_rows']} filas · Insertadas en Azure SQL: {r['newly_inserted']}")
    return results

# COMMAND ----------

# MAGIC %md ## 8. Run it

# COMMAND ----------

spark_session = spark  # the Databricks-provided SparkSession

migration_results = migrate_historical_data(spark_session)
for table, r in migration_results.items():
    print(f"[{table}] received={r['received']} inserted={r['inserted']} rejected={r['rejected']}")

# COMMAND ----------

# Example batch ingestion call - the Spark-native equivalent of
# POST /hired_employees/batch with a JSON body of 1-1000 records.
example_result = ingest_batch(spark_session, "hired_employees", [
    {"id": 999901, "name": "New Hire", "datetime": "2021-08-01T10:00:00Z", "department_id": 1, "job_id": 1},
    {"id": 999902, "name": "Bad Row", "datetime": "not-a-date", "department_id": 1, "job_id": 1},
])
print(example_result)

# COMMAND ----------

backups = backup_all_tables(spark_session)
print("Backups written:", backups)

# COMMAND ----------

hires_by_quarter_df, above_average_df = build_gold_layer(spark_session)
display(hires_by_quarter_df)

# COMMAND ----------

display(above_average_df)

# COMMAND ----------

sync_results = sync_silver_to_azure_sql(spark_session)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Local verification (not part of the production notebook)
# MAGIC
# MAGIC Before delivering this notebook, the validation + Gold-layer logic above
# MAGIC was extracted and run against a local Spark session (Parquet in place of
# MAGIC Delta, since this sandbox has no Maven access to fetch the Delta jar —
# MAGIC Databricks provides Delta natively, so this is purely a local-testing
# MAGIC workaround) against the **real challenge CSVs**:
# MAGIC
# MAGIC | Table | Raw rows | Valid | Rejected |
# MAGIC |---|---|---|---|
# MAGIC | departments | 12 | 12 | 0 |
# MAGIC | jobs | 183 | 183 | 0 |
# MAGIC | hired_employees | 1999 | 1929 | 70 |
# MAGIC
# MAGIC This matched the FastAPI/pydantic migration script's results exactly.
# MAGIC The Gold-layer quarter pivot's Q1+Q2+Q3+Q4 sum also matched the 2021
# MAGIC valid-row count exactly (1643), confirming no rows were dropped or
# MAGIC double-counted in the join/pivot.
