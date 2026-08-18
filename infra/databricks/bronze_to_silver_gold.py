# Databricks notebook source
"""
Bronze -> Silver -> Gold transformation for the Globant challenge dataset.

Maps to the "Data Processing" box of the architecture: Azure Databricks +
Spark, orchestrated as a Job Workflow (triggered by Azure Data Factory
after the Copy Activity lands raw CSVs in the Bronze layer).

Layers:
  BRONZE - raw, as-landed CSV data, original format, no transformation.
           One folder per source table: bronze/departments, bronze/jobs,
           bronze/hired_employees.
  SILVER - cleaned + validated, written as Delta. Same validation rules as
           Challenge #1 (required fields, ISO datetime, department_id/job_id
           referential integrity) so Silver only ever contains rows that
           would also pass the REST API's validation. Invalid rows are
           split into a parallel *_rejected Delta table instead of being
           dropped silently.
  GOLD   - business-ready aggregates for Power BI. Reuses the exact metrics
           from Challenge #2 (Data Analysis): hires per job/department by
           quarter, and departments hired above the yearly average.

Run as a Databricks Job (see infra/adf/pipeline_historical_ingestion.json
for how ADF triggers this as a Notebook Activity after the Copy Activity).

Widgets let this run for any ADLS Gen2 account/container layout without
hardcoding paths.
"""

# COMMAND ----------
dbutils.widgets.text("storage_account", "globantchallengedl", "ADLS Gen2 account name")
dbutils.widgets.text("year_filter", "2021", "Year to include in Gold aggregates")

storage_account = dbutils.widgets.get("storage_account")
year_filter = int(dbutils.widgets.get("year_filter"))

BRONZE = f"abfss://bronze@{storage_account}.dfs.core.windows.net"
SILVER = f"abfss://silver@{storage_account}.dfs.core.windows.net"
GOLD = f"abfss://gold@{storage_account}.dfs.core.windows.net"

# Auth: in production, mount via a Databricks secret-scope-backed service
# principal or the workspace's managed identity (Unity Catalog external
# location), not inline keys. Example if using a service principal:
#
# spark.conf.set(f"fs.azure.account.auth.type.{storage_account}.dfs.core.windows.net", "OAuth")
# spark.conf.set(f"fs.azure.account.oauth.provider.type.{storage_account}.dfs.core.windows.net",
#                "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
# spark.conf.set(f"fs.azure.account.oauth2.client.id.{storage_account}.dfs.core.windows.net",
#                dbutils.secrets.get("globant-scope", "sp-client-id"))
# spark.conf.set(f"fs.azure.account.oauth2.client.secret.{storage_account}.dfs.core.windows.net",
#                dbutils.secrets.get("globant-scope", "sp-client-secret"))
# spark.conf.set(f"fs.azure.account.oauth2.client.endpoint.{storage_account}.dfs.core.windows.net",
#                f"https://login.microsoftonline.com/{dbutils.secrets.get('globant-scope','tenant-id')}/oauth2/token")

# COMMAND ----------
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

departments_schema = StructType([
    StructField("id", IntegerType(), True),
    StructField("department", StringType(), True),
])
jobs_schema = StructType([
    StructField("id", IntegerType(), True),
    StructField("job", StringType(), True),
])
hired_employees_schema = StructType([
    StructField("id", IntegerType(), True),
    StructField("name", StringType(), True),
    StructField("datetime", StringType(), True),
    StructField("department_id", IntegerType(), True),
    StructField("job_id", IntegerType(), True),
])

departments_bronze = (spark.read.csv(f"{BRONZE}/departments", schema=departments_schema, header=False))
jobs_bronze = (spark.read.csv(f"{BRONZE}/jobs", schema=jobs_schema, header=False))
hired_employees_bronze = (spark.read.csv(f"{BRONZE}/hired_employees", schema=hired_employees_schema, header=False))

# COMMAND ----------
# --- Silver: departments / jobs (simple required-field validation) ---------

def split_valid_invalid(df, required_cols):
    valid_mask = F.lit(True)
    for c in required_cols:
        valid_mask = valid_mask & F.col(c).isNotNull() & (F.trim(F.col(c).cast("string")) != "")
    valid = df.filter(valid_mask)
    invalid = df.filter(~valid_mask).withColumn("_error", F.lit(f"missing required field among {required_cols}"))
    return valid, invalid

departments_valid, departments_invalid = split_valid_invalid(departments_bronze, ["id", "department"])
jobs_valid, jobs_invalid = split_valid_invalid(jobs_bronze, ["id", "job"])

departments_valid.write.format("delta").mode("overwrite").save(f"{SILVER}/departments")
jobs_valid.write.format("delta").mode("overwrite").save(f"{SILVER}/jobs")
departments_invalid.write.format("delta").mode("overwrite").save(f"{SILVER}/departments_rejected")
jobs_invalid.write.format("delta").mode("overwrite").save(f"{SILVER}/jobs_rejected")

# COMMAND ----------
# --- Silver: hired_employees (required fields + ISO datetime + FK checks) --

ISO_DATETIME_REGEX = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(Z|[+-]\d{2}:\d{2})$"

he = hired_employees_bronze
required_ok = (
    F.col("id").isNotNull()
    & F.col("name").isNotNull() & (F.trim(F.col("name")) != "")
    & F.col("datetime").isNotNull()
    & F.col("department_id").isNotNull()
    & F.col("job_id").isNotNull()
)
datetime_ok = F.col("datetime").rlike(ISO_DATETIME_REGEX)

dept_ids = [r["id"] for r in departments_valid.select("id").collect()]
job_ids = [r["id"] for r in jobs_valid.select("id").collect()]

he_checked = (
    he.withColumn("_required_ok", required_ok)
      .withColumn("_datetime_ok", datetime_ok)
      .withColumn("_dept_ok", F.col("department_id").isin(dept_ids))
      .withColumn("_job_ok", F.col("job_id").isin(job_ids))
)

he_valid_mask = (
    F.col("_required_ok") & F.col("_datetime_ok") & F.col("_dept_ok") & F.col("_job_ok")
)

hired_employees_valid = he_checked.filter(he_valid_mask).drop(
    "_required_ok", "_datetime_ok", "_dept_ok", "_job_ok"
).withColumn("hire_ts", F.to_timestamp("datetime"))

hired_employees_invalid = (
    he_checked.filter(~he_valid_mask)
    .withColumn(
        "_error",
        F.when(~F.col("_required_ok"), "missing required field")
         .when(~F.col("_datetime_ok"), "datetime not ISO-8601")
         .when(~F.col("_dept_ok"), "department_id not found in departments")
         .otherwise("job_id not found in jobs"),
    )
    .drop("_required_ok", "_datetime_ok", "_dept_ok", "_job_ok")
)

hired_employees_valid.write.format("delta").mode("overwrite").save(f"{SILVER}/hired_employees")
hired_employees_invalid.write.format("delta").mode("overwrite").save(f"{SILVER}/hired_employees_rejected")

print(f"Silver: {hired_employees_valid.count()} valid, {hired_employees_invalid.count()} rejected")

# COMMAND ----------
# --- Gold: business aggregates for Power BI (same metrics as Challenge #2) -

he_2021 = hired_employees_valid.filter(F.year("hire_ts") == year_filter)
he_2021 = (
    he_2021.join(departments_valid, he_2021.department_id == departments_valid.id, "left")
           .select(he_2021["*"], departments_valid["department"])
           .join(jobs_valid, he_2021.job_id == jobs_valid.id, "left")
           .select(he_2021["*"], departments_valid["department"], jobs_valid["job"])
)

# Gold 1: hires per department/job by quarter
hires_by_quarter = (
    he_2021.withColumn("quarter", F.quarter("hire_ts"))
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
hires_per_department = he_2021.groupBy("department_id", "department").agg(F.count("*").alias("hired"))
avg_hired = hires_per_department.agg(F.avg("hired")).collect()[0][0] or 0
above_average = (
    hires_per_department.filter(F.col("hired") > F.lit(avg_hired))
    .selectExpr("department_id as id", "department", "hired")
    .orderBy(F.col("hired").desc())
)
above_average.write.format("delta").mode("overwrite").save(f"{GOLD}/departments_above_average_hiring")

print("Gold layer written: hires_by_department_job_quarter, departments_above_average_hiring")
