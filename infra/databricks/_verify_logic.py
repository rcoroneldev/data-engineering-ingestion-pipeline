"""
Local verification harness - mirrors the validation/transform logic that
will go into the Databricks notebook, run against real local Spark
(Parquet instead of Delta, since Delta's Maven jar isn't reachable from
this sandbox). Confirms row counts match the known-correct migration
script results (12 departments, 183 jobs, 1929/1999 hired_employees valid,
70 rejected) before the logic is transcribed into the actual notebook.
"""
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

spark = SparkSession.builder.master("local[2]").appName("verify").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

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

departments = spark.read.csv("data/departments.csv", schema=departments_schema, header=False)
jobs = spark.read.csv("data/jobs.csv", schema=jobs_schema, header=False)
hired_employees = spark.read.csv("data/hired_employees.csv", schema=hired_employees_schema, header=False)

print("departments raw:", departments.count())
print("jobs raw:", jobs.count())
print("hired_employees raw:", hired_employees.count())


def split_valid_invalid(df, required_cols):
    valid_mask = F.lit(True)
    for c in required_cols:
        valid_mask = valid_mask & F.col(c).isNotNull() & (F.trim(F.col(c).cast("string")) != "")
    return df.filter(valid_mask), df.filter(~valid_mask)


departments_valid, departments_invalid = split_valid_invalid(departments, ["id", "department"])
jobs_valid, jobs_invalid = split_valid_invalid(jobs, ["id", "job"])

print("departments valid/invalid:", departments_valid.count(), departments_invalid.count())
print("jobs valid/invalid:", jobs_valid.count(), jobs_invalid.count())

ISO_DATETIME_REGEX = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(Z|[+-]\d{2}:\d{2})$"

he = hired_employees
required_ok = (
    F.col("id").isNotNull()
    & F.col("name").isNotNull() & (F.trim(F.col("name")) != "")
    & F.col("datetime").isNotNull()
    & F.col("department_id").isNotNull()
    & F.col("job_id").isNotNull()
)
datetime_ok = F.col("datetime").isNotNull() & F.col("datetime").rlike(ISO_DATETIME_REGEX)

dept_ids = [r["id"] for r in departments_valid.select("id").collect()]
job_ids = [r["id"] for r in jobs_valid.select("id").collect()]

he_checked = (
    he.withColumn("_required_ok", required_ok)
      .withColumn("_datetime_ok", datetime_ok)
      .withColumn("_dept_ok", F.col("department_id").isin(dept_ids))
      .withColumn("_job_ok", F.col("job_id").isin(job_ids))
)
he_valid_mask = F.col("_required_ok") & F.col("_datetime_ok") & F.col("_dept_ok") & F.col("_job_ok")

hired_employees_valid = he_checked.filter(he_valid_mask)
hired_employees_invalid = he_checked.filter(~he_valid_mask)

print("hired_employees valid/invalid:", hired_employees_valid.count(), hired_employees_invalid.count())

# Cross-check against the known-correct answer from the migration script run
expected = {"departments": (12, 0), "jobs": (183, 0), "hired_employees": (1929, 70)}
actual = {
    "departments": (departments_valid.count(), departments_invalid.count()),
    "jobs": (jobs_valid.count(), jobs_invalid.count()),
    "hired_employees": (hired_employees_valid.count(), hired_employees_invalid.count()),
}
print("\nExpected:", expected)
print("Actual:  ", actual)
assert actual == expected, "MISMATCH vs. known-correct migration script results!"
print("\n✅ MATCH - Spark validation logic agrees with the FastAPI/pydantic migration script")

spark.stop()
