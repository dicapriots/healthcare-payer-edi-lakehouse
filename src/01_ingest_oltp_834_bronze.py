# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
dbutils.widgets.text("env_suffix", "_dev")
suffix = dbutils.widgets.get("env_suffix")
schema = f"healthcare_payer{suffix}"
source_schema = f"oltp_source{suffix}"

# COMMAND ----------

from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC  Create Upstream OLTP Source Schema & Normalized Tables (1,000 Members + 100,000 834 Events)

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS workspace.{source_schema}")

spark.sql(f"""
CREATE OR REPLACE TABLE workspace.{source_schema}.members_master AS
SELECT
    CONCAT('MBR', LPAD(CAST(id AS STRING), 5, '0')) AS member_id,
    element_at(array('Arun','Priya','Karthik','Meena','Vikram','Divya','Sanjay','Anitha','Rajesh','Kavitha'), CAST(1 + (id % 10) AS INT)) AS first_name,
    element_at(array('Prakash','Nair','Rajan','Sundaram','Menon','Iyer','Kumar','Krishnan','Sharma','Reddy'), CAST(1 + (CAST(id / 10 AS INT) % 10) AS INT)) AS last_name,
    DATE_ADD(DATE '1965-01-01', CAST((id * 13) % 14000 AS INT)) AS dob,
    CASE WHEN id % 2 = 0 THEN 'M' ELSE 'F' END AS gender,
    CASE WHEN id % 2 = 0 THEN 'SOUTH_ZONE' ELSE 'NORTH_ZONE' END AS payer_region,
    element_at(array('TN','KL','KA','MH','DL','TG'), CAST(1 + (id % 6) AS INT)) AS state_code,
    TIMESTAMP '2025-01-01 08:00:00' + MAKE_INTERVAL(0, 0, 0, 0, 0, CAST(id AS INT), 0) AS created_at
FROM range(1, 1001)
""")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE workspace.{source_schema}.edi_834_enrollments AS
SELECT
    CAST(id AS INT) AS enrollment_event_id,
    CONCAT('MBR', LPAD(CAST(1 + ((id - 1) % 1000) AS STRING), 5, '0')) AS member_id,
    CONCAT('SUB', LPAD(CAST(1 + ((id - 1) % 1000) AS STRING), 5, '0')) AS subscriber_id,
    CASE (id % 5) WHEN 0 THEN '01' WHEN 1 THEN '19' ELSE '18' END AS relationship_code,
    element_at(array('SILVER_HMO','GOLD_PPO','PLATINUM_EPO'), 1 + (CAST((id - 1) / 1000 AS INT) % 3)) AS plan_tier,
    CASE (CAST((id - 1) / 1000 AS INT) % 3) WHEN 0 THEN 3000.00 WHEN 1 THEN 1500.00 ELSE 500.00 END AS annual_deductible,
    CASE (CAST((id - 1) / 1000 AS INT) % 3) WHEN 0 THEN 50.00 WHEN 1 THEN 30.00 ELSE 15.00 END AS copay_amount,
    CASE WHEN (id > 99000 AND id % 10 = 0) THEN 'TERMINATED' ELSE 'ACTIVE' END AS coverage_status,
    DATE_ADD(DATE '2025-01-01', CAST((id - 1) / 1000 AS INT) * 7) AS effective_date,
    TIMESTAMP '2025-01-01 08:00:00' + MAKE_INTERVAL(0, 0, 0, 0, 0, CAST(id * 5 AS INT), 0) AS updated_at
FROM range(1, 100001)
""")

# COMMAND ----------

# MAGIC %md
# MAGIC Ingest `members_master` -> `bronze_members_master`
# MAGIC

# COMMAND ----------

bronze_members_df = (
    spark.table(f"workspace.{source_schema}.members_master")
    .withColumn("ingested_at", F.current_timestamp())
)

bronze_members_df.write.mode("overwrite").saveAsTable(f"workspace.{schema}.bronze_members_master")
print(f"Loaded {bronze_members_df.count()} rows into workspace.{schema}.bronze_members_master")


# COMMAND ----------

# MAGIC %md
# MAGIC Incremental Watermark Ingest of `edi_834_enrollments` -> `bronze_edi_834_enrollments`

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS workspace.{schema}.bronze_edi_834_enrollments (
    enrollment_event_id INT,
    member_id STRING,
    subscriber_id STRING,
    relationship_code STRING,
    plan_tier STRING,
    annual_deductible DECIMAL(10, 2),
    copay_amount DECIMAL(8, 2),
    coverage_status STRING,
    effective_date DATE,
    updated_at TIMESTAMP,
    ingested_at TIMESTAMP
) USING DELTA
""")

last_watermark = spark.sql(f"""
    SELECT COALESCE(MAX(updated_at), TIMESTAMP('1900-01-01 00:00:00')) AS max_ts
    FROM workspace.{schema}.bronze_edi_834_enrollments
""").collect()[0]["max_ts"]

bronze_834_df = (
    spark.table(f"workspace.{source_schema}.edi_834_enrollments")
    .filter(F.col("updated_at") > F.lit(last_watermark))
    .withColumn("ingested_at", F.current_timestamp())
)

bronze_834_df.write.mode("append").saveAsTable(f"workspace.{schema}.bronze_edi_834_enrollments")
print(f"Loaded {bronze_834_df.count()} incremental rows into workspace.{schema}.bronze_edi_834_enrollments")

display(spark.table(f"workspace.{schema}.bronze_edi_834_enrollments").limit(10))
