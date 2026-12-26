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
from scd2_logic import build_timeline


# COMMAND ----------

# MAGIC %md
# MAGIC Initialize Silver SCD Type 2 Target Table

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS workspace.{schema}.silver_dim_members (
    member_id STRING,
    subscriber_id STRING,
    full_name STRING,
    gender STRING,
    payer_region STRING,
    state_code STRING,
    relationship_code STRING,
    plan_tier STRING,
    annual_deductible DECIMAL(10, 2),
    copay_amount DECIMAL(8, 2),
    coverage_status STRING,
    effective_start DATE,
    effective_end DATE,
    is_current BOOLEAN,
    updated_at TIMESTAMP
) USING DELTA
""")

# COMMAND ----------

# MAGIC %md
# MAGIC Incremental Watermark Filter from Bronze -> Silver

# COMMAND ----------

last_wm = spark.sql(f"""
    SELECT COALESCE(MAX(updated_at), TIMESTAMP('1900-01-01 00:00:00')) AS max_ts
    FROM workspace.{schema}.silver_dim_members
""").collect()[0]["max_ts"]

bronze_members = spark.table(f"workspace.{schema}.bronze_members_master")
all_834 = spark.table(f"workspace.{schema}.bronze_edi_834_enrollments")

affected = all_834.filter(F.col("updated_at") > F.lit(last_wm)).select("member_id").distinct()
if affected.isEmpty():
    dbutils.notebook.exit("No new 834 events; Silver is already up to date.")

bronze_834 = all_834.join(affected, "member_id", "left_semi")

# COMMAND ----------

# MAGIC %md
# MAGIC Join 834 events with master member demographics (Broadcast small 1,000-row master table)

# COMMAND ----------


 # Join 834 events with master member demographics (Broadcast small 1,000-row master table)
joined_df = (
    bronze_834.alias("e")
    .join(F.broadcast(bronze_members).alias("m"), on="member_id", how="inner")
    .select(
        "e.enrollment_event_id",
        "e.member_id",
        "e.subscriber_id",
        F.concat_ws(" ", "m.first_name", "m.last_name").alias("full_name"),
        "m.gender",
        "m.payer_region",
        "m.state_code",
        "e.relationship_code",
        "e.plan_tier",
        "e.annual_deductible",
        "e.copay_amount",
        "e.coverage_status",
        "e.effective_date",
        "e.updated_at"
    )
)


# COMMAND ----------

# MAGIC %md
# MAGIC  Deduplicate per (member_id, effective_date) keeping latest update

# COMMAND ----------

# MAGIC %md
# MAGIC Compute Chronological SCD Type 2 Slices & Merge Into `silver_dim_members`

# COMMAND ----------

scd2_staged_df = build_timeline(joined_df).select(
    "member_id", "subscriber_id", "full_name", "gender", "payer_region", "state_code",
    "relationship_code", "plan_tier",
    F.col("annual_deductible").cast("decimal(10,2)").alias("annual_deductible"),
    F.col("copay_amount").cast("decimal(8,2)").alias("copay_amount"),
    "coverage_status",
    F.col("effective_start").cast("date").alias("effective_start"),
    F.col("effective_end").cast("date").alias("effective_end"),
    "is_current",
    F.col("updated_at").cast("timestamp").alias("updated_at"),
)
scd2_staged_df.createOrReplaceTempView("staged_scd2_members")


# COMMAND ----------

# MAGIC %md 
# MAGIC Close currently active target slice if a newer effective_start arrives for that member

# COMMAND ----------

spark.sql(f"""
MERGE INTO workspace.{schema}.silver_dim_members AS t
USING staged_scd2_members AS s
ON t.member_id = s.member_id AND t.effective_start = s.effective_start
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")
