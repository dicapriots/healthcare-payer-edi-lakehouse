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
from pyspark.sql.window import Window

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


w_dedup = Window.partitionBy("member_id", "effective_date").orderBy(F.col("updated_at").desc(), F.col("enrollment_event_id").desc())
clean_events_df = (
    joined_df
    .withColumn("rn", F.row_number().over(w_dedup))
    .filter(F.col("rn") == 1)
    .drop("rn")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Compute Chronological SCD Type 2 Slices & Merge Into `silver_dim_members`

# COMMAND ----------

w_scd = Window.partitionBy("member_id").orderBy(F.col("effective_date").asc(), F.col("updated_at").asc())
scd2_staged_df = (
    clean_events_df
        .withColumn("next_effective_date", F.lead("effective_date").over(w_scd))
        .select(
            "member_id",
            "subscriber_id",
            "full_name",
            "gender",
            "payer_region",
            "state_code",
            "relationship_code",
            "plan_tier",
            F.col("annual_deductible").cast("decimal(10,2)").alias("annual_deductible"),
            F.col("copay_amount").cast("decimal(8,2)").alias("copay_amount"),
            "coverage_status",
            F.col("effective_date").cast("date").alias("effective_start"),
            F.col("next_effective_date").cast("date").alias("effective_end"),
            F.when(F.col("next_effective_date").isNull(), F.lit(True)).otherwise(F.lit(False)).alias("is_current"),
            F.col("updated_at").cast("timestamp").alias("updated_at")
    )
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

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT plan_tier, effective_start, effective_end, is_current
# MAGIC FROM workspace.healthcare_payer_dev.silver_dim_members
# MAGIC WHERE member_id = 'MBR00001'
# MAGIC   AND effective_start BETWEEN '2025-02-26' AND '2025-03-12'
# MAGIC ORDER BY effective_start;
