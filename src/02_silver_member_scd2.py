# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

# MAGIC %md
# MAGIC Initialize Silver SCD Type 2 Target Table

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS workspace.healthcare_payer.silver_dim_members (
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

last_silver_watermark = spark.sql("""
    SELECT COALESCE(MAX(updated_at), TIMESTAMP('1900-01-01 00:00:00')) AS max_ts
    FROM workspace.healthcare_payer.silver_dim_members
""").collect()[0]["max_ts"]

bronze_members = spark.table("workspace.healthcare_payer.bronze_members_master")
bronze_834 = (
    spark.table("workspace.healthcare_payer.bronze_edi_834_enrollments")
    .filter(F.expr(f"updated_at > TIMESTAMP('{last_silver_watermark}')"))
)
new_event_count = bronze_834.count()
print(f"Found {new_event_count} new Bronze 834 events to process.")

# COMMAND ----------

if new_event_count == 0:
    dbutils.notebook.exit("No new 834 events; Silver is already up to date.")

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

spark.sql("""
MERGE INTO workspace.healthcare_payer.silver_dim_members AS target
USING (
    SELECT member_id, MIN(effective_start) AS earliest_new_start, MAX(updated_at) AS max_upd
    FROM staged_scd2_members
    GROUP BY member_id
) AS src
ON target.member_id = src.member_id AND target.is_current = TRUE
WHEN MATCHED AND src.earliest_new_start > target.effective_start THEN UPDATE SET
        target.effective_end = src.earliest_new_start,
        target.is_current = FALSE,
        target.updated_at = src.max_upd
""")

# COMMAND ----------

# MAGIC %md
# MAGIC  Insert all SCD Type 2 rows

# COMMAND ----------

spark.sql("""
INSERT INTO workspace.healthcare_payer.silver_dim_members
SELECT * FROM staged_scd2_members
""")
