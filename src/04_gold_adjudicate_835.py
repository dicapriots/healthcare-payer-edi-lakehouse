# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC Gold Layer: Payer Adjudication, Liquid-Clustered KPIs & Outbound EDI 835 Remittance

# COMMAND ----------

from datetime import datetime
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

# MAGIC %md
# MAGIC Deduplicate validated Silver claims (keeps latest submission per claim_id)

# COMMAND ----------

dbutils.widgets.text("env_suffix", "_dev")
schema = f"healthcare_payer{dbutils.widgets.get('env_suffix')}"
spark.sql(f"USE workspace.{schema}")


# COMMAND ----------

w_dedup = Window.partitionBy("claim_id").orderBy(F.col("ingested_at").desc())
silver_unique_df = (
    spark.table("silver_enriched_claims")
    .withColumn("rn", F.row_number().over(w_dedup))
    .filter(F.col("rn") == 1)
    .drop("rn")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Apply Deterministic Payer Adjudication Rules
# MAGIC Inactive / Terminated member on Date of Service -> DENIED (CARC 27: Expenses incurred after coverage terminated)
# MAGIC Active member -> PAID at 80% contracted allowed rate (20% contractual write-off under CARC 45)

# COMMAND ----------


adjudicated_df = (
    silver_unique_df
    .withColumn(
        "claim_status",
        F.when(F.col("is_member_active_on_dos") == True, F.lit("PAID")).otherwise(F.lit("DENIED"))
    )
    .withColumn(
        "paid_amount",
        F.when(F.col("claim_status") == "PAID", F.round(F.col("billed_amount") * 0.80, 2))
         .otherwise(F.lit(0.00)).cast("decimal(12,2)")
    )
    .withColumn(
        "contractual_adjustment",
        (F.col("billed_amount") - F.col("paid_amount")).cast("decimal(12,2)")
    )
    .withColumn(
        "carc_reason_code",
        F.when(F.col("claim_status") == "DENIED", F.lit("CARC-27: Coverage Terminated on DOS"))
         .otherwise(F.lit("CARC-45: Exceeds Fee Schedule / Contracted Allowed Amount"))
    )
    .withColumn("adjudicated_at", F.current_timestamp())
)

# COMMAND ----------

# MAGIC %md
# MAGIC  Write Gold Fact Table with Delta Liquid Clustering (CLUSTER BY)

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS gold_adjudicated_claims (
    claim_id STRING,
    source_vendor STRING,
    source_file STRING,
    member_id STRING,
    provider_name STRING,
    billing_npi STRING,
    service_date DATE,
    icd10_code STRING,
    disease_category STRING,
    billed_amount DECIMAL(12, 2),
    payer_region STRING,
    plan_tier STRING,
    annual_deductible DECIMAL(10, 2),
    is_member_active_on_dos BOOLEAN,
    ingested_at TIMESTAMP,
    claim_status STRING,
    paid_amount DECIMAL(12, 2),
    contractual_adjustment DECIMAL(12, 2),
    carc_reason_code STRING,
    adjudicated_at TIMESTAMP
) USING DELTA
CLUSTER BY (payer_region, source_vendor, service_date)
""")

adjudicated_df.write.mode("overwrite").saveAsTable("gold_adjudicated_claims")

# COMMAND ----------

# MAGIC %md
# MAGIC Build Gold Clearinghouse SLA & Clinical Cost Summary Table

# COMMAND ----------

adjudicated_df.createOrReplaceTempView("adjudicated_claims_all")

spark.sql("""
CREATE OR REPLACE TABLE gold_clearinghouse_kpi_summary
CLUSTER BY (source_vendor, claim_status)
AS
SELECT
    source_vendor,
    payer_region,
    disease_category,
    claim_status,
    COUNT(claim_id) AS total_claims,
    SUM(billed_amount) AS total_billed_amount,
    SUM(paid_amount) AS total_paid_amount,
    SUM(contractual_adjustment) AS total_contractual_savings,
    ROUND(AVG(paid_amount), 2) AS avg_paid_per_claim
FROM gold_adjudicated_claims
GROUP BY source_vendor, payer_region, disease_category, claim_status
""")

display(spark.table("gold_clearinghouse_kpi_summary").orderBy("source_vendor", "claim_status"))

# COMMAND ----------

# MAGIC %md
# MAGIC Generate Outbound EDI X12 835 Remittance Files Routed Per Clearinghouse

# COMMAND ----------

outbound_vol = f"/Volumes/workspace/{schema}/outbound_835"
ts = datetime.now().strftime("%Y%m%d_%H%M%S")



# COMMAND ----------

# Remittance ledger: one row per claim already sent in an 835
spark.sql("""
CREATE TABLE IF NOT EXISTS gold_remittance_ledger (
    claim_id STRING, era_file STRING, paid_amount DECIMAL(12, 2), remitted_at TIMESTAMP
) USING DELTA
""")


# COMMAND ----------

# Build from adjudicated_df, not the Gold table: Gold is masked and row-filtered for readers
(adjudicated_df
    .join(spark.table("gold_remittance_ledger"), "claim_id", "left_anti")
    .write.mode("overwrite").saveAsTable("gold_remittance_pending"))

if spark.table("gold_remittance_pending").isEmpty():
    dbutils.notebook.exit("No new claims to remit.")

# 1. Format X12 835 segments in parallel across Spark executors
edi_lines_df = (
    spark.table("gold_remittance_pending")
    .withColumn("era_folder", F.regexp_replace("source_vendor", "_837$", "_era_835"))
    .withColumn("clp_status", F.when(F.col("claim_status") == "PAID", F.lit("1")).otherwise(F.lit("4")))
    .withColumn("carc_num", F.when(F.col("claim_status") == "PAID", F.lit("45")).otherwise(F.lit("27")))
    .withColumn(
        "claim_x12_block",
        F.concat_ws(
            "\n",
            F.concat(F.lit("CLP*"), "claim_id", F.lit("*"), "clp_status", F.lit("*"), "billed_amount", F.lit("*"), "paid_amount", F.lit("*0.00*12*"), "claim_id", F.lit("_835~")),
            F.concat(F.lit("CAS*CO*"), "carc_num", F.lit("*"), "contractual_adjustment", F.lit("~")),
            F.concat(F.lit("NM1*QC*1*MEMBER*"), "member_id", F.lit("****MI*"), "member_id", F.lit("~"))
        )
    )
)

# COMMAND ----------

# MAGIC %md Aggregate per clearinghouse vendor on executors & wrap with ISA/GS/ST/BPR envelope

# COMMAND ----------

vendor_edi_df = (
    edi_lines_df
    .groupBy("era_folder")
    .agg(
        F.count("claim_id").alias("claim_count"),
        F.round(F.sum("paid_amount"), 2).alias("total_paid"),
        F.concat_ws("\n", F.collect_list("claim_x12_block")).alias("body_segments")
    )
    .withColumn(
        "full_edi_payload",
        F.concat_ws(
            "\n",
            F.concat(F.lit("ISA*00*          *00*          *ZZ*PAYER_LAKEHOUSE*ZZ*"), F.rpad(F.upper("era_folder"), 15, " "), F.lit(f"*{ts[2:8]}*{ts[9:13]}*^*00501*000000001*0*P*:~")),
            F.concat(F.lit("GS*HP*PAYER_LAKEHOUSE*"), F.upper("era_folder"), F.lit(f"*{ts[:8]}*{ts[9:13]}*1*X*005010X221A1~")),
            F.lit("ST*835*0001*005010X221A1~"),
            F.concat(F.lit("BPR*I*"), "total_paid", F.lit(f"*C*ACH*CCP*01*999999999*DA*123456789*1999999999**01*888888888*DA*987654321*{ts[:8]}~")),
            "body_segments",
            F.lit("SE*100*0001~\nGE*1*1~\nIEA*1*000000001~")
        )
    )
)

# COMMAND ----------

# MAGIC %md 
# MAGIC Stream only the 4 aggregated vendor rows via .toLocalIterator() and write outbound .edi files

# COMMAND ----------

for row in vendor_edi_df.select("era_folder", "claim_count", "total_paid", "full_edi_payload").toLocalIterator():
    folder_path = f"{outbound_vol}/{row['era_folder']}"
    dbutils.fs.mkdirs(folder_path)
    out_file = f"{folder_path}/{row['era_folder']}_{ts}.edi"
    dbutils.fs.put(out_file, row["full_edi_payload"], overwrite=True)
    # Record these claims only after the file is written
    (spark.table("gold_remittance_pending")
        .filter(F.regexp_replace("source_vendor", "_837$", "_era_835") == row["era_folder"])
        .select("claim_id", F.lit(out_file).alias("era_file"), "paid_amount",
                F.current_timestamp().alias("remitted_at"))
        .write.mode("append").saveAsTable("gold_remittance_ledger"))
    print(f"Exported {row['claim_count']} claims (${row['total_paid']:,.2f} paid) -> {out_file}")
