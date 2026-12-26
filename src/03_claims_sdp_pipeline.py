# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from pyspark import pipelines as dp
from pyspark.sql import functions as F

# COMMAND ----------

schema = f"healthcare_payer{spark.conf.get('env_suffix', '_dev')}"
INBOUND_VOL = f"/Volumes/workspace/{schema}/inbound_837"

# COMMAND ----------

# MAGIC %md
# MAGIC BRONZE: Incremental Auto Loader stream across all 4 clearinghouse folders

# COMMAND ----------

@dp.table(
    name="bronze_claims_837",
    comment="Raw EDI X12 837 claim payloads ingested incrementally via Auto Loader"
)
@dp.expect_or_drop("valid_raw_payload", "value IS NOT NULL AND LENGTH(value) > 0")
def bronze_claims_837():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "text")
        .option("wholetext", "true")
        .load(f"{INBOUND_VOL}/*_837")
        .withColumn("file_path", F.col("_metadata.file_path"))
        .withColumn("source_vendor", F.regexp_extract("_metadata.file_path", r"inbound_837/([^/]+)/", 1))
        .withColumn("source_file", F.col("_metadata.file_name"))
        .withColumn("ingested_at", F.current_timestamp())
    )

# COMMAND ----------

# MAGIC %md
# MAGIC INTERMEDIATE STREAMING VIEW: Parse raw X12 segments into structured claim fields

# COMMAND ----------

@dp.view(
    name="parsed_claims_837_vw",
    comment="Explodes multi-claim X12 envelopes and extracts CLM, NM1, DTP, and HI segments"
)
def parsed_claims_837_vw():
    return (
        spark.readStream.table("bronze_claims_837")
        .withColumn("txn_block", F.explode(F.split(F.col("value"), r"(?=ST\*837)")))
        .filter(F.col("txn_block").contains("CLM*"))
        .select(
            F.regexp_extract("txn_block", r"CLM\*([^*]+)\*", 1).alias("claim_id"),
            "source_vendor",
            "source_file",
            F.regexp_extract("txn_block", r"NM1\*IL\*[^~]*\*MI\*([^*~]+)", 1).alias("member_id"),
            F.regexp_extract("txn_block", r"NM1\*85\*2\*([^*~]+)", 1).alias("provider_name"),
            F.regexp_extract("txn_block", r"NM1\*85\*[^~]*\*XX\*([^*~]+)", 1).alias("billing_npi"),
            F.to_date(F.regexp_extract("txn_block", r"DTP\*472\*D8\*(\d{8})", 1), "yyyyMMdd").alias("service_date"),
            F.regexp_extract("txn_block", r"HI\*ABK:([^*~]+)", 1).alias("icd10_code"),
            F.regexp_extract("txn_block", r"CLM\*[^*]+\*([^*]+)\*", 1).cast("decimal(12,2)").alias("billed_amount"),
            "ingested_at"
        )
    )

# COMMAND ----------

# MAGIC %md  QUARANTINE TABLE: Isolate malformed claims (negative amounts / missing 10-digit NPI)

# COMMAND ----------

@dp.table(
    name="quarantine_claims_837",
    comment="Malformed 837 claims isolated for clearinghouse root-cause analysis"
)
def quarantine_claims_837():
    invalid_cond = (
        (F.col("billed_amount") <= 0) |
        F.col("billed_amount").isNull() |
        F.col("billing_npi").isNull() |
        (F.length(F.col("billing_npi")) != 10) |
        (F.col("claim_id") == "") |
        (F.col("member_id") == "") |
        F.col("service_date").isNull()
    )
    return (
        spark.readStream.table("parsed_claims_837_vw")
        .filter(invalid_cond)
        .withColumn(
            "quarantine_reason",
            F.when((F.col("billed_amount") <= 0) | F.col("billed_amount").isNull(), "INVALID_BILLED_AMOUNT")
             .when(F.col("billing_npi").isNull() | (F.length(F.col("billing_npi")) != 10), "MISSING_OR_INVALID_NPI")
             .otherwise("MISSING_REQUIRED_KEYS")
        )
        .withColumn("quarantined_at", F.current_timestamp())
    )

# COMMAND ----------

# MAGIC %md
# MAGIC SILVER ENRICHED CLAIMS: Validated claims joined to SCD2 Member Coverage & 2027 ICD-10-CM

# COMMAND ----------

@dp.table(
    name="silver_enriched_claims",
    comment="Validated 837 claims enriched with point-in-time SCD2 member coverage and ICD-10 clinical categories"
)
@dp.expect_all_or_drop({
    "positive_billed_amount": "billed_amount > 0",
    "valid_10_digit_npi": "LENGTH(billing_npi) = 10",
    "valid_claim_and_member": "claim_id <> '' AND member_id <> '' AND service_date IS NOT NULL"
})
def silver_enriched_claims():
    claims_stream = spark.readStream.table("parsed_claims_837_vw")
    members_scd2 = spark.table(f"workspace.{schema}.silver_dim_members")
    icd10_ref = spark.table(f"workspace.{schema}.dim_icd10_chapters")

    return (
        claims_stream.alias("c")
        .join(
            members_scd2.alias("m"),
            (F.col("c.member_id") == F.col("m.member_id")) &
            (F.col("c.service_date") >= F.col("m.effective_start")) &
            ((F.col("c.service_date") < F.col("m.effective_end")) | F.col("m.effective_end").isNull()),
            "left"
        )
        .join(
            F.broadcast(icd10_ref).alias("icd"),
            F.substring(F.col("c.icd10_code"), 1, 3).between(F.col("icd.start_prefix"), F.col("icd.end_prefix")),
            "left"
        )
        .select(
            "c.claim_id",
            "c.source_vendor",
            "c.source_file",
            "c.member_id",
            "c.provider_name",
            "c.billing_npi",
            "c.service_date",
            "c.icd10_code",
            F.coalesce("icd.disease_category", F.lit("Other / Unclassified")).alias("disease_category"),
            "c.billed_amount",
            F.coalesce("m.payer_region", F.lit("UNKNOWN")).alias("payer_region"),
            "m.plan_tier",
            "m.annual_deductible",
            F.when((F.col("m.member_id").isNotNull()) & (F.col("m.coverage_status") == "ACTIVE"), F.lit(True))
             .otherwise(F.lit(False)).alias("is_member_active_on_dos"),
            "c.ingested_at"
        )
    )
