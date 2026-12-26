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

import random
from datetime import datetime,timedelta

# COMMAND ----------

# MAGIC %md
# MAGIC Create Schema & Inbound/Outbound Managed Volumes

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS workspace.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS workspace.{schema}.inbound_837")
spark.sql(f"CREATE VOLUME IF NOT EXISTS workspace.{schema}.outbound_835")

# COMMAND ----------

inbound_vol = f"/Volumes/workspace/{schema}/inbound_837"
outbound_vol = f"/Volumes/workspace/{schema}/outbound_835"

clearinghouses = ["availity_837", "changehc_837", "waystar_837", "trizetto_837"]

for vendor in clearinghouses:
    dbutils.fs.mkdirs(f"{inbound_vol}/{vendor}")
dbutils.fs.mkdirs(outbound_vol)

# COMMAND ----------

# MAGIC %md 
# MAGIC  Load Official 2027 ICD-10-CM Chapter Reference Table into Unity Catalog

# COMMAND ----------


icd10_chapters = [
    ("A00-B99", "A00", "B99", "Infectious and parasitic diseases"),
    ("C00-D49", "C00", "D49", "Neoplasms"),
    ("D50-D89", "D50", "D89", "Blood and immune mechanism disorders"),
    ("E00-E89", "E00", "E89", "Endocrine, nutritional and metabolic diseases"),
    ("F01-F99", "F01", "F99", "Mental, behavioral and neurodevelopmental disorders"),
    ("G00-G99", "G00", "G99", "Diseases of the nervous system"),
    ("H00-H59", "H00", "H59", "Diseases of the eye and adnexa"),
    ("H60-H95", "H60", "H95", "Diseases of the ear and mastoid process"),
    ("I00-I99", "I00", "I99", "Diseases of the circulatory system"),
    ("J00-J99", "J00", "J99", "Diseases of the respiratory system"),
    ("K00-K95", "K00", "K95", "Diseases of the digestive system"),
    ("L00-L99", "L00", "L99", "Diseases of the skin and subcutaneous tissue"),
    ("M00-M99", "M00", "M99", "Musculoskeletal and connective tissue diseases"),
    ("N00-N99", "N00", "N99", "Diseases of the genitourinary system"),
    ("O00-O9A", "O00", "O9A", "Pregnancy, childbirth and the puerperium"),
    ("P00-P96", "P00", "P96", "Conditions originating in the perinatal period"),
    ("Q00-QA1", "Q00", "QA1", "Congenital malformations and chromosomal abnormalities"),
    ("R00-R99", "R00", "R99", "Symptoms, signs and abnormal clinical findings"),
    ("S00-T88", "S00", "T88", "Injury, poisoning and external causes"),
    ("U00-U85", "U00", "U85", "Codes for special purposes"),
    ("V00-Y99", "V00", "Y99", "External causes of morbidity"),
    ("Z00-Z99", "Z00", "Z99", "Factors influencing health status and health services"),
]

df_icd = spark.createDataFrame(icd10_chapters, ["chapter_range", "start_prefix", "end_prefix", "disease_category"])
df_icd.write.mode("overwrite").saveAsTable(f"workspace.{schema}.dim_icd10_chapters")

# COMMAND ----------

# MAGIC %md  Generate Multi-Vendor EDI X12 837 Claim Files Across 4 Clearinghouses
# MAGIC

# COMMAND ----------

sample_icd10 = ["E119", "I10", "J069", "M545", "K219", "C509", "G439", "N189"]
hospitals = [
    ("APOLLO SPECIALTY HOSPITAL", "1234567890"),
    ("FORTIS HEALTHCARE CENTER", "2345678901"),
    ("MIOT INTERNATIONAL CHENNAI", "3456789012"),
    ("KAUVERY MEDICAL CENTER", "4567890123"),
]

ts = datetime.now().strftime("%Y%m%d_%H%M%S")

for vendor in clearinghouses:
    txns = []
    for i in range(1, 41):  # 40 claims per clearinghouse = 160 claims per batch
        claim_id = f"{vendor[:3].upper()}{ts[-4:]}{i:04d}"
        mbr_num = random.randint(1, 1000)
        mbr_id = f"MBR{mbr_num:05d}"
        hosp, npi = random.choice(hospitals)
        diag = random.choice(sample_icd10)
        svc_date = (datetime(2026, 1, 15) + timedelta(days=random.randint(0, 320))).strftime("%Y%m%d")

        # Inject intentional dirty data: negative billed amount (i=5, 25) & missing NPI (i=10, 35)
        billed = -175.00 if i in (5, 25) else round(random.uniform(400.00, 12000.00), 2)
        npi_val = "" if i in (10, 35) else npi

        txns.append(
            f"ST*837*{i:04d}*005010X222A1~\n"
            f"NM1*85*2*{hosp}*****XX*{npi_val}~\n"
            f"NM1*IL*1*MEMBER_{mbr_num}*PATIENT****MI*{mbr_id}~\n"
            f"CLM*{claim_id}*{billed}***11:B:1*Y*A*Y*Y~\n"
            f"DTP*472*D8*{svc_date}~\n"
            f"HI*ABK:{diag}~\n"
            f"SE*6*{i:04d}~"
        )

    # Inject 2 duplicate claim submissions per batch to test deduplication
    txns.extend([txns[0], txns[1]])
    out_file = f"{inbound_vol}/{vendor}/{vendor}_{ts}.edi"
    dbutils.fs.put(out_file, "\n".join(txns), overwrite=True)
    print(f"Generated {len(txns)} EDI 837 claims at {out_file}")
