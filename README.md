# healthcare-payer-edi-lakehouse
End-to-end Healthcare Payer Lakehouse on Databricks ingesting multi-vendor EDI X12 837 claims &amp; 834 member eligibility via Auto Loader, SCD Type 2, Unity Catalog PHI governance, and Asset Bundles with outbound EDI 835 remittance generation.


# Healthcare Payer EDI X12 Medallion Lakehouse (837 / 834 / 835)

An end-to-end, HIPAA-governed Databricks Medallion Lakehouse engineered for US healthcare payer operations. It ingests multi-clearinghouse EDI X12 837 healthcare claims and incremental EDI 834 member enrollment feeds, maintains point-in-time SCD Type 2 member coverage history, enforces Lakeflow Spark Declarative Pipeline (SDP) data quality expectations, adjudicates claims on Liquid-Clustered Gold tables, and generates vendor-routed outbound EDI X12 835 remittance files.

## Architecture Overview

![Healthcare Payer EDI Medallion Lakehouse Architecture](docs/images/Healthcare_Payer_EDI_Medallion_Lakehouse.png)

## Key Engineering Highlights

### Incremental High-Watermark Ingestion (`src/01_ingest_oltp_834_bronze.py`)
- Uses target-table `MAX(updated_at)` watermarking to incrementally ingest **100,000** chronological EDI 834 enrollment events alongside **1,000** master member demographic records.

### Point-in-Time SCD Type 2 Member Dimension (`src/02_silver_member_scd2.py`)
- Deduplicates enrollment events per `(member_id, effective_date)`.
- Computes non-overlapping `[effective_start, effective_end)` coverage intervals via PySpark `LEAD()` window functions and Delta `MERGE INTO`.

### Lakeflow Spark Declarative Pipeline (`src/03_claims_sdp_pipeline.py`)
- **Auto Loader (`cloudFiles`):** Incrementally ingests raw `.edi` claim payloads across 4 clearinghouse directories (`availity_837`, `changehc_837`, `waystar_837`, `trizetto_837`).
- **X12 Segment Parsing:** Explodes multi-claim envelopes and extracts `CLM`, `NM1*85`, `NM1*IL`, `DTP*472`, and `HI*ABK` segments via regex extraction.
- **Quarantine & Data Quality Expectations:** Isolates malformed claims (invalid 10-digit NPIs, non-positive billed amounts) into `quarantine_claims_837` (**16 isolated rows**) while enforcing `@dp.expect_all_or_drop` constraints (**152 validated claims**).
- **Clinical & Point-in-Time Enrichment:** Joins claims against `silver_dim_members` (`service_date` within `[effective_start, effective_end)`) and broadcasts 2027 ICD-10-CM clinical chapters (`dim_icd10_chapters`).

### Gold Adjudication & Distributed Outbound EDI 835 (`src/04_gold_adjudicate_835.py`)
- Deduplicates resubmitted claims and applies deterministic adjudication rules (**CARC-27** coverage denials vs. **CARC-45** contractual adjustments) onto Liquid-Clustered (`CLUSTER BY`) Gold Delta tables: `gold_adjudicated_claims` and `gold_clearinghouse_kpi_summary`.
- Formats outbound X12 835 remittance segments (`ISA` / `GS` / `ST*835` / `BPR` / `CLP` / `CAS`) on Spark executors per clearinghouse and exports `.edi` files to Unity Catalog Volumes without driver `.collect()` bottlenecks.

### HIPAA Data Governance & Security (`src/05_hipaa_uc_governance.sql`)
- Classifies PHI columns (`member_id`, `icd10_code`) using Unity Catalog Governed Tags (`pii_phi = 'true'`).
- Enforces schema-level Attribute-Based Access Control (ABAC) Column Masks (`MBR-****-143`, `M54.***`) and Zone-Based Row-Level Security (`payer_region`) dynamically via SQL UDFs.

### CI/CD & Orchestration (`databricks.yml` & `.github/workflows/ci_validate.yml`)
- Packages pipelines and multi-task workflows as Databricks Asset Bundles with automated GitHub Actions validation.

## Live Execution & Governance Proof

### 1. Lakeflow Spark Declarative Pipeline (SDP) Lineage & Expectations

End-to-end streaming DAG ingesting clearinghouse `.edi` files via Auto Loader, routing malformed records to Quarantine, and enriching valid claims with SCD Type 2 coverage and ICD-10 chapters:

![SDP Pipeline Lineage](docs/images/healthcare-payer-claims-sdp-1.PNG)

![SDP Pipeline Tables and Expectations](docs/images/healthcare-payer-claims-sdp-2.PNG)

### 2. HIPAA Unity Catalog Column Masking & Row-Level Security (RLS)

Querying `workspace.healthcare_payer.gold_adjudicated_claims` as a standard analyst automatically masks `member_id` and `icd10_code` via the schema-level ABAC policy, while restricting visibility to authorized regional zones (`NORTH_ZONE`):

![ABAC Column Masking and RLS](docs/images/ABAC_policy.PNG)

## Repository Structure

```text
.
├── databricks.yml                         # Databricks Asset Bundle config
├── .github/
│   └── workflows/
│       └── ci_validate.yml                # GitHub Actions bundle validation
├── docs/
│   └── images/                            # Architecture & proof screenshots
└── src/
    ├── 01_ingest_oltp_834_bronze.py       # Incremental watermark ingestion (834 + members)
    ├── 02_silver_member_scd2.py           # SCD Type 2 member coverage dimension
    ├── 03_claims_sdp_pipeline.py          # Lakeflow SDP: 837 parsing, DQ, enrichment
    ├── 04_gold_adjudicate_835.py          # Adjudication + outbound 835 generation
    └── 05_hipaa_uc_governance.sql         # Governed tags, ABAC masks, RLS
```

## Tech Stack

- **Platform & Compute:** Databricks Lakehouse, Unity Catalog, Serverless Compute, Lakeflow Spark Declarative Pipelines (SDP), Lakeflow Jobs, Databricks Asset Bundles (DABs)
- **Languages & Storage:** PySpark, Spark SQL, Delta Lake (Liquid Clustering, `MERGE INTO`, Auto Loader)
- **Governance & CI/CD:** Unity Catalog Governed Tags, Schema-Level ABAC Policies, Row-Level Security, GitHub Actions
- **Healthcare Standards:** ANSI X12 837 (Claims), 834 (Enrollment), 835 (Remittance Advice), ICD-10-CM, NPI, CARC
