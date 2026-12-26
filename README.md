# healthcare-payer-edi-lakehouse
End-to-end Healthcare Payer Lakehouse on Databricks ingesting multi-vendor EDI X12 837 claims &amp; 834 member eligibility via Auto Loader, SCD Type 2, Unity Catalog PHI governance, and Asset Bundles with outbound EDI 835 remittance generation.


# Healthcare Payer EDI X12 Medallion Lakehouse (837 / 834 / 835)

A Databricks Medallion Lakehouse portfolio project modelled on US healthcare payer operations, using **synthetic data only**. It ingests multi-clearinghouse EDI X12 837 claim files and simulated 834 enrollment events (generated as tables, not parsed from X12), maintains point-in-time SCD Type 2 member coverage history, enforces Lakeflow Spark Declarative Pipeline (SDP) data quality expectations, adjudicates claims on Liquid-Clustered Gold tables, and generates vendor-routed outbound EDI X12 835 remittance files.

## Architecture Overview

![Healthcare Payer EDI Medallion Lakehouse Architecture](docs/images/Healthcare_Payer_EDI_Medallion_Lakehouse.png)

## Key Engineering Highlights

### Incremental High-Watermark Ingestion (`src/01_ingest_oltp_834_bronze.py`)
- Uses target-table `MAX(updated_at)` watermarking to incrementally ingest **100,000** chronological EDI 834 enrollment events alongside **1,000** master member demographic records.

### Point-in-Time SCD Type 2 Member Dimension (`src/02_silver_member_scd2.py`)
- Deduplicates enrollment events per `(member_id, effective_date)`.
- Computes non-overlapping `[effective_start, effective_end)` coverage intervals via PySpark `LEAD()` window functions.
- **Handles backdated events:** rebuilds the full timeline for members with new events, then upserts it with Delta `MERGE INTO`.

### Lakeflow Spark Declarative Pipeline (`src/03_claims_sdp_pipeline.py`)
- **Auto Loader (`cloudFiles`):** Incrementally ingests raw `.edi` claim payloads across 4 clearinghouse directories (`availity_837`, `changehc_837`, `waystar_837`, `trizetto_837`).
- **X12 Segment Parsing:** Explodes multi-claim envelopes and extracts `CLM`, `NM1*85`, `NM1*IL`, `DTP*472`, and `HI*ABK` segments via regex extraction.
- **Quarantine & Data Quality Expectations:** Isolates malformed claims (invalid 10-digit NPIs, non-positive billed amounts) into `quarantine_claims_837` (**16 isolated rows**) while enforcing `@dp.expect_all_or_drop` constraints (**152 validated claims**).
- **Clinical & Point-in-Time Enrichment:** Joins claims against `silver_dim_members` (`service_date` within `[effective_start, effective_end)`) and broadcasts 2027 ICD-10-CM clinical chapters (`dim_icd10_chapters`).

### Gold Adjudication & Distributed Outbound EDI 835 (`src/04_gold_adjudicate_835.py`)
- - Keeps a **remittance ledger** so a claim already sent is not exported again.
- Deduplicates resubmitted claims and applies deterministic adjudication rules (**CARC-27** coverage denials vs. **CARC-45** contractual adjustments) onto Liquid-Clustered (`CLUSTER BY`) Gold Delta tables: `gold_adjudicated_claims` and `gold_clearinghouse_kpi_summary`.
- Formats outbound X12 835 remittance segments (`ISA` / `GS` / `ST*835` / `BPR` / `CLP` / `CAS`) on Spark executors; the driver then writes one file per clearinghouse to Unity Catalog Volumes.

### Data Governance & Security (`src/05_hipaa_uc_governance.sql`)
- Classifies PHI columns (`member_id`, `icd10_code`, `disease_category`) on the Gold claims table using Unity Catalog Governed Tags (`pii_phi = 'true'`).
- Enforces schema-level Attribute-Based Access Control (ABAC) Column Masks (`MBR-****-143`, `M54.***`) and zone-based Row-Level Security (`payer_region`) via SQL UDFs, with individual access held in `security_zone_access`.

### CI/CD & Orchestration (`databricks.yml` & `.github/workflows/ci_validate.yml`)
- Packages pipelines and multi-task workflows as Databricks Asset Bundles. GitHub Actions checks Python syntax and YAML readability.
- GitHub Actions runs `pytest` unit tests for the SCD2 timeline logic.

## Live Execution & Governance Proof

### 1. Lakeflow Spark Declarative Pipeline (SDP) Lineage & Expectations

End-to-end streaming DAG ingesting clearinghouse `.edi` files via Auto Loader, routing malformed records to Quarantine, and enriching valid claims with SCD Type 2 coverage and ICD-10 chapters:

![SDP Pipeline Lineage](docs/images/healthcare-payer-claims-sdp-1.PNG)

![SDP Pipeline Tables and Expectations](docs/images/healthcare-payer-claims-sdp-2.PNG)

### 2. Unity Catalog Column Masking & Row-Level Security (RLS)

Querying `workspace.healthcare_payer.gold_adjudicated_claims` as a standard analyst masks PHI columns through the schema-level ABAC policy and shows only the zones that user is allowed to see. (Screenshot from the first version, before `disease_category` was masked.)

![ABAC Column Masking and RLS](docs/images/ABAC_policy.PNG)

## Running It

The code uses the `env_suffix` setting and defaults to `_dev`, so it writes to `healthcare_payer_dev`. Run `00` to `05` in order. For `03`, create a pipeline with default schema `healthcare_payer_dev` and configuration `env_suffix = _dev`. In `05`, the schema name is set in the SQL.

## Known Limitations

- Cancelled or moved enrollment periods are not handled, and past claims are not re-adjudicated.
- Sent claims are not reversed or corrected. A failure between writing an 835 file and updating the ledger could resend claims.
- The 835 output is simplified and not validated against the X12 implementation guide.
- Masking and row filtering cover the Gold claims table only.
- Unit tests cover the SCD2 timeline logic only, and `databricks.yml` does not yet set the environment.

## Repository Structure

```text
.
├── databricks.yml                         # Databricks Asset Bundle config
├── .github/
│   └── workflows/
│       └── ci_validate.yml                # GitHub Actions syntax checks
├── docs/
│   └── images/                            # Architecture & proof screenshots
├── tests/
│   └── test_scd2.py                       # pytest unit tests
└── src/
    ├── 01_ingest_oltp_834_bronze.py       # Incremental watermark ingestion (834 + members)
    ├── scd2_logic.py                      # SCD2 timeline function (unit tested)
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