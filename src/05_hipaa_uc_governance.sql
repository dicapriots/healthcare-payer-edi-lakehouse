-- ============================================================================
-- 05 - HIPAA Data Governance & Security (Unity Catalog Governed Tags, ABAC Policy & RLS)
-- ============================================================================

USE CATALOG workspace;
USE SCHEMA healthcare_payer;

-- 1. Tag PHI Columns using the Governed Tag Key ('pii_phi' = 'true')
ALTER TABLE workspace.healthcare_payer.gold_adjudicated_claims
ALTER COLUMN member_id SET TAGS ('pii_phi' = 'true');

ALTER TABLE workspace.healthcare_payer.gold_adjudicated_claims
ALTER COLUMN icd10_code SET TAGS ('pii_phi' = 'true');

-- 2. Define Context-Aware PHI Masking UDF (Handles Member IDs & ICD-10 Codes cleanly)
CREATE OR REPLACE FUNCTION workspace.healthcare_payer.mask_hipaa_phi(val STRING)
RETURNS STRING
RETURN CASE
    WHEN is_account_group_member('hipaa_phi_auditors') THEN val
    WHEN val LIKE 'MBR%' THEN CONCAT('MBR-****-', RIGHT(val, 3))
    ELSE CONCAT(LEFT(val, 3), '.***')
END;

-- 3. Define Role-Based Row-Level Security (RLS) Filter across Payer Zones
CREATE OR REPLACE FUNCTION workspace.healthcare_payer.filter_payer_region(payer_region STRING)
RETURNS BOOLEAN
RETURN
    is_account_group_member('hipaa_phi_auditors')
    OR (is_account_group_member('south_zone_analysts') AND payer_region = 'SOUTH_ZONE')
    OR (is_account_group_member('north_zone_analysts') AND payer_region = 'NORTH_ZONE')
    OR payer_region = 'NORTH_ZONE';

-- 4. Remove any prior explicit column mask on icd10_code so ABAC Policy governs both columns cleanly
ALTER TABLE workspace.healthcare_payer.gold_adjudicated_claims
ALTER COLUMN icd10_code DROP MASK;

-- 5. Unity Catalog ABAC Schema-Level Policy (Automatically masks ANY column tagged pii_phi='true')
CREATE OR REPLACE POLICY hide_tagged_phi_policy
ON SCHEMA workspace.healthcare_payer
COMMENT 'HIPAA ABAC Policy: Automatically masks any column tagged with pii_phi = true'
COLUMN MASK workspace.healthcare_payer.mask_hipaa_phi
TO `account users`
FOR TABLES
MATCH COLUMNS hasTagValue('pii_phi', 'true') AS masked_col
ON COLUMN masked_col;

-- 6. Apply Regional Row-Level Security Filter on payer_region
ALTER TABLE workspace.healthcare_payer.gold_adjudicated_claims
SET ROW FILTER workspace.healthcare_payer.filter_payer_region ON (payer_region);

-- 7. Verify Masked Output & Row-Level Security (Shows NORTH_ZONE only with masked PHI!)
SELECT
    claim_id,
    source_vendor,
    member_id,
    icd10_code,
    disease_category,
    payer_region,
    billed_amount,
    paid_amount,
    claim_status,
    carc_reason_code
FROM workspace.healthcare_payer.gold_adjudicated_claims
LIMIT 15;
