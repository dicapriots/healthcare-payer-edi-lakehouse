 USE CATALOG workspace;
-- To run for another environment, change the schema here and in the ON SCHEMA line below
USE SCHEMA healthcare_payer_dev;

-- 1. Tag PHI Columns using the Governed Tag Key ('pii_phi' = 'true')
ALTER TABLE gold_adjudicated_claims
ALTER COLUMN member_id SET TAGS ('pii_phi' = 'true');

ALTER TABLE gold_adjudicated_claims
ALTER COLUMN icd10_code SET TAGS ('pii_phi' = 'true');

ALTER TABLE gold_adjudicated_claims
ALTER COLUMN disease_category SET TAGS ('pii_phi' = 'true');

-- 2. Define Context-Aware PHI Masking UDF (Handles Member IDs & ICD-10 Codes cleanly)
CREATE OR REPLACE FUNCTION mask_hipaa_phi(val STRING)
RETURNS STRING
RETURN CASE
    WHEN is_account_group_member('hipaa_phi_auditors') THEN val
    WHEN val LIKE 'MBR%' THEN CONCAT('MBR-****-', RIGHT(val, 3))
    WHEN val RLIKE '^[A-Z][0-9]{2}' THEN CONCAT(LEFT(val, 3), '.***')
    ELSE '***MASKED***'
END;

-- 3. Define Role-Based Row-Level Security (RLS) Filter across Payer Zones
-- Individual zone access lives in a table, so no email address is stored in the code
CREATE TABLE IF NOT EXISTS security_zone_access (user_email STRING, zone STRING);

MERGE INTO security_zone_access AS t
USING (SELECT current_user() AS user_email, 'NORTH_ZONE' AS zone) AS s
ON t.user_email = s.user_email AND t.zone = s.zone
WHEN NOT MATCHED THEN INSERT *;

CREATE OR REPLACE FUNCTION filter_payer_region(payer_region STRING)
RETURNS BOOLEAN
RETURN
    is_account_group_member('hipaa_phi_auditors')
    OR (is_account_group_member('south_zone_analysts') AND payer_region = 'SOUTH_ZONE')
    OR (is_account_group_member('north_zone_analysts') AND payer_region = 'NORTH_ZONE')
    OR EXISTS (
        SELECT 1 FROM security_zone_access a
        WHERE a.user_email = current_user() AND a.zone = payer_region
    );

-- 4. Unity Catalog ABAC Schema-Level Policy (Automatically masks ANY column tagged pii_phi='true')
CREATE OR REPLACE POLICY hide_tagged_phi_policy
ON SCHEMA workspace.healthcare_payer_dev
COMMENT 'HIPAA ABAC Policy: Automatically masks any column tagged with pii_phi = true'
COLUMN MASK mask_hipaa_phi
TO `account users`
FOR TABLES
MATCH COLUMNS hasTagValue('pii_phi', 'true') AS masked_col
ON COLUMN masked_col;

-- 5. Apply Regional Row-Level Security Filter on payer_region
ALTER TABLE gold_adjudicated_claims
SET ROW FILTER filter_payer_region ON (payer_region);

-- 6. Verify Masked Output & Row-Level Security (Shows NORTH_ZONE only with masked PHI!)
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
FROM gold_adjudicated_claims
LIMIT 15;
