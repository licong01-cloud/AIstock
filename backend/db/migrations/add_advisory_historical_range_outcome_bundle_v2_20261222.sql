-- Permit immutable OUTCOME bundle locators while preserving single-file CAS refs.
-- Apply through the explicit DEV/release migration workflow.

BEGIN;

CREATE OR REPLACE FUNCTION app.advisory_historical_range_artifact_ref_is_valid(
    value JSONB,
    expected_kind TEXT,
    expected_hash TEXT
)
RETURNS BOOLEAN AS $$
DECLARE
    namespace TEXT;
BEGIN
    namespace := CASE expected_kind
        WHEN 'SOURCE_REQUIREMENT_PLAN' THEN 'source-requirement-plans'
        WHEN 'SOURCE_CATALOG_CHECKPOINT' THEN 'source-catalog-checkpoints'
        WHEN 'HMM_BINDING_SET' THEN 'hmm-binding-sets'
        WHEN 'REQUEST' THEN 'requests'
        WHEN 'DATE_PLAN' THEN 'date-plans'
        WHEN 'FROZEN_PROGRAM' THEN 'frozen-programs'
        WHEN 'CANDIDATE_ARTIFACT' THEN 'candidate-artifacts'
        WHEN 'DECISION_MARK_SET' THEN 'decision-mark-sets'
        WHEN 'DAY_RECEIPT' THEN 'day-receipts'
        WHEN 'RANGE_RECEIPT' THEN 'range-receipts'
        WHEN 'OUTCOME_REFRESH_RECEIPT' THEN 'outcome-refresh-receipts'
        WHEN 'DATASET_BRIDGE_RECEIPT' THEN 'dataset-bridge-receipts'
        WHEN 'OUTCOME' THEN 'outcomes'
        WHEN 'SUMMARY' THEN 'summaries'
        WHEN 'DATASET_BRIDGE' THEN 'dataset-bridges'
        ELSE NULL
    END;
    RETURN namespace IS NOT NULL
       AND jsonb_typeof(value) = 'object'
       AND value->>'schema_version' = 'advisory_historical_range_artifact_ref_v1'
       AND value->>'artifact_kind' = expected_kind
       AND COALESCE(value->>'relative_path', '') <> ''
       AND COALESCE(value->>'producer_contract_version', '') <> ''
       AND COALESCE(value->>'payload_schema_version', '') <> ''
       AND app.advisory_historical_range_is_sha256(value->>'semantic_content_hash')
       AND app.advisory_historical_range_is_sha256(value->>'payload_sha256')
       AND app.advisory_historical_range_is_sha256(value->>'file_sha256')
       AND (
           value->>'relative_path' = namespace || '/' || (value->>'semantic_content_hash') || '.json'
           OR (
               expected_kind = 'OUTCOME'
               AND value->>'relative_path' = 'outcome-bundles/' || (value->>'file_sha256') || '.jsonl.zst'
           )
       )
       AND (expected_hash IS NULL OR value->>'semantic_content_hash' = expected_hash);
END;
$$ LANGUAGE plpgsql IMMUTABLE;

COMMIT;
