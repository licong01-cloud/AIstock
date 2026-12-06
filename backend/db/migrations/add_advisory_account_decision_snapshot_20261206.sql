-- Advisory decision inputs only; no simulation ledger or recommendation mutations.
CREATE TABLE IF NOT EXISTS app.advisory_account_decision_snapshot (
    snapshot_sha256 text PRIMARY KEY CHECK (snapshot_sha256 ~ '^[0-9a-f]{64}$'),
    account_id text NOT NULL,
    snapshot_stream_id text NOT NULL,
    package_id text NOT NULL,
    manifest_sha256 text NOT NULL CHECK (manifest_sha256 ~ '^[0-9a-f]{64}$'),
    decision_date date NOT NULL,
    data_cutoff date NOT NULL,
    target_trade_date date NOT NULL,
    snapshot_json jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (account_id, snapshot_stream_id, package_id, manifest_sha256, decision_date, data_cutoff, target_trade_date),
    CHECK (data_cutoff <= decision_date AND decision_date <= target_trade_date),
    CHECK (jsonb_typeof(snapshot_json) = 'object'),
    CHECK (snapshot_json ?& ARRAY['owner_scope','snapshot_sha256','account_id','snapshot_stream_id',
        'package_id','manifest_sha256','decision_date','data_cutoff','target_trade_date','corporate_actions']),
    CHECK ((snapshot_json->'corporate_actions'->>'status' = 'RECONCILED') IS TRUE),
    CHECK ((snapshot_json->>'owner_scope' = 'ADVISORY') IS TRUE),
    CHECK ((snapshot_json->>'snapshot_sha256' = snapshot_sha256) IS TRUE),
    CHECK ((snapshot_json->>'account_id' = account_id) IS TRUE),
    CHECK ((snapshot_json->>'snapshot_stream_id' = snapshot_stream_id) IS TRUE),
    CHECK ((snapshot_json->>'package_id' = package_id) IS TRUE),
    CHECK ((snapshot_json->>'manifest_sha256' = manifest_sha256) IS TRUE),
    CHECK ((snapshot_json->>'decision_date' = decision_date::text) IS TRUE),
    CHECK ((snapshot_json->>'data_cutoff' = data_cutoff::text) IS TRUE),
    CHECK ((snapshot_json->>'target_trade_date' = target_trade_date::text) IS TRUE)
);

CREATE OR REPLACE FUNCTION app.reject_advisory_account_snapshot_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Advisory account decision snapshots are immutable';
END;
$$;

DROP TRIGGER IF EXISTS advisory_account_snapshot_immutable ON app.advisory_account_decision_snapshot;
CREATE TRIGGER advisory_account_snapshot_immutable
BEFORE UPDATE OR DELETE ON app.advisory_account_decision_snapshot
FOR EACH ROW EXECUTE FUNCTION app.reject_advisory_account_snapshot_mutation();

COMMENT ON TABLE app.advisory_account_decision_snapshot IS
    'Immutable pre-decision facts from an explicitly bound Advisory account or virtual portfolio; no inferred cash or QE/LocalSIM ledger substitution.';
