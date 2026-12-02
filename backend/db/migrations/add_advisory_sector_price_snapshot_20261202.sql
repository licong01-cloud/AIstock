BEGIN;

CREATE TABLE IF NOT EXISTS app.advisory_sector_price_binding (
    model_family TEXT PRIMARY KEY CHECK (model_family = 'M1_SECTOR_PRICE_VALUE_V1'),
    program_id TEXT REFERENCES app.advisory_program(program_id),
    config_identity TEXT CHECK (config_identity ~ '^[0-9a-f]{64}$'),
    status TEXT NOT NULL CHECK (status IN ('READY','FAILED')),
    error_json JSONB,
    last_scanned_list_version_id TEXT,
    checked_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
ALTER TABLE app.advisory_sector_price_binding ADD COLUMN IF NOT EXISTS last_scanned_list_version_id TEXT;
COMMENT ON TABLE app.advisory_sector_price_binding IS 'M1 navigation-only collector configuration, not a strategy activation or qualification authority; written by collector, read by UI API.';
COMMENT ON COLUMN app.advisory_sector_price_binding.model_family IS 'Fixed M1 model-family namespace; never a confirmed economic model role.';
COMMENT ON COLUMN app.advisory_sector_price_binding.program_id IS 'Original model program scope; null only when configuration failed before scope resolution.';
COMMENT ON COLUMN app.advisory_sector_price_binding.config_identity IS 'SHA256 of verified configuration, model metadata and complete industry-authority file pins; null on initial configuration failure.';
COMMENT ON COLUMN app.advisory_sector_price_binding.status IS 'READY means configuration verified, not that a price snapshot or economic benefit exists; FAILED is visible and cannot serve stale current results.';
COMMENT ON COLUMN app.advisory_sector_price_binding.error_json IS 'Nullable sector_snapshot_error_v1 JSON; sanitized error type/reason only, never credentials or fake empty success.';
COMMENT ON COLUMN app.advisory_sector_price_binding.last_scanned_list_version_id IS 'Nullable original-list scan cursor. One historical list is reconciled per existing scheduler cycle; reset on configuration identity change, no browser enqueue.';
COMMENT ON COLUMN app.advisory_sector_price_binding.checked_at IS 'Actual collector configuration-check time, UTC timestamptz; not original signal time.';

CREATE TABLE IF NOT EXISTS app.advisory_sector_price_snapshot (
    snapshot_id TEXT PRIMARY KEY CHECK (snapshot_id ~ '^[0-9a-f]{64}$'),
    program_id TEXT NOT NULL REFERENCES app.advisory_program(program_id),
    list_version_id TEXT NOT NULL REFERENCES app.advisory_recommendation_list_version(list_version_id),
    target_date DATE NOT NULL,
    config_identity TEXT NOT NULL CHECK (config_identity ~ '^[0-9a-f]{64}$'),
    source_revision_sha256 TEXT NOT NULL CHECK (source_revision_sha256 ~ '^[0-9a-f]{64}$'),
    source_versions_json JSONB NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('GENERATING','READY','FAILED')),
    lease_token TEXT,
    lease_expires_at TIMESTAMPTZ,
    retry_at TIMESTAMPTZ,
    attempt_no INTEGER NOT NULL DEFAULT 1 CHECK (attempt_no > 0),
    captured_at TIMESTAMPTZ,
    payload_json JSONB,
    payload_sha256 TEXT CHECK (payload_sha256 ~ '^[0-9a-f]{64}$'),
    error_json JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    completed_at TIMESTAMPTZ,
    UNIQUE (list_version_id, config_identity, source_revision_sha256),
    CHECK ((status = 'READY' AND payload_json IS NOT NULL AND payload_sha256 IS NOT NULL
                AND captured_at IS NOT NULL AND completed_at IS NOT NULL AND error_json IS NULL)
        OR (status IN ('GENERATING','FAILED') AND payload_json IS NULL AND payload_sha256 IS NULL)),
    CHECK (status <> 'GENERATING' OR (lease_token IS NOT NULL AND lease_expires_at IS NOT NULL)),
    CHECK (status <> 'FAILED' OR error_json IS NOT NULL)
);
CREATE INDEX IF NOT EXISTS ix_advisory_sector_price_snapshot_lookup
    ON app.advisory_sector_price_snapshot(program_id, list_version_id, config_identity, created_at DESC);
COMMENT ON TABLE app.advisory_sector_price_snapshot IS 'Versioned M1 navigation price-condition snapshots and durable collection leases. READY payloads are immutable; reconstruction is not original prospective capture.';
COMMENT ON COLUMN app.advisory_sector_price_snapshot.snapshot_id IS 'SHA256 request identity over program/list/configuration/source revision; idempotent retry key, not a generated timestamp.';
COMMENT ON COLUMN app.advisory_sector_price_snapshot.program_id IS 'Original published-list program; must equal verified M1 model scope.';
COMMENT ON COLUMN app.advisory_sector_price_snapshot.list_version_id IS 'Exact original published recommendation list; ranks and entered/exited roster are preserved.';
COMMENT ON COLUMN app.advisory_sector_price_snapshot.target_date IS 'Target trading date T from original list, not capture date or current date.';
COMMENT ON COLUMN app.advisory_sector_price_snapshot.config_identity IS 'Content identity of verified model/configuration/industry authority; new identity creates a new result version.';
COMMENT ON COLUMN app.advisory_sector_price_snapshot.source_revision_sha256 IS 'SHA256 sector_snapshot_sources_v1, binding original list, shared partition revisions and canonical PIT binding; rechecked before completion.';
COMMENT ON COLUMN app.advisory_sector_price_snapshot.source_versions_json IS 'sector_snapshot_sources_v1 JSONB: original list hash, window partition revisions and canonical PIT binding; source is existing DB, not native historical capture.';
COMMENT ON COLUMN app.advisory_sector_price_snapshot.status IS 'GENERATING/READY/FAILED collection state; READY can contain UNKNOWN prices and never means a positive stock recommendation.';
COMMENT ON COLUMN app.advisory_sector_price_snapshot.lease_token IS 'Nullable random attempt token; only current unexpired owner may complete/fail collection.';
COMMENT ON COLUMN app.advisory_sector_price_snapshot.lease_expires_at IS 'UTC collection lease expiry; an expired GENERATING row may be resumed after process restart.';
COMMENT ON COLUMN app.advisory_sector_price_snapshot.retry_at IS 'Nullable UTC next retry time for a visible failed attempt; not permission for browser-triggered computation.';
COMMENT ON COLUMN app.advisory_sector_price_snapshot.attempt_no IS 'Number of claimed attempts for this exact request identity, including expired-lease recovery.';
COMMENT ON COLUMN app.advisory_sector_price_snapshot.captured_at IS 'Actual start of successful computation in UTC; cannot be backdated to original decision day.';
COMMENT ON COLUMN app.advisory_sector_price_snapshot.payload_json IS 'economic_sector_daily_service_v1 JSONB: full CNY multi-interval sets, bps metrics, UNKNOWN counts/reasons, model/input receipts. NAVIGATION_ONLY, deployable=false, fit_count=0; null until READY.';
COMMENT ON COLUMN app.advisory_sector_price_snapshot.payload_sha256 IS 'Nullable SHA256 of complete stored computation JSON, including original receipts; verified on readback.';
COMMENT ON COLUMN app.advisory_sector_price_snapshot.error_json IS 'Nullable sector_snapshot_error_v1 JSONB; sanitized reason/type only, failure is not empty recommendation success.';
COMMENT ON COLUMN app.advisory_sector_price_snapshot.created_at IS 'Actual UTC first claim time for this version; old READY versions remain auditable.';
COMMENT ON COLUMN app.advisory_sector_price_snapshot.completed_at IS 'Nullable actual UTC completion time; exists only for completed READY version.';

COMMIT;
