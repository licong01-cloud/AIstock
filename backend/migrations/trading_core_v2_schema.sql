-- Trading Core v2 / Strategy Package / Selection Center / Paper v2 schema.
-- Keep this migration explicit; business services must not run DDL implicitly.

CREATE SCHEMA IF NOT EXISTS strategy_pkg;
CREATE SCHEMA IF NOT EXISTS selection;
CREATE SCHEMA IF NOT EXISTS paper_v2;
CREATE SCHEMA IF NOT EXISTS trading_core;

CREATE TABLE IF NOT EXISTS market.dataset_date_refresh_audit (
    dataset TEXT NOT NULL,
    trade_date DATE NOT NULL,
    data_source TEXT NOT NULL,
    job_id UUID,
    status TEXT NOT NULL CHECK (status IN ('success', 'failed')),
    row_count INTEGER NOT NULL DEFAULT 0 CHECK (row_count >= 0),
    refreshed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    error_message TEXT,
    data_max_at TIMESTAMPTZ,
    written_rows BIGINT CHECK (written_rows IS NULL OR written_rows >= 0),
    expected_rows BIGINT CHECK (expected_rows IS NULL OR expected_rows >= 0),
    coverage_ratio NUMERIC(12, 8) CHECK (coverage_ratio IS NULL OR (coverage_ratio >= 0 AND coverage_ratio <= 1.5)),
    quality_status TEXT NOT NULL DEFAULT 'unknown',
    failure_category TEXT,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    PRIMARY KEY (dataset, trade_date, data_source)
);

COMMENT ON TABLE market.dataset_date_refresh_audit IS 'AIstock dataset/date readiness ledger used by local data management, Selection Center, and Paper v2 fail-fast data gates.';
COMMENT ON COLUMN market.dataset_date_refresh_audit.dataset IS 'Logical dataset key, for example suspend_d, stk_limit, kline_daily_raw, or sector_data.';
COMMENT ON COLUMN market.dataset_date_refresh_audit.trade_date IS 'Trading date or effective dataset date that this readiness row describes.';
COMMENT ON COLUMN market.dataset_date_refresh_audit.data_source IS 'Provider or process that produced the readiness row, such as tushare, tdx_api, sector_builder, or seed_existing_rows.';
COMMENT ON COLUMN market.dataset_date_refresh_audit.job_id IS 'Optional market.ingestion_jobs.job_id that produced the latest readiness state for this dataset/date/source.';
COMMENT ON COLUMN market.dataset_date_refresh_audit.status IS 'Readiness status; success means the dataset/date/source is usable, failed means it must not pass Paper v2/local data gates.';
COMMENT ON COLUMN market.dataset_date_refresh_audit.row_count IS 'Final usable row count present for this dataset/date after the refresh attempt completed.';
COMMENT ON COLUMN market.dataset_date_refresh_audit.refreshed_at IS 'Timestamp when the readiness row was written or updated by the refresh/audit process.';
COMMENT ON COLUMN market.dataset_date_refresh_audit.error_message IS 'Provider, validation, or persistence error message for failed refresh attempts.';
COMMENT ON COLUMN market.dataset_date_refresh_audit.data_max_at IS 'Precise maximum source data timestamp covered by this row for intraday or timestamped datasets; NULL for date-only datasets.';
COMMENT ON COLUMN market.dataset_date_refresh_audit.written_rows IS 'Rows written or touched by the latest refresh attempt for this dataset/date/source; NULL when unknown.';
COMMENT ON COLUMN market.dataset_date_refresh_audit.expected_rows IS 'Optional expected usable row count for coverage checks on this dataset/date.';
COMMENT ON COLUMN market.dataset_date_refresh_audit.coverage_ratio IS 'Optional row_count divided by expected_rows; values below dataset policy thresholds indicate low coverage.';
COMMENT ON COLUMN market.dataset_date_refresh_audit.quality_status IS 'Quality classification such as ok, unknown, empty_valid, empty_invalid, low_coverage, upstream_not_published, provider_unavailable, or error.';
COMMENT ON COLUMN market.dataset_date_refresh_audit.failure_category IS 'Machine-readable failure reason for retry/self-healing decisions, for example audit_stale, empty_invalid, or provider_unavailable.';
COMMENT ON COLUMN market.dataset_date_refresh_audit.metadata IS 'Additional JSON context including API name, ingestion mode, table, source script, and validation notes.';

CREATE TABLE IF NOT EXISTS strategy_pkg.package (
    package_id TEXT PRIMARY KEY,
    package_name TEXT NOT NULL,
    package_version TEXT NOT NULL,
    source_type TEXT NOT NULL CHECK (source_type IN ('qe_experiment', 'qe_evolution_loop', 'candidate_strategy_package', 'multi_alpha_combine_run', 'verified_qe_replay')),
    source_id TEXT NOT NULL,
    loop_id TEXT,
    run_id TEXT,
    package_status TEXT NOT NULL,
    manifest_json JSONB NOT NULL,
    manifest_sha256 TEXT NOT NULL,
    paper_portfolio_count INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS strategy_pkg.candidate_strategy_package (
    candidate_id TEXT PRIMARY KEY,
    candidate_version INTEGER NOT NULL DEFAULT 1 CHECK (candidate_version > 0),
    source_type TEXT NOT NULL CHECK (source_type IN ('qe_experiment', 'qe_evolution_loop', 'candidate_strategy_package')),
    source_id TEXT NOT NULL,
    source_task_id TEXT,
    source_loop_id TEXT,
    source_experiment_id TEXT,
    archive_run_id TEXT,
    display_name TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'DELETED')),
    snapshot_config_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    factor_manifest_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    model_manifest_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    strategy_manifest_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    metric_snapshot_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    artifact_refs_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    completeness_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    eligibility_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    audit_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_by TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    deleted_by TEXT,
    deleted_at TIMESTAMPTZ,
    delete_reason TEXT,
    UNIQUE (source_type, source_id, candidate_version)
);

CREATE INDEX IF NOT EXISTS idx_strategy_pkg_candidate_source
    ON strategy_pkg.candidate_strategy_package(source_type, source_id, status);

CREATE INDEX IF NOT EXISTS idx_strategy_pkg_candidate_status
    ON strategy_pkg.candidate_strategy_package(status, created_at DESC);

CREATE TABLE IF NOT EXISTS strategy_pkg.candidate_strategy_package_audit (
    audit_id BIGSERIAL PRIMARY KEY,
    candidate_id TEXT NOT NULL REFERENCES strategy_pkg.candidate_strategy_package(candidate_id) ON DELETE RESTRICT,
    action TEXT NOT NULL,
    actor TEXT NOT NULL,
    context JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS strategy_pkg.package_status_event (
    event_id BIGSERIAL PRIMARY KEY,
    package_id TEXT NOT NULL REFERENCES strategy_pkg.package(package_id),
    from_status TEXT,
    to_status TEXT NOT NULL,
    reason TEXT,
    context JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS strategy_pkg.promotion_review (
    review_id TEXT PRIMARY KEY,
    source_type TEXT NOT NULL CHECK (source_type IN ('qe_experiment', 'qe_evolution_loop', 'candidate_strategy_package')),
    source_id TEXT NOT NULL,
    task_id TEXT,
    loop_id TEXT,
    experiment_id TEXT,
    status TEXT NOT NULL CHECK (status IN ('AUTO_CANDIDATE', 'REVIEW_PENDING', 'REVIEW_REJECTED', 'SOTA_APPROVED')),
    requested_by TEXT NOT NULL,
    reviewer TEXT,
    review_reason TEXT,
    decision_reason TEXT,
    source_metrics_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    audit_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    decided_at TIMESTAMPTZ,
    UNIQUE (source_type, source_id)
);

COMMENT ON TABLE strategy_pkg.promotion_review IS 'Manual SOTA promotion review ledger for QE experiments or evolution loops; REVIEW_PENDING is created by user action and does not imply approved SOTA or Paper eligibility.';
COMMENT ON COLUMN strategy_pkg.promotion_review.review_id IS 'Stable review identifier generated by AIstock promotion workflow, prefixed pr_.';
COMMENT ON COLUMN strategy_pkg.promotion_review.source_type IS 'Source object type for the candidate, currently qe_experiment or qe_evolution_loop.';
COMMENT ON COLUMN strategy_pkg.promotion_review.source_id IS 'Stable source object identifier; unique with source_type to make repeated manual requests idempotent.';
COMMENT ON COLUMN strategy_pkg.promotion_review.task_id IS 'Optional QE task id for evolution-loop sources, retained for audit and UI filtering.';
COMMENT ON COLUMN strategy_pkg.promotion_review.loop_id IS 'Optional QE evolution loop id in database form, usually {task_id}_Loop{N}.';
COMMENT ON COLUMN strategy_pkg.promotion_review.experiment_id IS 'Optional QE experiment id associated with the promoted source.';
COMMENT ON COLUMN strategy_pkg.promotion_review.status IS 'Promotion lifecycle status; AUTO_CANDIDATE is an unapproved automatic discovery, REVIEW_PENDING awaits human review, and SOTA_APPROVED requires explicit future approval.';
COMMENT ON COLUMN strategy_pkg.promotion_review.requested_by IS 'User, UI actor, or service identity that requested manual SOTA review.';
COMMENT ON COLUMN strategy_pkg.promotion_review.reviewer IS 'Human reviewer identity that made a future approval or rejection decision; NULL while pending.';
COMMENT ON COLUMN strategy_pkg.promotion_review.review_reason IS 'Requester-supplied reason or note captured when creating the review.';
COMMENT ON COLUMN strategy_pkg.promotion_review.decision_reason IS 'Reviewer-supplied approval or rejection rationale; NULL while pending.';
COMMENT ON COLUMN strategy_pkg.promotion_review.source_metrics_json IS 'Snapshot of source QE metrics at request time; display/audit evidence only, not recomputed by this table.';
COMMENT ON COLUMN strategy_pkg.promotion_review.audit_json IS 'Machine-readable audit context including workflow source, candidate state, non-approval flags, and Paper eligibility false by default.';
COMMENT ON COLUMN strategy_pkg.promotion_review.created_at IS 'Timestamp when the manual promotion review row was created.';
COMMENT ON COLUMN strategy_pkg.promotion_review.updated_at IS 'Timestamp when the promotion review row was last updated.';
COMMENT ON COLUMN strategy_pkg.promotion_review.decided_at IS 'Timestamp of a future human approval or rejection decision; NULL for REVIEW_PENDING.';

CREATE TABLE IF NOT EXISTS strategy_pkg.package_asset (
    asset_id BIGSERIAL PRIMARY KEY,
    package_id TEXT NOT NULL REFERENCES strategy_pkg.package(package_id),
    asset_type TEXT NOT NULL,
    asset_ref TEXT NOT NULL,
    asset_sha256 TEXT,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS strategy_pkg.selection_score_artifact (
    artifact_id TEXT PRIMARY KEY,
    package_id TEXT NOT NULL REFERENCES strategy_pkg.package(package_id),
    manifest_sha256 TEXT NOT NULL,
    trade_date DATE NOT NULL,
    data_source TEXT NOT NULL,
    runtime_config_hash TEXT NOT NULL,
    scores_json JSONB NOT NULL,
    artifact_sha256 TEXT NOT NULL,
    score_count INTEGER NOT NULL CHECK (score_count >= 0),
    universe_count INTEGER NOT NULL CHECK (universe_count >= 0),
    top_score_symbol TEXT,
    status TEXT NOT NULL CHECK (status IN ('SUCCEEDED', 'FAILED')),
    error_json JSONB,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    artifact_contract_version TEXT,
    artifact_payload_sha256 TEXT,
    artifact_input_context_hash TEXT,
    source_revision_set_hash TEXT,
    asset_closure_hash TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (package_id, manifest_sha256, trade_date, data_source, runtime_config_hash)
);

COMMENT ON TABLE strategy_pkg.selection_score_artifact IS 'Immutable ranked raw-score artifact for one StrategyPackage inference input context; v2 rows carry an immutable evidence header.';
COMMENT ON COLUMN strategy_pkg.selection_score_artifact.artifact_id IS 'Stable artifact row identifier; v2 retries return the original row instead of replacing it.';
COMMENT ON COLUMN strategy_pkg.selection_score_artifact.package_id IS 'StrategyPackage that produced the raw ranked scores.';
COMMENT ON COLUMN strategy_pkg.selection_score_artifact.manifest_sha256 IS 'Frozen StrategyPackage manifest hash used for inference.';
COMMENT ON COLUMN strategy_pkg.selection_score_artifact.trade_date IS 'Requested inference trade date; the effective score date is recorded in v2 input-context evidence.';
COMMENT ON COLUMN strategy_pkg.selection_score_artifact.data_source IS 'Authoritative market data source label used for inference.';
COMMENT ON COLUMN strategy_pkg.selection_score_artifact.runtime_config_hash IS 'Score-production runtime hash; v2 includes a fixed artifact contract marker but excludes capture mode.';
COMMENT ON COLUMN strategy_pkg.selection_score_artifact.scores_json IS 'Canonical ordered raw score rows before HMM, risk, and tradability stages.';
COMMENT ON COLUMN strategy_pkg.selection_score_artifact.artifact_sha256 IS 'SHA256 hash of canonical scores_json; retained for legacy compatibility.';
COMMENT ON COLUMN strategy_pkg.selection_score_artifact.score_count IS 'Count of raw scored rows stored in scores_json.';
COMMENT ON COLUMN strategy_pkg.selection_score_artifact.universe_count IS 'Actual authoritative inference input universe count, not a copy of score_count.';
COMMENT ON COLUMN strategy_pkg.selection_score_artifact.top_score_symbol IS 'Highest-ranked raw score symbol when score_count is positive.';
COMMENT ON COLUMN strategy_pkg.selection_score_artifact.status IS 'Artifact producer status; SUCCEEDED may represent a proven valid no-candidate raw outcome.';
COMMENT ON COLUMN strategy_pkg.selection_score_artifact.error_json IS 'Structured producer error context for failed artifacts.';
COMMENT ON COLUMN strategy_pkg.selection_score_artifact.metadata IS 'Diagnostic and provider metadata; immutable v2 semantic identity is carried by explicit hash columns.';
COMMENT ON COLUMN strategy_pkg.selection_score_artifact.artifact_contract_version IS 'NULL for legacy rows; selection_score_artifact_v2 enables immutable prospective evidence semantics.';
COMMENT ON COLUMN strategy_pkg.selection_score_artifact.artifact_payload_sha256 IS 'SHA256 hash of the v2 canonical artifact header; unique for non-legacy rows.';
COMMENT ON COLUMN strategy_pkg.selection_score_artifact.artifact_input_context_hash IS 'SHA256 hash of raw score/cutoff/calendar input identity without Program or capture context.';
COMMENT ON COLUMN strategy_pkg.selection_score_artifact.source_revision_set_hash IS 'SHA256 hash of source read receipts used by the v2 raw inference artifact.';
COMMENT ON COLUMN strategy_pkg.selection_score_artifact.asset_closure_hash IS 'SHA256 hash of frozen package/model/factor asset closure used by the v2 artifact.';
COMMENT ON COLUMN strategy_pkg.selection_score_artifact.created_at IS 'Artifact creation timestamp; not part of immutable semantic hashes.';

CREATE TABLE IF NOT EXISTS strategy_pkg.validated_execution_policy (
    policy_id TEXT PRIMARY KEY,
    package_id TEXT NOT NULL REFERENCES strategy_pkg.package(package_id),
    manifest_sha256 TEXT NOT NULL,
    policy_name TEXT NOT NULL,
    policy_json JSONB NOT NULL,
    policy_sha256 TEXT NOT NULL,
    algo_code TEXT NOT NULL,
    algo_config JSONB NOT NULL DEFAULT '{}'::jsonb,
    unfilled_handler TEXT,
    unfilled_handler_params JSONB NOT NULL DEFAULT '{}'::jsonb,
    source_backtest_id TEXT NOT NULL,
    source_backtest_status TEXT NOT NULL,
    validation_status TEXT NOT NULL,
    paper_enabled BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (package_id, policy_sha256)
);

CREATE TABLE IF NOT EXISTS strategy_pkg.strategy_runtime_release (
    release_id TEXT PRIMARY KEY,
    package_id TEXT NOT NULL REFERENCES strategy_pkg.package(package_id),
    manifest_sha256 TEXT NOT NULL,
    base_release_id TEXT REFERENCES strategy_pkg.strategy_runtime_release(release_id),
    runtime_profile_id TEXT NOT NULL,
    runtime_profile_version_id TEXT NOT NULL,
    runtime_profile_sha256 TEXT NOT NULL,
    daily_strategy_profile_version_id TEXT NOT NULL,
    execution_policy_version_id TEXT NOT NULL,
    execution_policy_sha256 TEXT NOT NULL,
    tail_policy_version_id TEXT NOT NULL,
    tail_policy_sha256 TEXT NOT NULL,
    release_config_json JSONB NOT NULL,
    release_hash TEXT NOT NULL UNIQUE,
    validation_state TEXT NOT NULL CHECK (
        validation_state IN (
            'DRAFT',
            'SIM_VALIDATING',
            'SIM_PASSED',
            'LIVE_APPROVAL_PENDING',
            'LIVE_APPROVED',
            'RETIRED'
        )
    ),
    validation_evidence JSONB NOT NULL DEFAULT '{}'::jsonb,
    effective_from DATE,
    effective_to DATE,
    created_by TEXT,
    created_reason TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT ck_strategy_runtime_release_window CHECK (effective_to IS NULL OR effective_from IS NULL OR effective_to >= effective_from)
);

COMMENT ON TABLE strategy_pkg.strategy_runtime_release IS 'Immutable broker-neutral StrategyRuntimeRelease combining one StrategyPackage alpha core with versioned runtime, daily, execution, and tail policies.';
COMMENT ON COLUMN strategy_pkg.strategy_runtime_release.release_id IS 'Stable immutable runtime release identifier generated from the canonical release hash.';
COMMENT ON COLUMN strategy_pkg.strategy_runtime_release.package_id IS 'StrategyPackage alpha-core package_id referenced by this runtime release.';
COMMENT ON COLUMN strategy_pkg.strategy_runtime_release.manifest_sha256 IS 'Immutable StrategyPackage manifest hash; factor/model/alpha changes require a new StrategyPackage, not a release override.';
COMMENT ON COLUMN strategy_pkg.strategy_runtime_release.base_release_id IS 'Optional parent release_id when this release is derived from an earlier runtime release.';
COMMENT ON COLUMN strategy_pkg.strategy_runtime_release.runtime_profile_id IS 'Platform runtime profile id containing HMM, stock pool, ST PIT, tradability, blacklist, and risk choices outside StrategyPackage.';
COMMENT ON COLUMN strategy_pkg.strategy_runtime_release.runtime_profile_version_id IS 'Specific runtime profile version used by this release.';
COMMENT ON COLUMN strategy_pkg.strategy_runtime_release.runtime_profile_sha256 IS 'Canonical hash of the runtime profile version used by this release.';
COMMENT ON COLUMN strategy_pkg.strategy_runtime_release.daily_strategy_profile_version_id IS 'Versioned daily strategy profile that maps selection signals to target positions.';
COMMENT ON COLUMN strategy_pkg.strategy_runtime_release.execution_policy_version_id IS 'Backtest or simulation validated minute execution policy version used by this release.';
COMMENT ON COLUMN strategy_pkg.strategy_runtime_release.execution_policy_sha256 IS 'Canonical hash of the validated execution policy JSON.';
COMMENT ON COLUMN strategy_pkg.strategy_runtime_release.tail_policy_version_id IS 'Versioned tail or unfilled-order handling policy used by this release.';
COMMENT ON COLUMN strategy_pkg.strategy_runtime_release.tail_policy_sha256 IS 'Canonical hash of the tail or unfilled-order policy payload.';
COMMENT ON COLUMN strategy_pkg.strategy_runtime_release.release_config_json IS 'Canonical broker-neutral release payload; must not contain alpha-core fields or broker/account/capital binding fields.';
COMMENT ON COLUMN strategy_pkg.strategy_runtime_release.release_hash IS 'Canonical hash of release_config_json; all simulation runs, evidence, plans, and approvals reference this hash.';
COMMENT ON COLUMN strategy_pkg.strategy_runtime_release.validation_state IS 'Runtime release lifecycle state for simulation validation and future live admission.';
COMMENT ON COLUMN strategy_pkg.strategy_runtime_release.validation_evidence IS 'JSON references to LocalSim, MiniQMT SIM, dual-backend oracle, and manual validation evidence.';
COMMENT ON COLUMN strategy_pkg.strategy_runtime_release.effective_from IS 'First trade date where this release may be used for future runs; NULL means no lower bound.';
COMMENT ON COLUMN strategy_pkg.strategy_runtime_release.effective_to IS 'Last trade date where this release may be used for future runs; NULL means open ended.';
COMMENT ON COLUMN strategy_pkg.strategy_runtime_release.created_by IS 'Actor that created this immutable runtime release.';
COMMENT ON COLUMN strategy_pkg.strategy_runtime_release.created_reason IS 'Human-readable reason for creating this release.';
COMMENT ON COLUMN strategy_pkg.strategy_runtime_release.created_at IS 'Timestamp when the release row was created.';
COMMENT ON COLUMN strategy_pkg.strategy_runtime_release.updated_at IS 'Timestamp when release metadata was last updated; immutable identity fields must not change.';

CREATE TABLE IF NOT EXISTS strategy_pkg.live_approval (
    approval_id TEXT PRIMARY KEY,
    package_id TEXT NOT NULL REFERENCES strategy_pkg.package(package_id),
    manifest_sha256 TEXT NOT NULL,
    alpha_core_sha256 TEXT NOT NULL,
    portfolio_id TEXT,
    runtime_release_id TEXT NOT NULL,
    runtime_release_sha256 TEXT NOT NULL,
    runtime_profile_id TEXT NOT NULL,
    runtime_profile_version_id TEXT NOT NULL,
    runtime_profile_sha256 TEXT NOT NULL,
    execution_policy_id TEXT NOT NULL,
    execution_policy_sha256 TEXT NOT NULL,
    tail_policy_id TEXT NOT NULL,
    tail_policy_sha256 TEXT NOT NULL,
    target_broker_backend TEXT NOT NULL,
    broker_account_id TEXT,
    approval_status TEXT NOT NULL CHECK (
        approval_status IN (
            'LIVE_CANDIDATE',
            'LIVE_APPROVAL_PENDING',
            'LIVE_APPROVED',
            'LIVE_REJECTED',
            'LIVE_RETIRED'
        )
    ),
    sim_validation_evidence JSONB NOT NULL DEFAULT '{}'::jsonb,
    broker_compatibility JSONB NOT NULL DEFAULT '{}'::jsonb,
    risk_note TEXT,
    rollback_plan TEXT,
    requested_by TEXT,
    requested_at TIMESTAMPTZ,
    approved_by TEXT,
    approved_at TIMESTAMPTZ,
    rejected_by TEXT,
    rejected_at TIMESTAMPTZ,
    rejection_reason TEXT,
    retired_by TEXT,
    retired_at TIMESTAMPTZ,
    retirement_reason TEXT,
    audit_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

COMMENT ON TABLE strategy_pkg.live_approval IS 'Auditable live-admission lifecycle for future MiniQMT live promotion; Paper status alone never grants live eligibility.';
COMMENT ON COLUMN strategy_pkg.live_approval.approval_id IS 'Stable live approval identifier generated by AIstock, prefixed liveappr_.';
COMMENT ON COLUMN strategy_pkg.live_approval.package_id IS 'StrategyPackage alpha-core package_id under review for live admission.';
COMMENT ON COLUMN strategy_pkg.live_approval.manifest_sha256 IS 'Immutable StrategyPackage frozen manifest hash that the approval is bound to.';
COMMENT ON COLUMN strategy_pkg.live_approval.alpha_core_sha256 IS 'Hash of the package factor/model alpha core; must match the immutable StrategyPackage core.';
COMMENT ON COLUMN strategy_pkg.live_approval.portfolio_id IS 'Optional Paper v2 portfolio or MiniQMT strategy binding that produced the simulation evidence.';
COMMENT ON COLUMN strategy_pkg.live_approval.runtime_release_id IS 'Platform runtime release or portfolio-binding version identifier for the approved live configuration.';
COMMENT ON COLUMN strategy_pkg.live_approval.runtime_release_sha256 IS 'Canonical hash of package, runtime profile, execution policy, tail policy, broker target, and trade-date release references.';
COMMENT ON COLUMN strategy_pkg.live_approval.runtime_profile_id IS 'Platform runtime profile id; HMM, stock pool, ST PIT, risk, and daily strategy settings stay outside StrategyPackage manifest.';
COMMENT ON COLUMN strategy_pkg.live_approval.runtime_profile_version_id IS 'Specific runtime profile version id approved for live admission.';
COMMENT ON COLUMN strategy_pkg.live_approval.runtime_profile_sha256 IS 'Canonical hash of the runtime profile version approved for live admission.';
COMMENT ON COLUMN strategy_pkg.live_approval.execution_policy_id IS 'Backtest/simulation validated execution policy id approved for live admission.';
COMMENT ON COLUMN strategy_pkg.live_approval.execution_policy_sha256 IS 'Canonical hash of the validated execution policy JSON approved for live admission.';
COMMENT ON COLUMN strategy_pkg.live_approval.tail_policy_id IS 'Tail/unfilled handling policy reference approved for live admission; explicit even when the policy is fail-fast/default.';
COMMENT ON COLUMN strategy_pkg.live_approval.tail_policy_sha256 IS 'Canonical hash of the tail/unfilled handling policy payload.';
COMMENT ON COLUMN strategy_pkg.live_approval.target_broker_backend IS 'Broker backend targeted by approval, for example minqmt_live; adapter compatibility must be verified.';
COMMENT ON COLUMN strategy_pkg.live_approval.broker_account_id IS 'Optional live broker account id or alias covered by the approval; NULL means account binding is recorded elsewhere.';
COMMENT ON COLUMN strategy_pkg.live_approval.approval_status IS 'Lifecycle status: LIVE_CANDIDATE, LIVE_APPROVAL_PENDING, LIVE_APPROVED, LIVE_REJECTED, or LIVE_RETIRED.';
COMMENT ON COLUMN strategy_pkg.live_approval.sim_validation_evidence IS 'JSON evidence requiring successful Paper v2 and MiniQMT SIM validation runs, run ids, periods, metrics, and quality status.';
COMMENT ON COLUMN strategy_pkg.live_approval.broker_compatibility IS 'JSON evidence proving target broker compatibility; must include target_broker_backend/broker_backend and verified status.';
COMMENT ON COLUMN strategy_pkg.live_approval.risk_note IS 'Human risk note required before approval pending/approved states; NULL for raw candidate rows.';
COMMENT ON COLUMN strategy_pkg.live_approval.rollback_plan IS 'Human rollback plan required before approval pending/approved states; NULL for raw candidate rows.';
COMMENT ON COLUMN strategy_pkg.live_approval.requested_by IS 'Actor that submitted the candidate for human live approval; NULL while only a candidate.';
COMMENT ON COLUMN strategy_pkg.live_approval.requested_at IS 'Timestamp when human live approval was requested; NULL while only a candidate.';
COMMENT ON COLUMN strategy_pkg.live_approval.approved_by IS 'Human approver identity; required only when approval_status is LIVE_APPROVED.';
COMMENT ON COLUMN strategy_pkg.live_approval.approved_at IS 'Timestamp when human approval was granted; required only when approval_status is LIVE_APPROVED.';
COMMENT ON COLUMN strategy_pkg.live_approval.rejected_by IS 'Human reviewer identity that rejected the approval; required only when LIVE_REJECTED.';
COMMENT ON COLUMN strategy_pkg.live_approval.rejected_at IS 'Timestamp when approval was rejected; required only when LIVE_REJECTED.';
COMMENT ON COLUMN strategy_pkg.live_approval.rejection_reason IS 'Human rejection reason; required only when LIVE_REJECTED.';
COMMENT ON COLUMN strategy_pkg.live_approval.retired_by IS 'Actor that retired or rolled back this approval record; required only when LIVE_RETIRED.';
COMMENT ON COLUMN strategy_pkg.live_approval.retired_at IS 'Timestamp when approval was retired or rolled back; required only when LIVE_RETIRED.';
COMMENT ON COLUMN strategy_pkg.live_approval.retirement_reason IS 'Reason this approval was retired, superseded, or rolled back; required only when LIVE_RETIRED.';
COMMENT ON COLUMN strategy_pkg.live_approval.audit_json IS 'Append-only JSON audit context containing lifecycle events, release payload, validation source, and operator notes.';
COMMENT ON COLUMN strategy_pkg.live_approval.created_at IS 'Timestamp when the live approval candidate was created.';
COMMENT ON COLUMN strategy_pkg.live_approval.updated_at IS 'Timestamp when the live approval record was last changed.';

CREATE TABLE IF NOT EXISTS strategy_pkg.model_state (
    package_id TEXT PRIMARY KEY REFERENCES strategy_pkg.package(package_id),
    active_model_version_id TEXT,
    train_start_date DATE,
    train_end_date DATE,
    trained_at TIMESTAMPTZ,
    last_retrain_job_id TEXT,
    last_retrained_at TIMESTAMPTZ,
    stale_after_days INTEGER NOT NULL DEFAULT 30,
    staleness_status TEXT NOT NULL,
    warning TEXT,
    last_checked_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS strategy_pkg.model_retrain_job (
    job_id TEXT PRIMARY KEY,
    package_id TEXT NOT NULL REFERENCES strategy_pkg.package(package_id),
    job_type TEXT NOT NULL,
    requested_train_start_date DATE,
    requested_train_end_date DATE NOT NULL,
    stale_after_days INTEGER NOT NULL,
    config JSONB NOT NULL DEFAULT '{}'::jsonb,
    status TEXT NOT NULL,
    requires_manual_confirmation BOOLEAN NOT NULL DEFAULT TRUE,
    confirmed BOOLEAN NOT NULL DEFAULT FALSE,
    status_reason TEXT,
    error_json JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS selection.run (
    run_id TEXT PRIMARY KEY,
    mode TEXT NOT NULL,
    trade_date DATE NOT NULL,
    data_source TEXT NOT NULL,
    package_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
    runtime_config JSONB NOT NULL DEFAULT '{}'::jsonb,
    status TEXT NOT NULL,
    valid_no_candidate BOOLEAN NOT NULL DEFAULT FALSE,
    no_candidate_reason TEXT,
    error_json JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS selection.package_result (
    result_id BIGSERIAL PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES selection.run(run_id),
    package_id TEXT NOT NULL,
    manifest_sha256 TEXT NOT NULL,
    symbol TEXT NOT NULL,
    score DOUBLE PRECISION NOT NULL,
    rank INTEGER NOT NULL,
    target_weight DOUBLE PRECISION,
    target_quantity INTEGER,
    reference_price DOUBLE PRECISION,
    component_scores JSONB NOT NULL DEFAULT '{}'::jsonb,
    reason TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(run_id, package_id, symbol)
);

CREATE TABLE IF NOT EXISTS selection.aggregate_result (
    aggregate_id BIGSERIAL PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES selection.run(run_id),
    symbol TEXT NOT NULL,
    score DOUBLE PRECISION NOT NULL,
    rank INTEGER NOT NULL,
    target_weight DOUBLE PRECISION,
    target_quantity INTEGER,
    reference_price DOUBLE PRECISION,
    source_package_ids JSONB NOT NULL,
    explanation JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(run_id, symbol)
);

CREATE TABLE IF NOT EXISTS selection.daily_selection_evidence (
    evidence_id TEXT PRIMARY KEY,
    target_trade_date DATE NOT NULL,
    cutoff_date DATE,
    package_id TEXT NOT NULL,
    manifest_sha256 TEXT NOT NULL,
    release_id TEXT REFERENCES strategy_pkg.strategy_runtime_release(release_id),
    release_hash TEXT,
    runtime_profile_version_id TEXT NOT NULL,
    runtime_profile_hash TEXT NOT NULL,
    source_type TEXT NOT NULL,
    data_source TEXT NOT NULL,
    candidate_count INTEGER NOT NULL CHECK (candidate_count >= 0),
    excluded_count INTEGER NOT NULL CHECK (excluded_count >= 0),
    artifact_hash TEXT NOT NULL UNIQUE,
    evidence_payload_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_by TEXT
);

COMMENT ON TABLE selection.daily_selection_evidence IS 'Immutable broker-neutral DailySelectionEvidence generated by the shared StrategyPackageSelectionService before target, rebalance, execution or broker logic. Legacy v1 remains readable; v2 carries prospective evidence lineage.';
COMMENT ON COLUMN selection.daily_selection_evidence.evidence_id IS 'Stable evidence id generated from artifact_hash with dse_ prefix.';
COMMENT ON COLUMN selection.daily_selection_evidence.target_trade_date IS 'Target trading date for the daily selection signal.';
COMMENT ON COLUMN selection.daily_selection_evidence.cutoff_date IS 'Optional point-in-time data cutoff date used by inference; NULL means same-day or non-PIT selection semantics.';
COMMENT ON COLUMN selection.daily_selection_evidence.package_id IS 'StrategyPackage package_id whose alpha core produced this selection evidence.';
COMMENT ON COLUMN selection.daily_selection_evidence.manifest_sha256 IS 'StrategyPackage manifest hash frozen for the selected alpha core.';
COMMENT ON COLUMN selection.daily_selection_evidence.release_id IS 'Optional StrategyRuntimeRelease id when the selection was generated through a formal runtime release.';
COMMENT ON COLUMN selection.daily_selection_evidence.release_hash IS 'Optional StrategyRuntimeRelease canonical hash denormalized for audit.';
COMMENT ON COLUMN selection.daily_selection_evidence.runtime_profile_version_id IS 'Runtime profile version id controlling platform selection features such as HMM, stock pool, ST PIT, tradability and risk policy.';
COMMENT ON COLUMN selection.daily_selection_evidence.runtime_profile_hash IS 'Canonical runtime profile hash used by the evidence.';
COMMENT ON COLUMN selection.daily_selection_evidence.source_type IS 'Authoritative selection source type; current production value is live/latest-data QE model inference.';
COMMENT ON COLUMN selection.daily_selection_evidence.data_source IS 'Market data source label used for the selection artifact, for example DB_HISTORICAL.';
COMMENT ON COLUMN selection.daily_selection_evidence.candidate_count IS 'Number of selected candidates retained after selection-only filters.';
COMMENT ON COLUMN selection.daily_selection_evidence.excluded_count IS 'Number of candidates excluded by selection-only filters with traceable reasons.';
COMMENT ON COLUMN selection.daily_selection_evidence.artifact_hash IS 'Canonical SHA-256 hash of evidence_payload_json; shared consumers use it to compare Selection Center, LocalSim and MiniQMT signals.';
COMMENT ON COLUMN selection.daily_selection_evidence.evidence_payload_json IS 'Canonical JSON payload. v1 remains readable; daily_selection_evidence_v2 carries typed prospective decision clock, config, source, asset and stage lineage; must not contain self evidence id/hash or broker/account/capital/order fields.';
COMMENT ON COLUMN selection.daily_selection_evidence.created_at IS 'Timestamp when the evidence row was created.';
COMMENT ON COLUMN selection.daily_selection_evidence.created_by IS 'Actor or service that generated the evidence.';

ALTER TABLE selection.run
    ADD COLUMN IF NOT EXISTS package_ids JSONB NOT NULL DEFAULT '[]'::jsonb;

CREATE TABLE IF NOT EXISTS selection.excluded_result (
    exclusion_id BIGSERIAL PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES selection.run(run_id),
    package_id TEXT NOT NULL,
    manifest_sha256 TEXT NOT NULL,
    symbol TEXT NOT NULL,
    score DOUBLE PRECISION NOT NULL,
    raw_rank INTEGER NOT NULL,
    reason TEXT NOT NULL,
    source TEXT NOT NULL,
    context JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(run_id, package_id, symbol, reason)
);

CREATE TABLE IF NOT EXISTS selection.paper_portfolio_link (
    link_id BIGSERIAL PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES selection.run(run_id),
    portfolio_id TEXT NOT NULL,
    package_id TEXT NOT NULL,
    manifest_sha256 TEXT NOT NULL,
    trade_date DATE NOT NULL,
    data_source TEXT NOT NULL,
    start_date DATE NOT NULL,
    initial_cash NUMERIC(20, 6) NOT NULL CHECK (initial_cash > 0),
    runtime_config JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(run_id, portfolio_id)
);

CREATE TABLE IF NOT EXISTS paper_v2.portfolio (
    portfolio_id TEXT PRIMARY KEY,
    portfolio_name TEXT NOT NULL,
    package_id TEXT NOT NULL,
    manifest_sha256 TEXT NOT NULL,
    frozen_manifest_json JSONB NOT NULL,
    initial_cash NUMERIC(20, 6) NOT NULL CHECK (initial_cash > 0),
    start_date DATE NOT NULL,
    data_source TEXT NOT NULL CHECK (data_source IN ('TDX_REALTIME', 'DB_HISTORICAL')),
    fee_policy JSONB NOT NULL DEFAULT '{}'::jsonb,
    risk_policy JSONB NOT NULL DEFAULT '{}'::jsonb,
    execution_policy JSONB NOT NULL DEFAULT '{}'::jsonb,
    status TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS paper_v2.execution_policy_activation (
    activation_id TEXT PRIMARY KEY,
    portfolio_id TEXT NOT NULL REFERENCES paper_v2.portfolio(portfolio_id),
    trade_date DATE NOT NULL,
    policy_id TEXT NOT NULL,
    policy_sha256 TEXT NOT NULL,
    policy_name TEXT,
    policy_json JSONB NOT NULL,
    status TEXT NOT NULL,
    activated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    activated_by TEXT,
    reason TEXT,
    context JSONB NOT NULL DEFAULT '{}'::jsonb,
    superseded_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS paper_v2.runtime_profile (
    profile_id TEXT PRIMARY KEY,
    portfolio_id TEXT NOT NULL REFERENCES paper_v2.portfolio(portfolio_id),
    package_id TEXT NOT NULL,
    profile_name TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('DRAFT', 'ACTIVE', 'RETIRED')),
    current_version_id TEXT,
    created_by TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS paper_v2.runtime_profile_version (
    profile_version_id TEXT PRIMARY KEY,
    profile_id TEXT NOT NULL REFERENCES paper_v2.runtime_profile(profile_id),
    version_no INTEGER NOT NULL CHECK (version_no >= 1),
    config_json JSONB NOT NULL,
    config_sha256 TEXT NOT NULL,
    validation_status TEXT NOT NULL CHECK (validation_status IN ('VALIDATED', 'INVALID')),
    validation_errors JSONB NOT NULL DEFAULT '[]'::jsonb,
    created_by TEXT,
    reason TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    supersedes_version_id TEXT,
    UNIQUE(profile_id, version_no),
    UNIQUE(profile_id, config_sha256)
);

CREATE TABLE IF NOT EXISTS paper_v2.runtime_config_activation (
    activation_id TEXT PRIMARY KEY,
    portfolio_id TEXT NOT NULL REFERENCES paper_v2.portfolio(portfolio_id),
    trade_date DATE NOT NULL,
    profile_version_id TEXT NOT NULL REFERENCES paper_v2.runtime_profile_version(profile_version_id),
    status TEXT NOT NULL CHECK (status IN ('ACTIVE', 'SUPERSEDED', 'CANCELLED')),
    activated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    activated_by TEXT,
    reason TEXT,
    context JSONB NOT NULL DEFAULT '{}'::jsonb,
    superseded_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS paper_v2.simulation_release_binding (
    binding_id TEXT PRIMARY KEY,
    strategy_id TEXT NOT NULL,
    release_id TEXT NOT NULL REFERENCES strategy_pkg.strategy_runtime_release(release_id),
    release_hash TEXT NOT NULL,
    package_id TEXT NOT NULL,
    manifest_sha256 TEXT NOT NULL,
    broker_backend TEXT NOT NULL CHECK (broker_backend IN ('local_sim', 'minqmt_sim')),
    broker_account_id TEXT,
    capital_allocation NUMERIC(20, 6) NOT NULL CHECK (capital_allocation > 0),
    strategy_name TEXT,
    order_remark_prefix TEXT,
    effective_from DATE,
    effective_to DATE,
    approval_state TEXT NOT NULL CHECK (
        approval_state IN (
            'DRAFT',
            'SIM_VALIDATING',
            'SIM_PASSED',
            'LIVE_APPROVAL_PENDING',
            'LIVE_APPROVED',
            'RETIRED'
        )
    ),
    binding_config_json JSONB NOT NULL,
    binding_hash TEXT NOT NULL UNIQUE,
    created_by TEXT,
    created_reason TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT ck_simulation_release_binding_window CHECK (effective_to IS NULL OR effective_from IS NULL OR effective_to >= effective_from)
);

COMMENT ON TABLE paper_v2.simulation_release_binding IS 'Immutable SimulationReleaseBinding or PortfolioBindingVersion mapping a broker-neutral runtime release to a concrete simulation backend, account, capital allocation, and order attribution.';
COMMENT ON COLUMN paper_v2.simulation_release_binding.binding_id IS 'Stable immutable binding identifier generated from the canonical binding hash.';
COMMENT ON COLUMN paper_v2.simulation_release_binding.strategy_id IS 'Simulation strategy instance id used for multi-strategy capital, lot, and PnL attribution.';
COMMENT ON COLUMN paper_v2.simulation_release_binding.release_id IS 'StrategyRuntimeRelease id deployed by this binding.';
COMMENT ON COLUMN paper_v2.simulation_release_binding.release_hash IS 'Canonical hash of the referenced StrategyRuntimeRelease; denormalized for audit and run evidence.';
COMMENT ON COLUMN paper_v2.simulation_release_binding.package_id IS 'StrategyPackage id inherited from the referenced release.';
COMMENT ON COLUMN paper_v2.simulation_release_binding.manifest_sha256 IS 'StrategyPackage manifest hash inherited from the referenced release.';
COMMENT ON COLUMN paper_v2.simulation_release_binding.broker_backend IS 'Simulation broker backend, local_sim or minqmt_sim; broker choice belongs to binding rather than StrategyRuntimeRelease.';
COMMENT ON COLUMN paper_v2.simulation_release_binding.broker_account_id IS 'Concrete LocalSim virtual account or MiniQMT broker account alias used by this binding.';
COMMENT ON COLUMN paper_v2.simulation_release_binding.capital_allocation IS 'Initial or target strategy-level capital allocation in account currency.';
COMMENT ON COLUMN paper_v2.simulation_release_binding.strategy_name IS 'MiniQMT strategy_name or LocalSim strategy display identifier for broker/order attribution.';
COMMENT ON COLUMN paper_v2.simulation_release_binding.order_remark_prefix IS 'Order remark prefix used to attribute MiniQMT orders and trades to this binding.';
COMMENT ON COLUMN paper_v2.simulation_release_binding.effective_from IS 'First trade date where this binding may be used for future runs; NULL means no lower bound.';
COMMENT ON COLUMN paper_v2.simulation_release_binding.effective_to IS 'Last trade date where this binding may be used for future runs; NULL means open ended.';
COMMENT ON COLUMN paper_v2.simulation_release_binding.approval_state IS 'Binding lifecycle state for simulation validation and future live admission.';
COMMENT ON COLUMN paper_v2.simulation_release_binding.binding_config_json IS 'Canonical binding payload; may contain broker/account/capital/order remark fields but must not contain alpha-core or runtime-policy fields.';
COMMENT ON COLUMN paper_v2.simulation_release_binding.binding_hash IS 'Canonical hash of binding_config_json; simulation runs and approvals reference this hash.';
COMMENT ON COLUMN paper_v2.simulation_release_binding.created_by IS 'Actor that created this immutable binding.';
COMMENT ON COLUMN paper_v2.simulation_release_binding.created_reason IS 'Human-readable reason for creating this binding.';
COMMENT ON COLUMN paper_v2.simulation_release_binding.created_at IS 'Timestamp when the binding row was created.';
COMMENT ON COLUMN paper_v2.simulation_release_binding.updated_at IS 'Timestamp when binding metadata was last updated; immutable identity fields must not change.';

CREATE TABLE IF NOT EXISTS paper_v2.execution_plan (
    plan_id TEXT PRIMARY KEY,
    strategy_id TEXT NOT NULL,
    portfolio_id TEXT NOT NULL,
    package_id TEXT NOT NULL,
    release_id TEXT NOT NULL REFERENCES strategy_pkg.strategy_runtime_release(release_id),
    release_hash TEXT NOT NULL,
    binding_id TEXT NOT NULL REFERENCES paper_v2.simulation_release_binding(binding_id),
    binding_hash TEXT NOT NULL,
    selection_evidence_id TEXT NOT NULL REFERENCES selection.daily_selection_evidence(evidence_id),
    selection_evidence_hash TEXT NOT NULL,
    target_trade_date DATE NOT NULL,
    execution_policy_version_id TEXT NOT NULL,
    execution_policy_sha256 TEXT NOT NULL,
    tail_policy_version_id TEXT NOT NULL,
    tail_policy_sha256 TEXT NOT NULL,
    intent_count INTEGER NOT NULL CHECK (intent_count >= 0),
    trading_rule_decision_count INTEGER NOT NULL CHECK (trading_rule_decision_count >= 0),
    plan_payload_json JSONB NOT NULL,
    plan_hash TEXT NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

COMMENT ON TABLE paper_v2.execution_plan IS 'Immutable shared ExecutionPlan compiled from DailySelectionEvidence, StrategyRuntimeRelease, SimulationReleaseBinding, target positions, rebalance intents, and TradingRuleDecision rows before LocalSim or MiniQMT execution.';
COMMENT ON COLUMN paper_v2.execution_plan.plan_id IS 'Stable execution plan id generated from plan_hash with plan_ prefix.';
COMMENT ON COLUMN paper_v2.execution_plan.strategy_id IS 'Simulation strategy instance id owning this plan.';
COMMENT ON COLUMN paper_v2.execution_plan.portfolio_id IS 'Paper v2 portfolio or strategy portfolio id consuming this plan.';
COMMENT ON COLUMN paper_v2.execution_plan.package_id IS 'StrategyPackage package_id inherited from the runtime release.';
COMMENT ON COLUMN paper_v2.execution_plan.release_id IS 'StrategyRuntimeRelease id used to compile this plan.';
COMMENT ON COLUMN paper_v2.execution_plan.release_hash IS 'Canonical StrategyRuntimeRelease hash denormalized for audit.';
COMMENT ON COLUMN paper_v2.execution_plan.binding_id IS 'SimulationReleaseBinding id supplying backend, account, capital and order attribution.';
COMMENT ON COLUMN paper_v2.execution_plan.binding_hash IS 'Canonical binding hash denormalized for audit.';
COMMENT ON COLUMN paper_v2.execution_plan.selection_evidence_id IS 'DailySelectionEvidence id used as the authoritative daily signal source.';
COMMENT ON COLUMN paper_v2.execution_plan.selection_evidence_hash IS 'DailySelectionEvidence artifact hash denormalized for dual-backend comparison.';
COMMENT ON COLUMN paper_v2.execution_plan.target_trade_date IS 'Trading date targeted by this execution plan.';
COMMENT ON COLUMN paper_v2.execution_plan.execution_policy_version_id IS 'Validated minute execution policy version used by the compiler.';
COMMENT ON COLUMN paper_v2.execution_plan.execution_policy_sha256 IS 'Canonical hash of the validated execution policy payload.';
COMMENT ON COLUMN paper_v2.execution_plan.tail_policy_version_id IS 'Tail or unfilled-order policy version used by the compiler.';
COMMENT ON COLUMN paper_v2.execution_plan.tail_policy_sha256 IS 'Canonical hash of the tail policy payload.';
COMMENT ON COLUMN paper_v2.execution_plan.intent_count IS 'Number of executable plan intents after trading-rule decisions.';
COMMENT ON COLUMN paper_v2.execution_plan.trading_rule_decision_count IS 'Number of TradingRuleDecision records embedded in plan_payload_json.';
COMMENT ON COLUMN paper_v2.execution_plan.plan_payload_json IS 'Canonical JSON payload with intents, trading-rule decisions, schedule window, price policy and policy references.';
COMMENT ON COLUMN paper_v2.execution_plan.plan_hash IS 'Canonical SHA-256 hash of plan_payload_json.';
COMMENT ON COLUMN paper_v2.execution_plan.created_at IS 'Timestamp when the immutable execution plan row was created.';

CREATE TABLE IF NOT EXISTS paper_v2.simulation_daily_run (
    run_id TEXT PRIMARY KEY,
    trade_date DATE NOT NULL,
    strategy_id TEXT NOT NULL,
    broker_backend TEXT NOT NULL CHECK (broker_backend IN ('local_sim', 'minqmt_sim')),
    package_id TEXT NOT NULL,
    manifest_sha256 TEXT NOT NULL,
    release_id TEXT NOT NULL REFERENCES strategy_pkg.strategy_runtime_release(release_id),
    release_hash TEXT NOT NULL,
    binding_id TEXT NOT NULL REFERENCES paper_v2.simulation_release_binding(binding_id),
    binding_hash TEXT NOT NULL,
    selection_evidence_id TEXT REFERENCES selection.daily_selection_evidence(evidence_id),
    selection_artifact_hash TEXT,
    execution_plan_id TEXT REFERENCES paper_v2.execution_plan(plan_id),
    execution_plan_hash TEXT,
    status TEXT NOT NULL CHECK (status IN (
        'CREATED', 'PRECHECKING', 'SIGNAL_GENERATING', 'TARGET_GENERATING', 'PLANNING_EXECUTION',
        'SUBMITTING', 'INTRADAY_RUNNING', 'TAIL_HANDLING', 'RECONCILING', 'SUCCEEDED',
        'FAILED_RETRYABLE', 'FAILED_TERMINAL', 'CANCELLED'
    )),
    run_payload_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(strategy_id, binding_id, trade_date)
);

COMMENT ON TABLE paper_v2.simulation_daily_run IS 'Unified SimulationDailyRun lifecycle row for one strategy, broker backend, binding and trade date; links daily selection evidence and shared execution plan before broker-specific execution.';
COMMENT ON COLUMN paper_v2.simulation_daily_run.run_id IS 'Stable daily run id generated from strategy_id, binding_id, release hash, broker backend and trade_date.';
COMMENT ON COLUMN paper_v2.simulation_daily_run.trade_date IS 'Trading date controlled by this lifecycle run.';
COMMENT ON COLUMN paper_v2.simulation_daily_run.strategy_id IS 'Simulation strategy instance id used for multi-strategy attribution.';
COMMENT ON COLUMN paper_v2.simulation_daily_run.broker_backend IS 'Execution backend selected by SimulationReleaseBinding; valid values are local_sim and minqmt_sim.';
COMMENT ON COLUMN paper_v2.simulation_daily_run.package_id IS 'StrategyPackage package_id inherited from the runtime release.';
COMMENT ON COLUMN paper_v2.simulation_daily_run.manifest_sha256 IS 'StrategyPackage manifest hash inherited from the runtime release.';
COMMENT ON COLUMN paper_v2.simulation_daily_run.release_id IS 'StrategyRuntimeRelease id used for this daily run.';
COMMENT ON COLUMN paper_v2.simulation_daily_run.release_hash IS 'Canonical StrategyRuntimeRelease hash denormalized for restart recovery and audit.';
COMMENT ON COLUMN paper_v2.simulation_daily_run.binding_id IS 'SimulationReleaseBinding id supplying broker, account, capital and order attribution.';
COMMENT ON COLUMN paper_v2.simulation_daily_run.binding_hash IS 'Canonical SimulationReleaseBinding hash denormalized for restart recovery and audit.';
COMMENT ON COLUMN paper_v2.simulation_daily_run.selection_evidence_id IS 'DailySelectionEvidence id generated or loaded for this trade_date; NULL before signal generation.';
COMMENT ON COLUMN paper_v2.simulation_daily_run.selection_artifact_hash IS 'DailySelectionEvidence artifact hash denormalized for dual-backend signal comparison.';
COMMENT ON COLUMN paper_v2.simulation_daily_run.execution_plan_id IS 'Shared ExecutionPlan id compiled from selection evidence, target positions and rebalance intents; NULL before planning.';
COMMENT ON COLUMN paper_v2.simulation_daily_run.execution_plan_hash IS 'Canonical ExecutionPlan hash denormalized for idempotency and restart recovery.';
COMMENT ON COLUMN paper_v2.simulation_daily_run.status IS 'Lifecycle status from CREATED through SUCCEEDED/FAILED/CANCELLED, including no-trade/no-rebalance success states.';
COMMENT ON COLUMN paper_v2.simulation_daily_run.run_payload_json IS 'Structured lifecycle metadata with schema_version, stage counts, operator/source and broker bridge context; must not override strategy alpha core.';
COMMENT ON COLUMN paper_v2.simulation_daily_run.created_at IS 'Timestamp when the lifecycle row was created.';
COMMENT ON COLUMN paper_v2.simulation_daily_run.updated_at IS 'Timestamp when lifecycle status or linked evidence/plan changed.';
CREATE TABLE IF NOT EXISTS paper_v2.config_change_audit (
    audit_id BIGSERIAL PRIMARY KEY,
    portfolio_id TEXT,
    package_id TEXT,
    object_type TEXT NOT NULL,
    object_id TEXT NOT NULL,
    change_type TEXT NOT NULL,
    before_json JSONB,
    after_json JSONB,
    before_sha256 TEXT,
    after_sha256 TEXT,
    reason TEXT,
    created_by TEXT,
    request_id TEXT,
    code_version TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS paper_v2.run (
    run_id TEXT PRIMARY KEY,
    portfolio_id TEXT NOT NULL REFERENCES paper_v2.portfolio(portfolio_id),
    trade_date DATE NOT NULL,
    status TEXT NOT NULL,
    data_source TEXT NOT NULL,
    runtime_config JSONB NOT NULL DEFAULT '{}'::jsonb,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ,
    error_json JSONB,
    UNIQUE(portfolio_id, trade_date)
);

CREATE TABLE IF NOT EXISTS paper_v2.trade_session (
    session_id TEXT PRIMARY KEY,
    portfolio_id TEXT NOT NULL REFERENCES paper_v2.portfolio(portfolio_id),
    mode TEXT NOT NULL CHECK (mode IN ('REPLAY_ONLY', 'LIVE_ONLY', 'CATCHUP_THEN_LIVE')),
    status TEXT NOT NULL,
    phase TEXT NOT NULL,
    start_date DATE NOT NULL,
    end_date DATE,
    historical_data_source TEXT CHECK (historical_data_source IN ('TDX_REALTIME', 'DB_HISTORICAL')),
    live_data_source TEXT CHECK (live_data_source IN ('TDX_REALTIME', 'DB_HISTORICAL', 'MINIQMT_REALTIME')),
    runtime_config_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    validated_execution_policy_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_by TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    last_error_json JSONB
);

CREATE TABLE IF NOT EXISTS paper_v2.session_day (
    session_day_id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL REFERENCES paper_v2.trade_session(session_id),
    portfolio_id TEXT NOT NULL REFERENCES paper_v2.portfolio(portfolio_id),
    trade_date DATE NOT NULL,
    run_id TEXT REFERENCES paper_v2.run(run_id),
    status TEXT NOT NULL,
    phase TEXT NOT NULL,
    data_source TEXT NOT NULL CHECK (data_source IN ('TDX_REALTIME', 'DB_HISTORICAL', 'MINIQMT_REALTIME')),
    expected_bar_count INTEGER,
    actual_bar_count INTEGER,
    latest_available_bar_time TIMESTAMPTZ,
    last_processed_bar_time TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT session_day_actual_bar_count_non_negative CHECK (actual_bar_count IS NULL OR actual_bar_count >= 0),
    UNIQUE(session_id, trade_date)
);

CREATE TABLE IF NOT EXISTS paper_v2.order_execution_state (
    execution_state_id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL REFERENCES paper_v2.trade_session(session_id),
    run_id TEXT NOT NULL REFERENCES paper_v2.run(run_id),
    order_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    trade_date DATE NOT NULL,
    algo_code TEXT NOT NULL,
    algo_state_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    plan_json JSONB,
    plan_sha256 TEXT,
    last_processed_bar_time TIMESTAMPTZ,
    filled_quantity INTEGER NOT NULL CHECK (filled_quantity >= 0),
    remaining_quantity INTEGER NOT NULL CHECK (remaining_quantity >= 0),
    status TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(order_id)
);

CREATE TABLE IF NOT EXISTS paper_v2.intraday_snapshots (
    snapshot_id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL REFERENCES paper_v2.trade_session(session_id),
    run_id TEXT NOT NULL REFERENCES paper_v2.run(run_id),
    portfolio_id TEXT NOT NULL REFERENCES paper_v2.portfolio(portfolio_id),
    trade_date DATE NOT NULL,
    snapshot_time TIMESTAMPTZ NOT NULL,
    cash DOUBLE PRECISION NOT NULL,
    market_value DOUBLE PRECISION NOT NULL,
    nav DOUBLE PRECISION NOT NULL,
    positions_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    source TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(run_id, snapshot_time)
);

CREATE TABLE IF NOT EXISTS paper_v2.session_events (
    event_id BIGSERIAL PRIMARY KEY,
    session_id TEXT NOT NULL REFERENCES paper_v2.trade_session(session_id),
    run_id TEXT,
    event_type TEXT NOT NULL,
    message TEXT NOT NULL,
    context JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS paper_v2.orders (
    order_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES paper_v2.run(run_id),
    portfolio_id TEXT NOT NULL,
    package_id TEXT NOT NULL,
    intent_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    stock_name TEXT,
    side TEXT NOT NULL,
    quantity INTEGER NOT NULL,
    order_type TEXT NOT NULL,
    limit_price DOUBLE PRECISION,
    status TEXT NOT NULL,
    filled_quantity INTEGER NOT NULL,
    avg_fill_price DOUBLE PRECISION,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS paper_v2.order_events (
    event_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES paper_v2.run(run_id),
    order_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    reason TEXT,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    fill_json JSONB
);

CREATE TABLE IF NOT EXISTS paper_v2.fills (
    fill_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES paper_v2.run(run_id),
    order_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    stock_name TEXT,
    side TEXT NOT NULL,
    quantity INTEGER NOT NULL,
    price DOUBLE PRECISION NOT NULL,
    trade_time TIMESTAMPTZ NOT NULL,
    bar_time TIMESTAMPTZ,
    reason TEXT NOT NULL,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE TABLE IF NOT EXISTS paper_v2.cash_ledger (
    cash_id BIGSERIAL PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES paper_v2.run(run_id),
    portfolio_id TEXT NOT NULL,
    fill_id TEXT,
    trade_date DATE NOT NULL,
    symbol TEXT,
    stock_name TEXT,
    side TEXT,
    notional NUMERIC(20, 6) NOT NULL,
    fee NUMERIC(20, 6) NOT NULL,
    cash_delta NUMERIC(20, 6) NOT NULL,
    cash_after NUMERIC(20, 6) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- BUG-462 forward migration: LocalSim fill replay must be idempotent.
-- Rollback migration (manual, post-review only):
--   ALTER TABLE paper_v2.cash_ledger DROP CONSTRAINT IF EXISTS cash_ledger_run_fill_unique;
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'cash_ledger_run_fill_unique'
          AND conrelid = 'paper_v2.cash_ledger'::regclass
    ) THEN
        IF EXISTS (
            SELECT 1
            FROM paper_v2.cash_ledger
            WHERE fill_id IS NOT NULL
            GROUP BY run_id, fill_id
            HAVING COUNT(*) > 1
        ) THEN
            RAISE EXCEPTION 'BUG-462 forward migration blocked: duplicate paper_v2.cash_ledger(run_id, fill_id) rows exist; reason_code=PAPER_V2_CASH_LEDGER_DUPLICATE_FILL_ID';
        END IF;
        ALTER TABLE paper_v2.cash_ledger
            ADD CONSTRAINT cash_ledger_run_fill_unique UNIQUE (run_id, fill_id);
    END IF;
END $$;

COMMENT ON CONSTRAINT cash_ledger_run_fill_unique ON paper_v2.cash_ledger IS
    'BUG-462 LocalSim idempotency guard: one cash ledger row per run_id/fill_id so fill replay cannot double-count cash.';

CREATE TABLE IF NOT EXISTS paper_v2.positions (
    position_id BIGSERIAL PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES paper_v2.run(run_id),
    portfolio_id TEXT NOT NULL,
    trade_date DATE NOT NULL,
    symbol TEXT NOT NULL,
    stock_name TEXT,
    quantity INTEGER NOT NULL,
    available_quantity INTEGER NOT NULL,
    avg_cost DOUBLE PRECISION NOT NULL,
    market_price DOUBLE PRECISION NOT NULL,
    market_value DOUBLE PRECISION NOT NULL,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    UNIQUE(run_id, symbol)
);

CREATE TABLE IF NOT EXISTS paper_v2.daily_snapshots (
    snapshot_id BIGSERIAL PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES paper_v2.run(run_id),
    portfolio_id TEXT NOT NULL,
    trade_date DATE NOT NULL,
    cash DOUBLE PRECISION NOT NULL,
    market_value DOUBLE PRECISION NOT NULL,
    nav DOUBLE PRECISION NOT NULL,
    position_count INTEGER NOT NULL,
    snapshot_time TIMESTAMPTZ NOT NULL,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    UNIQUE(portfolio_id, trade_date)
);

CREATE TABLE IF NOT EXISTS paper_v2.run_events (
    event_seq BIGSERIAL PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES paper_v2.run(run_id),
    event_type TEXT NOT NULL,
    message TEXT NOT NULL,
    context JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS paper_v2.errors (
    error_id BIGSERIAL PRIMARY KEY,
    run_id TEXT,
    portfolio_id TEXT,
    error_code TEXT NOT NULL,
    message TEXT NOT NULL,
    context JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS paper_v2.reset_audit (
    audit_id BIGSERIAL PRIMARY KEY,
    portfolio_id TEXT NOT NULL REFERENCES paper_v2.portfolio(portfolio_id),
    rerun_policy TEXT NOT NULL,
    start_date DATE NOT NULL,
    end_date DATE NOT NULL,
    confirm_text TEXT NOT NULL,
    deleted_counts JSONB NOT NULL DEFAULT '{}'::jsonb,
    status TEXT NOT NULL,
    context JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_strategy_pkg_source ON strategy_pkg.package(source_type, source_id);
CREATE INDEX IF NOT EXISTS idx_strategy_pkg_promotion_review_status ON strategy_pkg.promotion_review(status, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_strategy_pkg_selection_artifact_package ON strategy_pkg.selection_score_artifact(package_id, manifest_sha256, trade_date DESC);
CREATE UNIQUE INDEX IF NOT EXISTS ux_strategy_pkg_selection_artifact_v2_payload
    ON strategy_pkg.selection_score_artifact(artifact_payload_sha256)
    WHERE artifact_payload_sha256 IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_strategy_pkg_exec_policy_package ON strategy_pkg.validated_execution_policy(package_id, paper_enabled);
CREATE INDEX IF NOT EXISTS idx_strategy_pkg_live_approval_package_status ON strategy_pkg.live_approval(package_id, approval_status, updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_strategy_pkg_live_approval_portfolio_status ON strategy_pkg.live_approval(portfolio_id, approval_status, updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_strategy_pkg_strategy_runtime_release_package ON strategy_pkg.strategy_runtime_release(package_id, manifest_sha256, validation_state, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_strategy_pkg_strategy_runtime_release_runtime_profile ON strategy_pkg.strategy_runtime_release(runtime_profile_version_id, release_hash);
CREATE INDEX IF NOT EXISTS idx_strategy_pkg_model_state_status ON strategy_pkg.model_state(staleness_status, train_end_date);
CREATE INDEX IF NOT EXISTS idx_strategy_pkg_model_retrain_job_package ON strategy_pkg.model_retrain_job(package_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_selection_run_date ON selection.run(trade_date, status);
CREATE INDEX IF NOT EXISTS idx_selection_pkg_result ON selection.package_result(package_id, manifest_sha256, symbol);
CREATE INDEX IF NOT EXISTS idx_selection_daily_evidence_package ON selection.daily_selection_evidence(package_id, manifest_sha256, target_trade_date DESC);
CREATE INDEX IF NOT EXISTS idx_selection_daily_evidence_release ON selection.daily_selection_evidence(release_id, release_hash, target_trade_date DESC);
CREATE INDEX IF NOT EXISTS idx_selection_excluded_run ON selection.excluded_result(run_id, package_id, raw_rank);
CREATE INDEX IF NOT EXISTS idx_selection_paper_link_run ON selection.paper_portfolio_link(run_id, portfolio_id);
CREATE INDEX IF NOT EXISTS idx_paper_v2_portfolio_package ON paper_v2.portfolio(package_id, manifest_sha256);
CREATE UNIQUE INDEX IF NOT EXISTS idx_paper_v2_exec_policy_activation_active ON paper_v2.execution_policy_activation(portfolio_id, trade_date) WHERE status = 'ACTIVE';
CREATE INDEX IF NOT EXISTS idx_paper_v2_exec_policy_activation_portfolio ON paper_v2.execution_policy_activation(portfolio_id, trade_date DESC, activated_at DESC);
CREATE INDEX IF NOT EXISTS idx_paper_v2_runtime_profile_portfolio ON paper_v2.runtime_profile(portfolio_id, status, updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_paper_v2_runtime_profile_version_profile ON paper_v2.runtime_profile_version(profile_id, version_no DESC);
CREATE UNIQUE INDEX IF NOT EXISTS idx_paper_v2_runtime_config_activation_active ON paper_v2.runtime_config_activation(portfolio_id, trade_date) WHERE status = 'ACTIVE';
CREATE INDEX IF NOT EXISTS idx_paper_v2_runtime_config_activation_portfolio ON paper_v2.runtime_config_activation(portfolio_id, trade_date DESC, activated_at DESC);
CREATE INDEX IF NOT EXISTS idx_paper_v2_simulation_release_binding_strategy ON paper_v2.simulation_release_binding(strategy_id, approval_state, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_paper_v2_simulation_release_binding_release ON paper_v2.simulation_release_binding(release_id, broker_backend, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_paper_v2_execution_plan_binding_date ON paper_v2.execution_plan(binding_id, target_trade_date DESC, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_paper_v2_execution_plan_release_date ON paper_v2.execution_plan(release_id, selection_evidence_id, target_trade_date DESC);
CREATE INDEX IF NOT EXISTS idx_paper_v2_simulation_daily_run_binding_date ON paper_v2.simulation_daily_run(binding_id, trade_date DESC, status);
CREATE INDEX IF NOT EXISTS idx_paper_v2_simulation_daily_run_trade_date_status ON paper_v2.simulation_daily_run(trade_date DESC, broker_backend, status);
CREATE INDEX IF NOT EXISTS idx_paper_v2_config_change_audit_portfolio ON paper_v2.config_change_audit(portfolio_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_paper_v2_run_portfolio_date ON paper_v2.run(portfolio_id, trade_date);
CREATE INDEX IF NOT EXISTS idx_paper_v2_trade_session_portfolio ON paper_v2.trade_session(portfolio_id, status, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_paper_v2_session_day_session ON paper_v2.session_day(session_id, trade_date);
CREATE INDEX IF NOT EXISTS idx_paper_v2_order_execution_state_session ON paper_v2.order_execution_state(session_id, run_id);
CREATE INDEX IF NOT EXISTS idx_paper_v2_intraday_snapshots_session ON paper_v2.intraday_snapshots(session_id, trade_date, snapshot_time);
CREATE INDEX IF NOT EXISTS idx_paper_v2_session_events_session ON paper_v2.session_events(session_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_paper_v2_fills_run ON paper_v2.fills(run_id);
CREATE INDEX IF NOT EXISTS idx_paper_v2_positions_portfolio_date ON paper_v2.positions(portfolio_id, trade_date);
CREATE INDEX IF NOT EXISTS idx_paper_v2_reset_audit_portfolio ON paper_v2.reset_audit(portfolio_id, created_at DESC);
CREATE UNIQUE INDEX IF NOT EXISTS ux_strategy_pkg_source_version ON strategy_pkg.package(source_type, source_id, COALESCE(loop_id, ''), package_version);
CREATE INDEX IF NOT EXISTS idx_dataset_refresh_audit_date ON market.dataset_date_refresh_audit(dataset, trade_date, status);
CREATE INDEX IF NOT EXISTS idx_dataset_refresh_audit_latest_success ON market.dataset_date_refresh_audit(dataset, status, trade_date DESC);
