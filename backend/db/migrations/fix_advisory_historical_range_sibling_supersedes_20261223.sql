-- Scope the historical-range successor invariant to each frozen research Program.
-- Apply after the Phase 1R foundation in the existing DEV/release workflow.
BEGIN;

LOCK TABLE app.advisory_historical_range_batch, app.advisory_historical_range_run
    IN SHARE ROW EXCLUSIVE MODE;

CREATE TABLE IF NOT EXISTS app.advisory_historical_range_successor (
    predecessor_batch_id TEXT NOT NULL,
    successor_batch_id TEXT NOT NULL,
    research_program_id TEXT NOT NULL,
    active BOOLEAN NOT NULL,
    PRIMARY KEY (successor_batch_id, research_program_id),
    FOREIGN KEY (predecessor_batch_id, research_program_id)
        REFERENCES app.advisory_historical_range_run(batch_id, research_program_id) ON DELETE RESTRICT,
    FOREIGN KEY (successor_batch_id, research_program_id)
        REFERENCES app.advisory_historical_range_run(batch_id, research_program_id) ON DELETE RESTRICT
        DEFERRABLE INITIALLY DEFERRED,
    CHECK (predecessor_batch_id <> successor_batch_id)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_ahr_successor_active_program
    ON app.advisory_historical_range_successor(predecessor_batch_id, research_program_id)
    WHERE active;

-- Existing sealed edges were restricted to one successor per parent. Preserve
-- every edge, including cancelled successors, and fail on invalid membership.
INSERT INTO app.advisory_historical_range_successor
    (predecessor_batch_id, successor_batch_id, research_program_id, active)
SELECT child.supersedes_batch_id, child.batch_id, run.research_program_id, child.status <> 'CANCELLED'
FROM app.advisory_historical_range_batch child
JOIN app.advisory_historical_range_run run ON run.batch_id = child.batch_id
WHERE child.supersedes_batch_id IS NOT NULL
ON CONFLICT (successor_batch_id, research_program_id) DO NOTHING;

DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM app.advisory_historical_range_batch child
        LEFT JOIN app.advisory_historical_range_successor edge ON edge.successor_batch_id = child.batch_id
        WHERE child.supersedes_batch_id IS NOT NULL
        GROUP BY child.batch_id, child.program_count
        HAVING count(edge.research_program_id) <> child.program_count
            OR NOT bool_and(edge.predecessor_batch_id = child.supersedes_batch_id
                            AND edge.active = (child.status <> 'CANCELLED'))
    ) THEN
        RAISE EXCEPTION 'ADVISORY_HISTORICAL_RANGE_SUCCESSOR_BACKFILL_INVALID';
    END IF;
END;
$$;

CREATE OR REPLACE FUNCTION app.verify_advisory_historical_range_supersedes_chain()
RETURNS TRIGGER AS $$
DECLARE
    parent app.advisory_historical_range_batch%ROWTYPE;
    child_request JSONB;
    parent_request JSONB;
    continuation JSONB;
    child_programs JSONB;
    cursor_id TEXT;
BEGIN
    IF NEW.sealed_at IS NULL THEN
        IF NEW.supersedes_batch_id IS NOT NULL THEN
            RAISE EXCEPTION 'ADVISORY_HISTORICAL_RANGE_SUPERSEDES_SEMANTICS_INVALID';
        END IF;
        RETURN NEW;
    END IF;
    child_request := NEW.request_payload_json#>'{resolved_request,request}';
    continuation := NEW.request_payload_json#>'{request,continuation}';
    IF continuation IS DISTINCT FROM child_request->'continuation' THEN
        RAISE EXCEPTION 'ADVISORY_HISTORICAL_RANGE_SUPERSEDES_SEMANTICS_INVALID';
    END IF;
    IF NEW.supersedes_batch_id IS NULL THEN
        IF continuation IS NOT NULL AND continuation <> 'null'::jsonb THEN
            RAISE EXCEPTION 'ADVISORY_HISTORICAL_RANGE_SUPERSEDES_SEMANTICS_INVALID';
        END IF;
        RETURN NEW;
    END IF;
    IF NEW.supersedes_batch_id = NEW.batch_id THEN
        RAISE EXCEPTION 'ADVISORY_HISTORICAL_RANGE_SUPERSEDES_CYCLE';
    END IF;
    SELECT * INTO parent FROM app.advisory_historical_range_batch
        WHERE batch_id = NEW.supersedes_batch_id FOR KEY SHARE;
    IF NOT FOUND OR parent.sealed_at IS NULL OR parent.canonical_batch_id IS NOT NULL THEN
        RAISE EXCEPTION 'ADVISORY_HISTORICAL_RANGE_SUPERSEDES_SEMANTICS_INVALID';
    END IF;

    child_programs := NEW.request_payload_json#>'{resolved_request,frozen_programs}';
    IF jsonb_typeof(child_programs) IS DISTINCT FROM 'array'
        OR jsonb_array_length(child_programs) <> NEW.program_count
        OR (SELECT count(DISTINCT program->>'research_program_id')
            FROM jsonb_array_elements(child_programs) program) <> NEW.program_count
        OR EXISTS (
            SELECT 1 FROM jsonb_array_elements(child_programs) program
            WHERE NOT EXISTS (
                SELECT 1 FROM app.advisory_historical_range_run run
                WHERE run.batch_id = parent.batch_id AND run.research_program_id = program->>'research_program_id'
            )
        ) THEN
        RAISE EXCEPTION 'ADVISORY_HISTORICAL_RANGE_SUPERSEDES_SEMANTICS_INVALID';
    END IF;

    IF continuation IS NULL OR continuation = 'null'::jsonb THEN
        -- Ordinary re-resolution keeps the original whole-request identity.
        IF parent.user_request_semantic_hash <> NEW.user_request_semantic_hash
            OR parent.program_count <> NEW.program_count THEN
            RAISE EXCEPTION 'ADVISORY_HISTORICAL_RANGE_SUPERSEDES_SEMANTICS_INVALID';
        END IF;
    ELSE
        -- A continuation may reduce the Program set, while all shared request
        -- semantics and the exact sealed parent identity stay bound.
        parent_request := parent.request_payload_json#>'{resolved_request,request}';
        IF child_request IS DISTINCT FROM NEW.request_payload_json->'request'
            OR parent.status NOT IN ('PARTIAL', 'FAILED')
            OR parent.finished_at IS NULL OR parent.recoverable_program_count <> 0
            OR continuation->>'batch_id' IS DISTINCT FROM parent.batch_id
            OR continuation->>'resolved_request_hash' IS DISTINCT FROM parent.request_payload_sha256
            OR NEW.start_trade_date <> parent.start_trade_date OR NEW.end_trade_date <> parent.end_trade_date
            OR NEW.trade_date_count <> parent.trade_date_count
            OR NEW.ordered_trade_dates_hash <> parent.ordered_trade_dates_hash
            OR NEW.calendar_id <> parent.calendar_id OR NEW.calendar_version <> parent.calendar_version
            OR NEW.selection_semantics_hash <> parent.selection_semantics_hash
            OR NEW.list_semantics_hash <> parent.list_semantics_hash
            OR child_request - ARRAY['request_id','client_idempotency_key','requested_at','requested_by',
                                      'user_request_semantic_hash','program_specs','continuation']
               IS DISTINCT FROM parent_request - ARRAY['request_id','client_idempotency_key','requested_at','requested_by',
                                                       'user_request_semantic_hash','program_specs','continuation']
            OR jsonb_typeof(child_request->'program_specs') IS DISTINCT FROM 'array'
            OR jsonb_typeof(parent_request->'program_specs') IS DISTINCT FROM 'array'
            OR jsonb_array_length(child_request->'program_specs') <> NEW.program_count
            OR EXISTS (
                SELECT 1 FROM jsonb_array_elements(child_request->'program_specs') spec
                WHERE NOT EXISTS (
                    SELECT 1 FROM jsonb_array_elements(parent_request->'program_specs') original
                    WHERE original = spec
                )
            )
            OR EXISTS (
                SELECT 1 FROM jsonb_array_elements(child_programs) program
                JOIN app.advisory_historical_range_run run
                    ON run.batch_id = parent.batch_id AND run.research_program_id = program->>'research_program_id'
                WHERE run.completed_day_count >= parent.trade_date_count
                    OR run.program_config_hash IS DISTINCT FROM program->>'program_config_hash'
                    OR run.package_id IS DISTINCT FROM program->>'package_id'
                    OR run.package_version IS DISTINCT FROM program->>'package_version'
                    OR run.manifest_sha256 IS DISTINCT FROM program->>'manifest_sha256'
                    OR run.source_program_id IS DISTINCT FROM program->>'source_program_id'
                    OR run.source_program_version::text IS DISTINCT FROM program->>'source_program_version'
                    OR run.source_binding_version_id IS DISTINCT FROM program->>'source_binding_version_id'
            ) THEN
            RAISE EXCEPTION 'ADVISORY_HISTORICAL_RANGE_SUPERSEDES_SEMANTICS_INVALID';
        END IF;
    END IF;
    cursor_id := NEW.supersedes_batch_id;
    WHILE cursor_id IS NOT NULL LOOP
        IF cursor_id = NEW.batch_id THEN
            RAISE EXCEPTION 'ADVISORY_HISTORICAL_RANGE_SUPERSEDES_CYCLE';
        END IF;
        SELECT supersedes_batch_id INTO cursor_id
          FROM app.advisory_historical_range_batch WHERE batch_id = cursor_id;
    END LOOP;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_verify_advisory_historical_range_supersedes_chain
    ON app.advisory_historical_range_batch;
CREATE TRIGGER trg_verify_advisory_historical_range_supersedes_chain
    BEFORE INSERT OR UPDATE OF supersedes_batch_id, sealed_at ON app.advisory_historical_range_batch
    FOR EACH ROW EXECUTE FUNCTION app.verify_advisory_historical_range_supersedes_chain();

CREATE OR REPLACE FUNCTION app.sync_advisory_historical_range_successor()
RETURNS TRIGGER AS $$
BEGIN
    IF NEW.supersedes_batch_id IS NULL THEN
        RETURN NEW;
    END IF;
    IF OLD.supersedes_batch_id IS NULL THEN
        INSERT INTO app.advisory_historical_range_successor
            (predecessor_batch_id, successor_batch_id, research_program_id, active)
        SELECT NEW.supersedes_batch_id, NEW.batch_id, program->>'research_program_id', TRUE
        FROM jsonb_array_elements(NEW.request_payload_json#>'{resolved_request,frozen_programs}') program
        ORDER BY program->>'research_program_id';
    ELSIF NEW.status = 'CANCELLED' AND OLD.status <> 'CANCELLED' THEN
        UPDATE app.advisory_historical_range_successor SET active = FALSE WHERE successor_batch_id = NEW.batch_id;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_sync_ahr_successor ON app.advisory_historical_range_batch;
CREATE TRIGGER trg_sync_ahr_successor
    AFTER UPDATE OF supersedes_batch_id, status ON app.advisory_historical_range_batch
    FOR EACH ROW EXECUTE FUNCTION app.sync_advisory_historical_range_successor();

-- The sealed roster and actual run roster must agree. The deferred successor
-- FK covers missing runs, and this trigger rejects extra unclaimed runs.
CREATE OR REPLACE FUNCTION app.verify_ahr_successor_run()
RETURNS TRIGGER AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM app.advisory_historical_range_batch
               WHERE batch_id = NEW.batch_id AND supersedes_batch_id IS NOT NULL)
        AND NOT EXISTS (SELECT 1 FROM app.advisory_historical_range_successor
                        WHERE successor_batch_id = NEW.batch_id AND research_program_id = NEW.research_program_id) THEN
        RAISE EXCEPTION 'ADVISORY_HISTORICAL_RANGE_SUCCESSOR_PROGRAM_INVALID';
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_verify_ahr_successor_run ON app.advisory_historical_range_run;
CREATE TRIGGER trg_verify_ahr_successor_run BEFORE INSERT ON app.advisory_historical_range_run
    FOR EACH ROW EXECUTE FUNCTION app.verify_ahr_successor_run();

-- Preserve edge identity; cancellation is the only permitted active-state change.
CREATE OR REPLACE FUNCTION app.verify_ahr_successor_edge()
RETURNS TRIGGER AS $$
DECLARE
    child app.advisory_historical_range_batch%ROWTYPE;
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'ADVISORY_HISTORICAL_RANGE_SUCCESSOR_IMMUTABLE';
    END IF;
    IF TG_OP = 'UPDATE' AND (
        NEW.predecessor_batch_id <> OLD.predecessor_batch_id
        OR NEW.successor_batch_id <> OLD.successor_batch_id
        OR NEW.research_program_id <> OLD.research_program_id
        OR NOT OLD.active OR NEW.active
    ) THEN
        RAISE EXCEPTION 'ADVISORY_HISTORICAL_RANGE_SUCCESSOR_IMMUTABLE';
    END IF;
    SELECT * INTO child FROM app.advisory_historical_range_batch WHERE batch_id = NEW.successor_batch_id;
    IF NOT FOUND OR NEW.predecessor_batch_id IS DISTINCT FROM child.supersedes_batch_id
        OR NEW.active IS DISTINCT FROM (child.status <> 'CANCELLED')
        OR NOT EXISTS (
            SELECT 1 FROM jsonb_array_elements(child.request_payload_json#>'{resolved_request,frozen_programs}') program
            WHERE program->>'research_program_id' = NEW.research_program_id
        ) THEN
        RAISE EXCEPTION 'ADVISORY_HISTORICAL_RANGE_SUCCESSOR_PROGRAM_INVALID';
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_verify_ahr_successor_edge ON app.advisory_historical_range_successor;
CREATE TRIGGER trg_verify_ahr_successor_edge BEFORE INSERT OR UPDATE OR DELETE
    ON app.advisory_historical_range_successor FOR EACH ROW EXECUTE FUNCTION app.verify_ahr_successor_edge();

DROP INDEX IF EXISTS app.uq_advisory_historical_range_batch_supersedes;
CREATE INDEX IF NOT EXISTS idx_ahr_batch_supersedes
    ON app.advisory_historical_range_batch(supersedes_batch_id) WHERE supersedes_batch_id IS NOT NULL;

COMMENT ON TABLE app.advisory_historical_range_successor IS
    'Immutable sibling-level historical-range supersedes edges; only cancellation releases active uniqueness.';
COMMENT ON COLUMN app.advisory_historical_range_successor.predecessor_batch_id IS
    'Exact sealed predecessor batch holding this research Program.';
COMMENT ON COLUMN app.advisory_historical_range_successor.successor_batch_id IS
    'Sealed successor batch holding this research Program.';
COMMENT ON COLUMN app.advisory_historical_range_successor.research_program_id IS
    'Frozen research Program identity, shared by predecessor and successor runs.';
COMMENT ON COLUMN app.advisory_historical_range_successor.active IS
    'True while successor batch is non-cancelled; false exclusively after cancellation.';

COMMIT;
