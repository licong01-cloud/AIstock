BEGIN;

CREATE TABLE IF NOT EXISTS paper_v2.localsim_workbench_pending_v1 (
    account_id TEXT PRIMARY KEY,
    first_affected_day DATE NOT NULL,
    source_xid BIGINT NOT NULL
);

CREATE SEQUENCE IF NOT EXISTS paper_v2.localsim_workbench_publication_v1;

CREATE TABLE IF NOT EXISTS paper_v2.localsim_workbench_read_model_v1 (
    account_id TEXT PRIMARY KEY,
    revision BIGINT NOT NULL,
    published_at TIMESTAMPTZ NOT NULL,
    calendar_first DATE,
    calendar_last DATE,
    summary JSONB NOT NULL,
    curve JSONB NOT NULL
);

CREATE OR REPLACE FUNCTION paper_v2.localsim_workbench_invalidate_v1()
RETURNS trigger LANGUAGE plpgsql AS $function$
DECLARE
    changed TEXT;
    affected TEXT;
BEGIN
    IF TG_OP = 'INSERT' THEN
        changed := 'SELECT * FROM new_rows';
    ELSIF TG_OP = 'DELETE' THEN
        changed := 'SELECT * FROM old_rows';
    ELSIF TG_ARGV[0] = 'portfolio' THEN
        changed := 'SELECT n.portfolio_id FROM new_rows n LEFT JOIN old_rows o USING (portfolio_id)
            WHERE (n.initial_cash, n.portfolio_id) IS DISTINCT FROM (o.initial_cash, o.portfolio_id)
            UNION ALL SELECT o.portfolio_id FROM old_rows o LEFT JOIN new_rows n USING (portfolio_id)
            WHERE n.portfolio_id IS NULL';
    ELSIF TG_ARGV[0] = 'replay' THEN
        changed := 'SELECT n.simulation_account_id FROM new_rows n LEFT JOIN old_rows o USING (replay_job_id)
            WHERE (n.simulation_account_id, n.created_at, n.status, n.start_trade_date, n.end_trade_date,
                   n.completed_trade_date, n.next_trade_date, n.activation_trade_date, n.historical_source_id, n.failure_code)
                IS DISTINCT FROM
                  (o.simulation_account_id, o.created_at, o.status, o.start_trade_date, o.end_trade_date,
                   o.completed_trade_date, o.next_trade_date, o.activation_trade_date, o.historical_source_id, o.failure_code)
            UNION ALL SELECT o.simulation_account_id FROM old_rows o LEFT JOIN new_rows n USING (replay_job_id)
            WHERE n.simulation_account_id IS DISTINCT FROM o.simulation_account_id';
    ELSE
        changed := 'SELECT * FROM new_rows UNION ALL SELECT * FROM old_rows';
    END IF;

    CASE TG_ARGV[0]
        WHEN 'ledger' THEN
            affected := 'SELECT portfolio_id AS scope_id, trade_date AS first_day FROM changed';
        WHEN 'fill' THEN
            affected := 'SELECT r.portfolio_id AS scope_id, r.trade_date AS first_day
                FROM changed c JOIN paper_v2.run r ON r.run_id = c.run_id';
        WHEN 'valuation' THEN
            affected := 'SELECT strategy_id AS scope_id, trade_date AS first_day FROM changed';
        WHEN 'portfolio' THEN
            affected := 'SELECT portfolio_id AS scope_id, DATE ''0001-01-01'' AS first_day FROM changed';
        WHEN 'account' THEN
            affected := 'SELECT account_id, DATE ''0001-01-01'' AS first_day FROM changed';
        WHEN 'native' THEN
            affected := 'SELECT native_account_id AS account_id, DATE ''0001-01-01'' AS first_day FROM changed';
        WHEN 'lineage' THEN
            affected := 'SELECT account_id, DATE ''0001-01-01'' AS first_day FROM changed';
        WHEN 'replay' THEN
            affected := 'SELECT simulation_account_id AS account_id, DATE ''9999-12-31'' AS first_day FROM changed';
        WHEN 'package' THEN
            affected := 'SELECT a.account_id, DATE ''9999-12-31'' AS first_day
                FROM changed c JOIN paper_v2.simulation_account_v1 a USING (package_id)';
        WHEN 'calendar' THEN
            affected := 'SELECT a.account_id, c.cal_date AS first_day
                FROM changed c CROSS JOIN paper_v2.simulation_account_v1 a
                WHERE c.cal_date <= (CURRENT_TIMESTAMP AT TIME ZONE ''Asia/Shanghai'')::date';
    END CASE;

    IF TG_ARGV[0] IN ('ledger', 'fill', 'valuation', 'portfolio') THEN
        affected := 'SELECT n.native_account_id AS account_id, t.first_day
                FROM (' || affected || ') t
                JOIN paper_v2.simulation_ledger_scope_v1 n ON n.ledger_scope_id = t.scope_id
            UNION ALL
            SELECT l.account_id, t.first_day FROM (' || affected || ') t
                JOIN paper_v2.legacy_localsim_account_lineage_v1 l ON l.ledger_scope_id = t.scope_id';
    END IF;

    EXECUTE format('WITH changed AS MATERIALIZED (%s), affected AS (%s)
        INSERT INTO paper_v2.localsim_workbench_pending_v1 AS pending
            (account_id, first_affected_day, source_xid)
        SELECT account_id, min(first_day), txid_current()
        FROM affected WHERE account_id IS NOT NULL AND first_day IS NOT NULL
        GROUP BY account_id ORDER BY account_id
        ON CONFLICT (account_id) DO UPDATE SET
            first_affected_day = LEAST(pending.first_affected_day, EXCLUDED.first_affected_day),
            source_xid = EXCLUDED.source_xid
        WHERE pending.source_xid <> EXCLUDED.source_xid
            OR pending.first_affected_day > EXCLUDED.first_affected_day', changed, affected);
    RETURN NULL;
END;
$function$;

DO $migration$
DECLARE
    source RECORD;
    verb TEXT;
    reference_clause TEXT;
    trigger_name TEXT;
BEGIN
    FOR source IN SELECT * FROM (VALUES
        ('paper_v2.run', 'ledger'),
        ('paper_v2.daily_snapshots', 'ledger'),
        ('paper_v2.positions', 'ledger'),
        ('paper_v2.cash_ledger', 'ledger'),
        ('paper_v2.fills', 'fill'),
        ('paper_v2.simulation_daily_run', 'valuation'),
        ('paper_v2.portfolio', 'portfolio'),
        ('paper_v2.simulation_account_v1', 'account'),
        ('paper_v2.simulation_ledger_scope_v1', 'native'),
        ('paper_v2.legacy_localsim_account_lineage_v1', 'lineage'),
        ('paper_v2.localsim_replay_job_v1', 'replay'),
        ('strategy_pkg.package', 'package'),
        ('market.trading_calendar', 'calendar')
    ) AS targets(relation, kind)
    LOOP
        FOREACH verb IN ARRAY ARRAY['INSERT', 'UPDATE', 'DELETE'] LOOP
            trigger_name := 'localsim_workbench_' || lower(verb) || '_v1';
            reference_clause := CASE verb
                WHEN 'INSERT' THEN 'NEW TABLE AS new_rows'
                WHEN 'DELETE' THEN 'OLD TABLE AS old_rows'
                ELSE 'OLD TABLE AS old_rows NEW TABLE AS new_rows'
            END;
            IF NOT EXISTS (SELECT 1 FROM pg_trigger
                WHERE tgrelid = source.relation::regclass AND tgname = trigger_name)
            THEN
                EXECUTE format('CREATE TRIGGER %I AFTER %s ON %s REFERENCING %s
                    FOR EACH STATEMENT EXECUTE FUNCTION paper_v2.localsim_workbench_invalidate_v1(%L)',
                    trigger_name, verb, source.relation::regclass, reference_clause, source.kind);
            END IF;
        END LOOP;
    END LOOP;
END;
$migration$;

INSERT INTO paper_v2.localsim_workbench_pending_v1 AS pending (account_id, first_affected_day, source_xid)
SELECT a.account_id, DATE '0001-01-01', txid_current()
FROM paper_v2.simulation_account_v1 a
ORDER BY a.account_id
ON CONFLICT (account_id) DO UPDATE SET
    first_affected_day = EXCLUDED.first_affected_day, source_xid = EXCLUDED.source_xid
WHERE pending.first_affected_day <> EXCLUDED.first_affected_day OR pending.source_xid <> EXCLUDED.source_xid;

COMMIT;
