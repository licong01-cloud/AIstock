BEGIN;

DO $rollback$
DECLARE
    installed RECORD;
BEGIN
    FOR installed IN SELECT tgrelid::regclass AS relation, tgname AS name
        FROM pg_trigger
        WHERE tgfoid = to_regprocedure('paper_v2.localsim_workbench_invalidate_v1()')
          AND tgname IN ('localsim_workbench_insert_v1', 'localsim_workbench_update_v1', 'localsim_workbench_delete_v1')
    LOOP
        EXECUTE format('DROP TRIGGER %I ON %s', installed.name, installed.relation);
    END LOOP;
END;
$rollback$;

DROP FUNCTION IF EXISTS paper_v2.localsim_workbench_invalidate_v1();

COMMIT;
