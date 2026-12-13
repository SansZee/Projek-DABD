\set ON_ERROR_STOP on
-- Transactional privilege checks for 006_observability_monitor.sql.

BEGIN;

DO $$
DECLARE
    table_owner TEXT;
BEGIN
    SELECT pg_get_userbyid(c.relowner)
    INTO table_owner
    FROM pg_class AS c
    WHERE c.oid = 'ops.pipeline_runs'::regclass;

    IF table_owner = 'svc_monitor' THEN
        RAISE EXCEPTION 'svc_monitor must not own pipeline_runs';
    END IF;

    IF NOT pg_has_role('svc_monitor', 'pg_monitor', 'member')
       OR NOT has_table_privilege('svc_monitor', 'ops.pipeline_runs', 'SELECT')
       OR has_table_privilege('svc_monitor', 'ops.pipeline_runs', 'INSERT')
       OR has_table_privilege('svc_monitor', 'ops.pipeline_runs', 'UPDATE')
       OR has_table_privilege('svc_monitor', 'ops.pipeline_runs', 'DELETE')
       OR has_table_privilege('svc_monitor', 'ops.dq_report', 'SELECT')
       OR has_schema_privilege('svc_monitor', 'mart', 'USAGE') THEN
        RAISE EXCEPTION 'svc_monitor ACL does not match the monitoring contract';
    END IF;
END
$$;

SET LOCAL ROLE svc_monitor;
SELECT count(*) FROM ops.pipeline_runs;

DO $$
BEGIN
    BEGIN
        INSERT INTO ops.pipeline_runs (run_id, flow, status, started_at)
        VALUES ('__d5_monitor_acl_test__', 'test', 'success', now());
        RAISE EXCEPTION 'svc_monitor unexpectedly inserted a pipeline run';
    EXCEPTION
        WHEN insufficient_privilege THEN
            RAISE NOTICE 'PASS: svc_monitor cannot INSERT pipeline_runs';
    END;

    BEGIN
        PERFORM count(*) FROM ops.dq_report;
        RAISE EXCEPTION 'svc_monitor unexpectedly read dq_report';
    EXCEPTION
        WHEN insufficient_privilege THEN
            RAISE NOTICE 'PASS: svc_monitor cannot read dq_report';
    END;

    BEGIN
        PERFORM count(*) FROM mart.mart_traffic_hourly;
        RAISE EXCEPTION 'svc_monitor unexpectedly read mart data';
    EXCEPTION
        WHEN insufficient_privilege THEN
            RAISE NOTICE 'PASS: svc_monitor cannot read mart data';
    END;
END
$$;

ROLLBACK;
