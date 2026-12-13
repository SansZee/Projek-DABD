-- D5: least-privilege database role for PostgreSQL and pipeline metrics exporters.
-- Passwords are configured out-of-band; this file stores none.

BEGIN;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_roles WHERE rolname = 'svc_monitor'
    ) THEN
        CREATE ROLE svc_monitor
            LOGIN
            NOSUPERUSER
            NOCREATEDB
            NOCREATEROLE
            NOREPLICATION
            NOBYPASSRLS
            INHERIT;
    END IF;
END
$$;

ALTER ROLE svc_monitor
    WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS INHERIT;

DO $$
BEGIN
    EXECUTE format(
        'GRANT CONNECT ON DATABASE %I TO svc_monitor',
        current_database()
    );
END
$$;

GRANT pg_monitor TO svc_monitor;

REVOKE ALL ON SCHEMA mart FROM svc_monitor;
REVOKE ALL ON ALL TABLES IN SCHEMA mart FROM svc_monitor;
REVOKE ALL ON SCHEMA ops FROM svc_monitor;
GRANT USAGE ON SCHEMA ops TO svc_monitor;
REVOKE ALL ON ALL TABLES IN SCHEMA ops FROM svc_monitor;
GRANT SELECT ON ops.pipeline_runs TO svc_monitor;

DO $$
BEGIN
    IF NOT has_database_privilege('svc_monitor', current_database(), 'CONNECT')
       OR NOT pg_has_role('svc_monitor', 'pg_monitor', 'member')
       OR NOT has_schema_privilege('svc_monitor', 'ops', 'USAGE')
       OR NOT has_table_privilege('svc_monitor', 'ops.pipeline_runs', 'SELECT')
       OR has_table_privilege('svc_monitor', 'ops.pipeline_runs', 'INSERT')
       OR has_table_privilege('svc_monitor', 'ops.pipeline_runs', 'UPDATE')
       OR has_table_privilege('svc_monitor', 'ops.pipeline_runs', 'DELETE')
       OR has_schema_privilege('svc_monitor', 'mart', 'USAGE')
       OR has_table_privilege('svc_monitor', 'ops.dq_report', 'SELECT') THEN
        RAISE EXCEPTION 'svc_monitor has unexpected database privileges';
    END IF;
END
$$;

COMMIT;
