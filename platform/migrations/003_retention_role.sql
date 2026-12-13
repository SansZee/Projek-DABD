-- D1 follow-up: least-privilege role for mart retention cleanup.
-- Apply after 001_d1_marts_roles.sql. No password is stored here.

BEGIN;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_roles
        WHERE rolname = 'svc_retention'
    ) THEN
        CREATE ROLE svc_retention
            LOGIN
            NOSUPERUSER
            NOCREATEDB
            NOCREATEROLE
            NOREPLICATION
            NOBYPASSRLS
            NOINHERIT;
    END IF;

    IF EXISTS (
        SELECT 1
        FROM pg_roles
        WHERE rolname = 'svc_retention'
          AND (
              NOT rolcanlogin
              OR rolsuper
              OR rolcreatedb
              OR rolcreaterole
              OR rolreplication
              OR rolbypassrls
              OR rolinherit
          )
    ) THEN
        RAISE EXCEPTION 'svc_retention has unexpected login or elevated attributes';
    END IF;
END
$$;

DO $$
BEGIN
    EXECUTE format(
        'GRANT CONNECT ON DATABASE %I TO svc_retention',
        current_database()
    );
END
$$;

GRANT USAGE ON SCHEMA mart TO svc_retention;
GRANT SELECT, DELETE ON
    mart.mart_traffic_hourly,
    mart.mart_violation_hourly,
    mart.mart_camera_daily,
    mart.mart_predictions
TO svc_retention;

DO $$
BEGIN
    IF has_table_privilege('svc_retention', 'mart.mart_freshness', 'SELECT')
       OR has_table_privilege('svc_retention', 'mart.mart_freshness', 'DELETE') THEN
        RAISE EXCEPTION 'svc_retention must not access mart.mart_freshness';
    END IF;

    IF has_table_privilege('svc_retention', 'mart.mart_traffic_hourly', 'INSERT')
       OR has_table_privilege('svc_retention', 'mart.mart_traffic_hourly', 'UPDATE') THEN
        RAISE EXCEPTION 'svc_retention must not write new or updated mart rows';
    END IF;

    IF has_table_privilege('svc_etl', 'mart.mart_traffic_hourly', 'DELETE')
       OR has_table_privilege('svc_etl', 'mart.mart_violation_hourly', 'DELETE')
       OR has_table_privilege('svc_etl', 'mart.mart_camera_daily', 'DELETE')
       OR has_table_privilege('svc_etl', 'mart.mart_predictions', 'DELETE') THEN
        RAISE EXCEPTION 'svc_etl must not have DELETE on mart tables';
    END IF;
END
$$;

COMMIT;
