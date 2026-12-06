\set ON_ERROR_STOP on

BEGIN;

DO $$
DECLARE
    table_name TEXT;
BEGIN
    FOREACH table_name IN ARRAY ARRAY[
        'mart.mart_traffic_hourly',
        'mart.mart_violation_hourly',
        'mart.mart_camera_daily',
        'mart.mart_predictions',
        'mart.mart_freshness'
    ] LOOP
        IF NOT has_table_privilege('svc_etl', table_name, 'SELECT')
           OR NOT has_table_privilege('svc_etl', table_name, 'INSERT')
           OR NOT has_table_privilege('svc_etl', table_name, 'UPDATE')
           OR has_table_privilege('svc_etl', table_name, 'DELETE') THEN
            RAISE EXCEPTION 'Unexpected svc_etl ACL on %', table_name;
        END IF;

        IF NOT has_table_privilege('svc_api', table_name, 'SELECT')
           OR has_table_privilege('svc_api', table_name, 'INSERT')
           OR has_table_privilege('svc_api', table_name, 'UPDATE')
           OR has_table_privilege('svc_api', table_name, 'DELETE') THEN
            RAISE EXCEPTION 'Unexpected svc_api ACL on %', table_name;
        END IF;
    END LOOP;

    IF has_schema_privilege('svc_mlflow', 'mart', 'USAGE')
       OR has_schema_privilege('svc_prefect', 'mart', 'USAGE') THEN
        RAISE EXCEPTION 'svc_mlflow or svc_prefect unexpectedly has mart schema access';
    END IF;
END
$$;

SET LOCAL ROLE svc_etl;
INSERT INTO mart.mart_traffic_hourly (camera_id, hour_start, vehicle_count)
VALUES ('__d1_acl_test__', TIMESTAMPTZ '2000-01-01 00:00:00+00', 1)
ON CONFLICT (camera_id, hour_start)
DO UPDATE SET vehicle_count = EXCLUDED.vehicle_count;
UPDATE mart.mart_traffic_hourly
SET vehicle_count = vehicle_count + 1
WHERE camera_id = '__d1_acl_test__'
  AND hour_start = TIMESTAMPTZ '2000-01-01 00:00:00+00';

RESET ROLE;
SET LOCAL ROLE svc_api;
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM mart.mart_traffic_hourly
        WHERE camera_id = '__d1_acl_test__'
          AND hour_start = TIMESTAMPTZ '2000-01-01 00:00:00+00'
          AND vehicle_count = 2
    ) THEN
        RAISE EXCEPTION 'svc_api could not read the ETL test row';
    END IF;

    BEGIN
        INSERT INTO mart.mart_traffic_hourly (camera_id, hour_start, vehicle_count)
        VALUES ('__d1_acl_denied__', TIMESTAMPTZ '2000-01-01 00:00:00+00', 1);
    EXCEPTION
        WHEN insufficient_privilege THEN
            RAISE NOTICE 'PASS: svc_api cannot insert into mart';
            RETURN;
    END;

    RAISE EXCEPTION 'svc_api unexpectedly inserted into mart';
END
$$;

RESET ROLE;
SET LOCAL ROLE svc_mlflow;
CREATE TABLE mlflow.__d1_acl_probe (id INTEGER);
DROP TABLE mlflow.__d1_acl_probe;
DO $$
BEGIN
    BEGIN
        PERFORM 1 FROM mart.mart_traffic_hourly LIMIT 1;
    EXCEPTION
        WHEN insufficient_privilege THEN
            RAISE NOTICE 'PASS: svc_mlflow cannot read mart';
            RETURN;
    END;

    RAISE EXCEPTION 'svc_mlflow unexpectedly read mart';
END
$$;

RESET ROLE;
SET LOCAL ROLE svc_prefect;
CREATE TABLE prefect.__d1_acl_probe (id INTEGER);
DROP TABLE prefect.__d1_acl_probe;
DO $$
BEGIN
    BEGIN
        PERFORM 1 FROM mart.mart_traffic_hourly LIMIT 1;
    EXCEPTION
        WHEN insufficient_privilege THEN
            RAISE NOTICE 'PASS: svc_prefect cannot read mart';
            RETURN;
    END;

    RAISE EXCEPTION 'svc_prefect unexpectedly read mart';
END
$$;

ROLLBACK;
