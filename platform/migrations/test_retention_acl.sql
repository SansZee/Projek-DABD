\set ON_ERROR_STOP on

-- Transactional ACL and retention test. All fixture rows are rolled back.
BEGIN;
SET LOCAL TIME ZONE 'Asia/Jakarta';

DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM mart.mart_traffic_hourly
        WHERE camera_id = '__d1_retention_test__'
    ) OR EXISTS (
        SELECT 1
        FROM mart.mart_violation_hourly
        WHERE camera_id = '__d1_retention_test__'
    ) OR EXISTS (
        SELECT 1
        FROM mart.mart_camera_daily
        WHERE camera_id = '__d1_retention_test__'
    ) OR EXISTS (
        SELECT 1
        FROM mart.mart_predictions
        WHERE camera_id = '__d1_retention_test__'
    ) OR EXISTS (
        SELECT 1
        FROM mart.mart_freshness
        WHERE dataset = '__d1_retention_test__'
    ) THEN
        RAISE EXCEPTION 'Retention test sentinel already exists; inspect before retrying';
    END IF;
END
$$;

INSERT INTO mart.mart_traffic_hourly (camera_id, hour_start, vehicle_count)
VALUES
    ('__d1_retention_test__', now() - INTERVAL '400 days', 1),
    ('__d1_retention_test__', now() - INTERVAL '365 days', 1);

INSERT INTO mart.mart_violation_hourly
    (camera_id, hour_start, rule, kind, count)
VALUES
    ('__d1_retention_test__', now() - INTERVAL '400 days', '__test__', '__test__', 1),
    ('__d1_retention_test__', now() - INTERVAL '365 days', '__test__', '__test__', 1);

INSERT INTO mart.mart_camera_daily
    (camera_id, date, vehicles, violations, violation_rate)
VALUES
    (
        '__d1_retention_test__',
        (now() AT TIME ZONE 'Asia/Jakarta')::date - 400,
        1,
        0,
        0
    ),
    (
        '__d1_retention_test__',
        (now() AT TIME ZONE 'Asia/Jakarta')::date - 365,
        1,
        0,
        0
    );

INSERT INTO mart.mart_predictions
    (camera_id, hour_start, model_version, predicted_count, predicted_at)
VALUES
    (
        '__d1_retention_test__',
        now() - INTERVAL '181 days',
        '__test__',
        1,
        now() - INTERVAL '181 days'
    ),
    (
        '__d1_retention_test__',
        now() - INTERVAL '180 days',
        '__test__',
        1,
        now() - INTERVAL '180 days'
    );

INSERT INTO mart.mart_freshness (dataset, max_event_ts)
VALUES ('__d1_retention_test__', now());

INSERT INTO mart.mart_camera_daily
    (camera_id, date, vehicles, violations, violation_rate)
VALUES
    ('__d1_rate_one_test__', CURRENT_DATE, 1, 1, 1),
    ('__d1_rate_null_test__', CURRENT_DATE, 0, 0, NULL);

DO $$
BEGIN
    BEGIN
        INSERT INTO mart.mart_camera_daily
            (camera_id, date, vehicles, violations, violation_rate)
        VALUES
            ('__d1_rate_over_test__', CURRENT_DATE, 1, 2, 1.01);
        RAISE EXCEPTION 'violation_rate greater than 1 was accepted';
    EXCEPTION
        WHEN check_violation THEN
            RAISE NOTICE 'PASS: violation_rate above 1 is rejected';
    END;
END
$$;

DO $$
DECLARE
    deleted_rows INTEGER;
    table_name TEXT;
BEGIN
    FOREACH table_name IN ARRAY ARRAY[
        'mart.mart_traffic_hourly',
        'mart.mart_violation_hourly',
        'mart.mart_camera_daily',
        'mart.mart_predictions'
    ] LOOP
        IF NOT has_table_privilege('svc_retention', table_name, 'SELECT')
           OR NOT has_table_privilege('svc_retention', table_name, 'DELETE')
           OR has_table_privilege('svc_retention', table_name, 'INSERT')
           OR has_table_privilege('svc_retention', table_name, 'UPDATE')
           OR has_table_privilege('svc_etl', table_name, 'DELETE')
           OR has_table_privilege('svc_api', table_name, 'INSERT')
           OR has_table_privilege('svc_api', table_name, 'UPDATE')
           OR has_table_privilege('svc_api', table_name, 'DELETE') THEN
            RAISE EXCEPTION 'Unexpected role ACL on %', table_name;
        END IF;
    END LOOP;

    IF has_table_privilege('svc_retention', 'mart.mart_freshness', 'SELECT')
       OR has_table_privilege('svc_retention', 'mart.mart_freshness', 'DELETE')
       OR has_table_privilege('svc_retention', 'mart.mart_freshness', 'INSERT')
       OR has_table_privilege('svc_retention', 'mart.mart_freshness', 'UPDATE') THEN
        RAISE EXCEPTION 'svc_retention unexpectedly has access to mart_freshness';
    END IF;

    IF has_table_privilege('svc_retention', 'mart.mart_traffic_hourly', 'INSERT') THEN
        RAISE EXCEPTION 'svc_retention unexpectedly has INSERT';
    END IF;
END
$$;

SET LOCAL ROLE svc_retention;
DO $$
DECLARE
    deleted_rows INTEGER;
BEGIN
    BEGIN
        INSERT INTO mart.mart_traffic_hourly
            (camera_id, hour_start, vehicle_count)
        VALUES
            ('__d1_retention_denied__', now(), 1);
        RAISE EXCEPTION 'svc_retention unexpectedly inserted a mart row';
    EXCEPTION
        WHEN insufficient_privilege THEN
            RAISE NOTICE 'PASS: svc_retention cannot INSERT';
    END;

    BEGIN
        UPDATE mart.mart_traffic_hourly
        SET vehicle_count = 2
        WHERE camera_id = '__d1_retention_test__';
        RAISE EXCEPTION 'svc_retention unexpectedly updated a mart row';
    EXCEPTION
        WHEN insufficient_privilege THEN
            RAISE NOTICE 'PASS: svc_retention cannot UPDATE';
    END;

    DELETE FROM mart.mart_traffic_hourly
    WHERE camera_id = '__d1_retention_test__'
      AND hour_start < now() - INTERVAL '365 days';
    GET DIAGNOSTICS deleted_rows = ROW_COUNT;
    IF deleted_rows <> 1 THEN
        RAISE EXCEPTION 'Expected to delete one expired traffic row, deleted %', deleted_rows;
    END IF;

    DELETE FROM mart.mart_violation_hourly
    WHERE camera_id = '__d1_retention_test__'
      AND hour_start < now() - INTERVAL '365 days';
    GET DIAGNOSTICS deleted_rows = ROW_COUNT;
    IF deleted_rows <> 1 THEN
        RAISE EXCEPTION 'Expected to delete one expired violation row, deleted %', deleted_rows;
    END IF;

    DELETE FROM mart.mart_camera_daily
    WHERE camera_id = '__d1_retention_test__'
      AND date < (now() AT TIME ZONE 'Asia/Jakarta')::date - 365;
    GET DIAGNOSTICS deleted_rows = ROW_COUNT;
    IF deleted_rows <> 1 THEN
        RAISE EXCEPTION 'Expected to delete one expired daily row, deleted %', deleted_rows;
    END IF;

    DELETE FROM mart.mart_predictions
    WHERE camera_id = '__d1_retention_test__'
      AND hour_start < now() - INTERVAL '180 days';
    GET DIAGNOSTICS deleted_rows = ROW_COUNT;
    IF deleted_rows <> 1 THEN
        RAISE EXCEPTION 'Expected to delete one expired prediction row, deleted %', deleted_rows;
    END IF;

    BEGIN
        PERFORM 1 FROM mart.mart_freshness LIMIT 1;
    EXCEPTION
        WHEN insufficient_privilege THEN
            RAISE NOTICE 'PASS: svc_retention cannot read mart_freshness';
    END;
END
$$;
RESET ROLE;

SET LOCAL ROLE svc_etl;
DO $$
BEGIN
    BEGIN
        DELETE FROM mart.mart_traffic_hourly
        WHERE camera_id = '__d1_retention_test__';
    EXCEPTION
        WHEN insufficient_privilege THEN
            RAISE NOTICE 'PASS: svc_etl cannot DELETE mart rows';
            RETURN;
    END;
    RAISE EXCEPTION 'svc_etl unexpectedly deleted mart rows';
END
$$;
RESET ROLE;

DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM mart.mart_traffic_hourly
        WHERE camera_id = '__d1_retention_test__'
          AND hour_start < now() - INTERVAL '365 days'
    ) OR EXISTS (
        SELECT 1 FROM mart.mart_violation_hourly
        WHERE camera_id = '__d1_retention_test__'
          AND hour_start < now() - INTERVAL '365 days'
    ) OR EXISTS (
        SELECT 1 FROM mart.mart_camera_daily
        WHERE camera_id = '__d1_retention_test__'
          AND date < (now() AT TIME ZONE 'Asia/Jakarta')::date - 365
    ) OR EXISTS (
        SELECT 1 FROM mart.mart_predictions
        WHERE camera_id = '__d1_retention_test__'
          AND hour_start < now() - INTERVAL '180 days'
    ) THEN
        RAISE EXCEPTION 'Expired mart fixture was not deleted';
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM mart.mart_traffic_hourly
        WHERE camera_id = '__d1_retention_test__'
          AND hour_start = now() - INTERVAL '365 days'
    ) OR NOT EXISTS (
        SELECT 1 FROM mart.mart_violation_hourly
        WHERE camera_id = '__d1_retention_test__'
          AND hour_start = now() - INTERVAL '365 days'
    ) OR NOT EXISTS (
        SELECT 1 FROM mart.mart_camera_daily
        WHERE camera_id = '__d1_retention_test__'
          AND date = (now() AT TIME ZONE 'Asia/Jakarta')::date - 365
    ) OR NOT EXISTS (
        SELECT 1 FROM mart.mart_predictions
        WHERE camera_id = '__d1_retention_test__'
          AND hour_start = now() - INTERVAL '180 days'
    ) THEN
        RAISE EXCEPTION 'A fixture exactly on the retention boundary was deleted';
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM mart.mart_freshness
        WHERE dataset = '__d1_retention_test__'
    ) THEN
        RAISE EXCEPTION 'mart_freshness fixture should remain untouched';
    END IF;
END
$$;

ROLLBACK;
