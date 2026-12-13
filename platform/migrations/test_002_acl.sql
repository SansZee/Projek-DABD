\set ON_ERROR_STOP on
-- Transactional ACL smoke test untuk 002_ops_tables.sql.
-- Prasyarat: 001 + 002 sudah diterapkan. Semua data uji di-rollback.

BEGIN;

-- svc_etl: boleh insert + update pipeline_runs dan dq_report.
SET LOCAL ROLE svc_etl;

INSERT INTO ops.pipeline_runs
    (run_id, flow, status, started_at, ended_at, rows_in, rows_out,
     git_commit, inputs, outputs, params)
VALUES
    ('__d1_ops_test__', 'test_flow', 'success',
     TIMESTAMPTZ '2000-01-01 00:00:00+00', TIMESTAMPTZ '2000-01-01 00:00:01+00',
     1, 1, 'abc1234', '[]'::jsonb, '[]'::jsonb, '{}'::jsonb)
ON CONFLICT (run_id) DO UPDATE SET rows_out = EXCLUDED.rows_out;

UPDATE ops.pipeline_runs
SET rows_out = rows_out + 1
WHERE run_id = '__d1_ops_test__';

INSERT INTO ops.dq_report
    (run_id, checked_at, dataset, rule, severity, total, failed,
     ratio, error_ratio, all_ratio, status,
     threshold_degraded, threshold_block, note)
VALUES
    ('__d1_ops_test__', TIMESTAMPTZ '2000-01-01 00:00:00+00',
     'dim_camera', '__dataset__', 'error', 10, 1, 0.1, 0.1, 0.1, 'pass', 0.01, 0.05, 'test'),
    ('__d1_ops_test__', TIMESTAMPTZ '2000-01-01 00:00:00+00',
     'dim_camera', 'camera_id_not_null', 'error', 10, 0, 0.0, 0.0, 0.0, 'pass', 0.01, 0.05, 'test')
ON CONFLICT (run_id, dataset, rule) DO UPDATE SET note = EXCLUDED.note;

RESET ROLE;

-- svc_api: boleh baca, tidak boleh tulis.
SET LOCAL ROLE svc_api;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM ops.pipeline_runs
        WHERE run_id = '__d1_ops_test__' AND rows_out = 2
    ) THEN
        RAISE EXCEPTION 'svc_api could not read the ops test row';
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM ops.dq_report
        WHERE run_id = '__d1_ops_test__' AND rule = '__dataset__'
    ) THEN
        RAISE EXCEPTION 'svc_api could not read dq_report';
    END IF;
END
$$;

DO $$
BEGIN
    BEGIN
        INSERT INTO ops.pipeline_runs
            (run_id, flow, status, started_at)
        VALUES
            ('__d1_ops_denied__', 'test_flow', 'success',
             TIMESTAMPTZ '2000-01-01 00:00:00+00');
    EXCEPTION
        WHEN insufficient_privilege THEN
            RAISE NOTICE 'PASS: svc_api cannot insert into ops.pipeline_runs';
            RETURN;
    END;
    RAISE EXCEPTION 'svc_api unexpectedly inserted into ops.pipeline_runs';
END
$$;

DO $$
BEGIN
    BEGIN
        INSERT INTO ops.dq_report
            (run_id, checked_at, dataset, rule, severity, total, failed,
             ratio, error_ratio, all_ratio, status,
             threshold_degraded, threshold_block)
        VALUES
            ('__d1_ops_denied__', TIMESTAMPTZ '2000-01-01 00:00:00+00',
             'dim_camera', 'x', 'error', 1, 0, 0.0, 0.0, 0.0, 'pass', 0.01, 0.05);
    EXCEPTION
        WHEN insufficient_privilege THEN
            RAISE NOTICE 'PASS: svc_api cannot insert into ops.dq_report';
            RETURN;
    END;
    RAISE EXCEPTION 'svc_api unexpectedly inserted into ops.dq_report';
END
$$;

RESET ROLE;

-- svc_mlflow dan svc_prefect tidak boleh membaca ops.
SET LOCAL ROLE svc_mlflow;
DO $$
BEGIN
    BEGIN
        PERFORM 1 FROM ops.pipeline_runs LIMIT 1;
    EXCEPTION
        WHEN insufficient_privilege THEN
            RAISE NOTICE 'PASS: svc_mlflow cannot read ops.pipeline_runs';
            RETURN;
    END;
    RAISE EXCEPTION 'svc_mlflow unexpectedly read ops.pipeline_runs';
END
$$;
RESET ROLE;

SET LOCAL ROLE svc_prefect;
DO $$
BEGIN
    BEGIN
        PERFORM 1 FROM ops.dq_report LIMIT 1;
    EXCEPTION
        WHEN insufficient_privilege THEN
            RAISE NOTICE 'PASS: svc_prefect cannot read ops.dq_report';
            RETURN;
    END;
    RAISE EXCEPTION 'svc_prefect unexpectedly read ops.dq_report';
END
$$;
RESET ROLE;

ROLLBACK;
