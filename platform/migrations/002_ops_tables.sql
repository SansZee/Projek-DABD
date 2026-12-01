-- 002 — Ops tables: pipeline_runs + dq_report (owner: Kayla).
-- Apply AFTER 001_d1_marts_roles.sql (roles svc_etl/svc_api must exist).
-- Passwords are configured out-of-band; this file stores none.
--
-- Cocok dengan kolom yang ditulis `traffic_platform.ops.record_run` dan
-- `traffic_platform.dq` (dq_report long format: satu baris per aturan + __dataset__).

BEGIN;

CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
    run_id TEXT PRIMARY KEY CHECK (btrim(run_id) <> ''),
    flow TEXT NOT NULL CHECK (btrim(flow) <> ''),
    status TEXT NOT NULL CHECK (status IN ('running', 'success', 'failed')),
    started_at TIMESTAMPTZ NOT NULL,
    ended_at TIMESTAMPTZ,
    rows_in BIGINT NOT NULL DEFAULT 0 CHECK (rows_in >= 0),
    rows_out BIGINT NOT NULL DEFAULT 0 CHECK (rows_out >= 0),
    error TEXT,
    git_commit TEXT,
    inputs JSONB NOT NULL DEFAULT '[]'::jsonb,
    outputs JSONB NOT NULL DEFAULT '[]'::jsonb,
    params JSONB NOT NULL DEFAULT '{}'::jsonb
    -- Tidak ada CHECK ended_at >= started_at: jam dinding (NTP) bisa mundur;
    -- durasi harus dihitung dengan max(ended-started, 0) di sisi pembaca.
);

CREATE TABLE IF NOT EXISTS ops.dq_report (
    run_id TEXT NOT NULL CHECK (btrim(run_id) <> ''),
    checked_at TIMESTAMPTZ NOT NULL,
    dataset TEXT NOT NULL CHECK (btrim(dataset) <> ''),
    rule TEXT NOT NULL CHECK (btrim(rule) <> ''),
    severity TEXT NOT NULL CHECK (severity IN ('error', 'warn')),
    total BIGINT NOT NULL CHECK (total >= 0),
    failed BIGINT NOT NULL CHECK (failed >= 0 AND failed <= total),
    ratio DOUBLE PRECISION NOT NULL CHECK (ratio >= 0 AND ratio <= 1),
    error_ratio DOUBLE PRECISION NOT NULL CHECK (error_ratio >= 0 AND error_ratio <= 1),
    all_ratio DOUBLE PRECISION NOT NULL CHECK (all_ratio >= 0 AND all_ratio <= 1),
    status TEXT NOT NULL CHECK (status IN ('pass', 'fail', 'degraded', 'blocked')),
    threshold_degraded DOUBLE PRECISION NOT NULL
        CHECK (threshold_degraded >= 0 AND threshold_degraded <= 1),
    threshold_block DOUBLE PRECISION NOT NULL
        CHECK (threshold_block >= 0 AND threshold_block <= 1),
    note TEXT,
    CONSTRAINT dq_report_pkey PRIMARY KEY (run_id, dataset, rule)
);

CREATE INDEX IF NOT EXISTS pipeline_runs_started_idx
    ON ops.pipeline_runs (started_at DESC);
CREATE INDEX IF NOT EXISTS pipeline_runs_flow_idx
    ON ops.pipeline_runs (flow, started_at DESC);
CREATE INDEX IF NOT EXISTS dq_report_dataset_time_idx
    ON ops.dq_report (dataset, checked_at DESC);
CREATE INDEX IF NOT EXISTS dq_report_status_idx
    ON ops.dq_report (status, checked_at DESC);

GRANT USAGE ON SCHEMA ops TO svc_etl, svc_api;
GRANT SELECT, INSERT, UPDATE ON ops.pipeline_runs, ops.dq_report TO svc_etl;
GRANT SELECT ON ops.pipeline_runs, ops.dq_report TO svc_api;

DO $$
BEGIN
    EXECUTE format(
        'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA ops '
        'GRANT SELECT, INSERT, UPDATE ON TABLES TO svc_etl',
        current_user
    );
    EXECUTE format(
        'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA ops '
        'GRANT SELECT ON TABLES TO svc_api',
        current_user
    );
END
$$;

COMMIT;
