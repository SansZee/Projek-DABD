-- D3: API audit log with narrowly scoped service-role access.
-- Apply after 001-004 as the database bootstrap/migration owner.

BEGIN;

CREATE TABLE ops.api_audit (
    audit_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    ts TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    actor TEXT NOT NULL CHECK (btrim(actor) <> ''),
    actor_role TEXT NOT NULL
        CHECK (actor_role IN ('anonymous', 'viewer', 'operator', 'admin')),
    method TEXT NOT NULL CHECK (method ~ '^[A-Z]{1,16}$'),
    path TEXT NOT NULL CHECK (path LIKE '/api/v1/%'),
    status_code SMALLINT NOT NULL CHECK (status_code BETWEEN 100 AND 599),
    request_id UUID NOT NULL UNIQUE,
    detail JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX api_audit_ts_idx
    ON ops.api_audit (ts DESC, audit_id DESC);

GRANT USAGE ON SCHEMA ops TO svc_api, svc_retention;
REVOKE ALL ON TABLE ops.api_audit
    FROM PUBLIC, svc_etl, svc_api, svc_retention, svc_mlflow, svc_prefect;

GRANT SELECT, INSERT ON TABLE ops.api_audit TO svc_api;
GRANT SELECT, DELETE ON TABLE ops.api_audit TO svc_retention;

COMMIT;
