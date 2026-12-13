-- D6: append-only timeline for Alertmanager lifecycle events.
-- Configure the service role password out-of-band; no credentials belong here.

BEGIN;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_roles WHERE rolname = 'svc_alert_receiver'
    ) THEN
        CREATE ROLE svc_alert_receiver
            LOGIN
            NOSUPERUSER
            NOCREATEDB
            NOCREATEROLE
            NOREPLICATION
            NOBYPASSRLS
            NOINHERIT;
    END IF;
END
$$;

ALTER ROLE svc_alert_receiver
    WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS NOINHERIT;

DO $$
BEGIN
    EXECUTE format(
        'GRANT CONNECT ON DATABASE %I TO svc_alert_receiver',
        current_database()
    );
END
$$;

CREATE TABLE IF NOT EXISTS ops.alerts (
    event_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    fingerprint TEXT NOT NULL CHECK (btrim(fingerprint) <> ''),
    alertname TEXT NOT NULL CHECK (btrim(alertname) <> ''),
    status TEXT NOT NULL CHECK (status IN ('firing', 'resolved')),
    severity TEXT NOT NULL CHECK (btrim(severity) <> ''),
    starts_at TIMESTAMPTZ NOT NULL,
    ends_at TIMESTAMPTZ,
    received_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    labels JSONB NOT NULL DEFAULT '{}'::jsonb,
    annotations JSONB NOT NULL DEFAULT '{}'::jsonb,
    CONSTRAINT alerts_lifecycle_event_unique
        UNIQUE (fingerprint, status, starts_at),
    CONSTRAINT alerts_ends_after_start
        CHECK (ends_at IS NULL OR ends_at >= starts_at)
);

CREATE INDEX IF NOT EXISTS alerts_received_idx
    ON ops.alerts (received_at DESC);
CREATE INDEX IF NOT EXISTS alerts_fingerprint_idx
    ON ops.alerts (fingerprint, starts_at DESC);

REVOKE ALL ON SCHEMA ops FROM svc_alert_receiver;
GRANT USAGE ON SCHEMA ops TO svc_alert_receiver;
REVOKE ALL ON ops.alerts
    FROM PUBLIC, svc_etl, svc_api, svc_monitor, svc_retention, svc_alert_receiver;
GRANT INSERT ON ops.alerts TO svc_alert_receiver;
GRANT SELECT (fingerprint, status, starts_at) ON ops.alerts TO svc_alert_receiver;

DO $$
BEGIN
    IF NOT has_database_privilege('svc_alert_receiver', current_database(), 'CONNECT')
       OR NOT has_schema_privilege('svc_alert_receiver', 'ops', 'USAGE')
       OR NOT has_table_privilege('svc_alert_receiver', 'ops.alerts', 'INSERT')
       OR has_table_privilege('svc_alert_receiver', 'ops.alerts', 'SELECT')
       OR NOT has_column_privilege(
           'svc_alert_receiver', 'ops.alerts', 'fingerprint', 'SELECT'
       )
       OR NOT has_column_privilege(
           'svc_alert_receiver', 'ops.alerts', 'status', 'SELECT'
       )
       OR NOT has_column_privilege(
           'svc_alert_receiver', 'ops.alerts', 'starts_at', 'SELECT'
       )
       OR has_column_privilege(
           'svc_alert_receiver', 'ops.alerts', 'annotations', 'SELECT'
       )
       OR has_table_privilege('svc_alert_receiver', 'ops.alerts', 'UPDATE')
       OR has_table_privilege('svc_alert_receiver', 'ops.alerts', 'DELETE')
       OR has_table_privilege('svc_etl', 'ops.alerts', 'INSERT')
       OR has_table_privilege('svc_api', 'ops.alerts', 'SELECT')
       OR has_table_privilege('svc_monitor', 'ops.alerts', 'SELECT')
       OR has_table_privilege('svc_retention', 'ops.alerts', 'DELETE') THEN
        RAISE EXCEPTION 'Unexpected privileges on ops.alerts';
    END IF;
END
$$;

COMMIT;
