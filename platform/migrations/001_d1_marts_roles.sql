-- DRAFT D1 migration. Review open decisions in this directory's README first.
-- Apply as the PostgreSQL bootstrap administrator. Service passwords are not
-- stored in this file and must be configured separately through a secret store.

BEGIN;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'svc_etl') THEN
        CREATE ROLE svc_etl LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS NOINHERIT;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'svc_api') THEN
        CREATE ROLE svc_api LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS NOINHERIT;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'svc_mlflow') THEN
        CREATE ROLE svc_mlflow LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS NOINHERIT;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'svc_prefect') THEN
        CREATE ROLE svc_prefect LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS NOINHERIT;
    END IF;

    IF EXISTS (
        SELECT 1
        FROM pg_roles
        WHERE rolname IN ('svc_etl', 'svc_api', 'svc_mlflow', 'svc_prefect')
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
        RAISE EXCEPTION 'D1 service roles have unexpected login or elevated attributes';
    END IF;
END
$$;

DO $$
BEGIN
    EXECUTE format(
        'GRANT CONNECT ON DATABASE %I TO svc_etl, svc_api, svc_mlflow, svc_prefect',
        current_database()
    );
END
$$;

CREATE SCHEMA IF NOT EXISTS mart;
CREATE SCHEMA IF NOT EXISTS mlflow AUTHORIZATION svc_mlflow;
CREATE SCHEMA IF NOT EXISTS prefect AUTHORIZATION svc_prefect;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_namespace AS n
        JOIN pg_roles AS r ON r.oid = n.nspowner
        WHERE n.nspname = 'mlflow'
          AND r.rolname = 'svc_mlflow'
    ) THEN
        RAISE EXCEPTION 'Existing schema mlflow is not owned by svc_mlflow; review before migration';
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM pg_namespace AS n
        JOIN pg_roles AS r ON r.oid = n.nspowner
        WHERE n.nspname = 'prefect'
          AND r.rolname = 'svc_prefect'
    ) THEN
        RAISE EXCEPTION 'Existing schema prefect is not owned by svc_prefect; review before migration';
    END IF;
END
$$;

CREATE TABLE IF NOT EXISTS mart.mart_traffic_hourly (
    camera_id TEXT NOT NULL CHECK (btrim(camera_id) <> ''),
    hour_start TIMESTAMPTZ NOT NULL,
    vehicle_count BIGINT NOT NULL CHECK (vehicle_count >= 0),
    CONSTRAINT mart_traffic_hourly_pkey PRIMARY KEY (camera_id, hour_start)
);

CREATE TABLE IF NOT EXISTS mart.mart_violation_hourly (
    camera_id TEXT NOT NULL CHECK (btrim(camera_id) <> ''),
    hour_start TIMESTAMPTZ NOT NULL,
    rule TEXT NOT NULL CHECK (btrim(rule) <> ''),
    kind TEXT NOT NULL CHECK (btrim(kind) <> ''),
    count BIGINT NOT NULL CHECK (count >= 0),
    CONSTRAINT mart_violation_hourly_pkey
        PRIMARY KEY (camera_id, hour_start, rule, kind)
);

CREATE TABLE IF NOT EXISTS mart.mart_camera_daily (
    camera_id TEXT NOT NULL CHECK (btrim(camera_id) <> ''),
    date DATE NOT NULL,
    vehicles BIGINT NOT NULL CHECK (vehicles >= 0),
    violations BIGINT NOT NULL CHECK (violations >= 0),
    violation_rate NUMERIC(12, 6) CHECK (violation_rate IS NULL OR violation_rate >= 0),
    CONSTRAINT mart_camera_daily_pkey PRIMARY KEY (camera_id, date)
);

CREATE TABLE IF NOT EXISTS mart.mart_predictions (
    camera_id TEXT NOT NULL CHECK (btrim(camera_id) <> ''),
    hour_start TIMESTAMPTZ NOT NULL,
    model_version TEXT NOT NULL CHECK (btrim(model_version) <> ''),
    predicted_count NUMERIC(18, 6) NOT NULL CHECK (predicted_count >= 0),
    predicted_at TIMESTAMPTZ NOT NULL,
    CONSTRAINT mart_predictions_pkey
        PRIMARY KEY (camera_id, hour_start, model_version)
);

CREATE TABLE IF NOT EXISTS mart.mart_freshness (
    dataset TEXT PRIMARY KEY CHECK (btrim(dataset) <> ''),
    max_event_ts TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

GRANT USAGE ON SCHEMA mart TO svc_etl, svc_api;
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA mart TO svc_etl;
GRANT SELECT ON ALL TABLES IN SCHEMA mart TO svc_api;

DO $$
BEGIN
    EXECUTE format(
        'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA mart '
        'GRANT SELECT, INSERT, UPDATE ON TABLES TO svc_etl',
        current_user
    );
    EXECUTE format(
        'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA mart '
        'GRANT SELECT ON TABLES TO svc_api',
        current_user
    );
END
$$;

COMMIT;
