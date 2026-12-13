\set ON_ERROR_STOP on
-- Transactional ACL, insert and retention checks for 005_api_audit.sql.

BEGIN;

DO $$
DECLARE
    table_owner TEXT;
BEGIN
    SELECT pg_get_userbyid(c.relowner)
    INTO table_owner
    FROM pg_class AS c
    WHERE c.oid = 'ops.api_audit'::regclass;

    IF table_owner IN (
        'svc_api', 'svc_etl', 'svc_retention', 'svc_mlflow', 'svc_prefect'
    ) THEN
        RAISE EXCEPTION 'api_audit must be owned by the migration/bootstrap role';
    END IF;

    IF NOT has_table_privilege('svc_api', 'ops.api_audit', 'SELECT')
       OR NOT has_table_privilege('svc_api', 'ops.api_audit', 'INSERT')
       OR has_table_privilege('svc_api', 'ops.api_audit', 'UPDATE')
       OR has_table_privilege('svc_api', 'ops.api_audit', 'DELETE')
       OR has_table_privilege('svc_api', 'ops.api_audit', 'TRUNCATE') THEN
        RAISE EXCEPTION 'svc_api must have only SELECT and INSERT on api_audit';
    END IF;

    IF NOT has_table_privilege('svc_retention', 'ops.api_audit', 'SELECT')
       OR NOT has_table_privilege('svc_retention', 'ops.api_audit', 'DELETE')
       OR has_table_privilege('svc_retention', 'ops.api_audit', 'INSERT')
       OR has_table_privilege('svc_retention', 'ops.api_audit', 'UPDATE')
       OR has_table_privilege('svc_retention', 'ops.api_audit', 'TRUNCATE') THEN
        RAISE EXCEPTION 'svc_retention must have only SELECT and DELETE on api_audit';
    END IF;

    IF has_table_privilege('svc_etl', 'ops.api_audit', 'SELECT')
       OR has_table_privilege('svc_etl', 'ops.api_audit', 'INSERT')
       OR has_table_privilege('svc_etl', 'ops.api_audit', 'UPDATE')
       OR has_table_privilege('svc_etl', 'ops.api_audit', 'DELETE') THEN
        RAISE EXCEPTION 'svc_etl unexpectedly has access to api_audit';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM pg_class AS c
        CROSS JOIN LATERAL aclexplode(
            COALESCE(c.relacl, acldefault('r', c.relowner))
        ) AS privilege
        WHERE c.oid = 'ops.api_audit'::regclass
          AND privilege.grantee = 0
    ) THEN
        RAISE EXCEPTION 'PUBLIC unexpectedly has privileges on api_audit';
    END IF;
END
$$;

INSERT INTO ops.api_audit
    (actor, actor_role, method, path, status_code, request_id, ts)
VALUES
    (
        '__d3_audit_retention_test__',
        'viewer',
        'GET',
        '/api/v1/traffic',
        200,
        'f50f21d0-6a50-4a2d-aac7-78fdf74ee4ab',
        now() - INTERVAL '366 days'
    );

SET LOCAL ROLE svc_api;
INSERT INTO ops.api_audit
    (actor, actor_role, method, path, status_code, request_id)
VALUES
    (
        'api-test',
        'anonymous',
        'GET',
        '/api/v1/traffic',
        401,
        'e16c1f3a-6c8b-479c-895a-4f3ecc9de263'
    );

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM ops.api_audit
        WHERE request_id = 'e16c1f3a-6c8b-479c-895a-4f3ecc9de263'
          AND detail = '{}'::jsonb
    ) THEN
        RAISE EXCEPTION 'svc_api could not read its audit row';
    END IF;

    BEGIN
        UPDATE ops.api_audit
        SET actor = 'changed'
        WHERE actor = 'api-test';
        RAISE EXCEPTION 'svc_api unexpectedly updated an audit row';
    EXCEPTION
        WHEN insufficient_privilege THEN
            RAISE NOTICE 'PASS: svc_api cannot UPDATE api_audit';
    END;

    BEGIN
        DELETE FROM ops.api_audit WHERE actor = 'api-test';
        RAISE EXCEPTION 'svc_api unexpectedly deleted an audit row';
    EXCEPTION
        WHEN insufficient_privilege THEN
            RAISE NOTICE 'PASS: svc_api cannot DELETE api_audit';
    END;
END
$$;
RESET ROLE;

SET LOCAL ROLE svc_retention;
DO $$
DECLARE
    deleted_rows INTEGER;
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM ops.api_audit
        WHERE actor = '__d3_audit_retention_test__'
    ) THEN
        RAISE EXCEPTION 'svc_retention could not read api_audit';
    END IF;

    DELETE FROM ops.api_audit
    WHERE actor = '__d3_audit_retention_test__'
      AND ts < now() - INTERVAL '365 days';
    GET DIAGNOSTICS deleted_rows = ROW_COUNT;
    IF deleted_rows <> 1 THEN
        RAISE EXCEPTION 'Expected svc_retention to delete one expired audit row';
    END IF;

    BEGIN
        INSERT INTO ops.api_audit
            (actor, actor_role, method, path, status_code, request_id)
        VALUES
            ('retention-test', 'viewer', 'GET', '/api/v1/traffic', 200,
             'e16c1f3a-6c8b-479c-895a-4f3ecc9de264');
        RAISE EXCEPTION 'svc_retention unexpectedly inserted an audit row';
    EXCEPTION
        WHEN insufficient_privilege THEN
            RAISE NOTICE 'PASS: svc_retention cannot INSERT api_audit';
    END;
END
$$;
RESET ROLE;

ROLLBACK;
