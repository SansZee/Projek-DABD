\set ON_ERROR_STOP on
-- Transactional ACL and idempotency checks for 007_alert_timeline.sql.

BEGIN;

DO $$
DECLARE
    table_owner TEXT;
BEGIN
    SELECT pg_get_userbyid(c.relowner)
    INTO table_owner
    FROM pg_class AS c
    WHERE c.oid = 'ops.alerts'::regclass;

    IF table_owner IN (
        'svc_alert_receiver', 'svc_etl', 'svc_api', 'svc_monitor', 'svc_retention'
    ) THEN
        RAISE EXCEPTION 'ops.alerts must be owned by the migration/bootstrap role';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM pg_class AS c
        CROSS JOIN LATERAL aclexplode(
            COALESCE(c.relacl, acldefault('r', c.relowner))
        ) AS privilege
        WHERE c.oid = 'ops.alerts'::regclass
          AND privilege.grantee = 0
    ) THEN
        RAISE EXCEPTION 'PUBLIC unexpectedly has privileges on ops.alerts';
    END IF;
END
$$;

SET LOCAL ROLE svc_alert_receiver;
INSERT INTO ops.alerts
    (fingerprint, alertname, status, severity, starts_at, labels, annotations)
VALUES
    (
        'd6-acl-test',
        'D6AclTest',
        'firing',
        'warning',
        '2026-12-13 00:00:00+00',
        '{"alertname":"D6AclTest"}',
        '{}'
    )
ON CONFLICT (fingerprint, status, starts_at) DO NOTHING;

DO $$
BEGIN
    BEGIN
        PERFORM annotations FROM ops.alerts WHERE fingerprint = 'd6-acl-test';
        RAISE EXCEPTION 'svc_alert_receiver unexpectedly SELECTed alert content';
    EXCEPTION
        WHEN insufficient_privilege THEN
            RAISE NOTICE 'PASS: receiver cannot SELECT alert content';
    END;

    BEGIN
        UPDATE ops.alerts SET severity = 'critical'
        WHERE fingerprint = 'd6-acl-test';
        RAISE EXCEPTION 'svc_alert_receiver unexpectedly UPDATEd ops.alerts';
    EXCEPTION
        WHEN insufficient_privilege THEN
            RAISE NOTICE 'PASS: receiver cannot UPDATE ops.alerts';
    END;

    BEGIN
        DELETE FROM ops.alerts WHERE fingerprint = 'd6-acl-test';
        RAISE EXCEPTION 'svc_alert_receiver unexpectedly DELETEd ops.alerts';
    EXCEPTION
        WHEN insufficient_privilege THEN
            RAISE NOTICE 'PASS: receiver cannot DELETE ops.alerts';
    END;
END
$$;
RESET ROLE;

INSERT INTO ops.alerts
    (fingerprint, alertname, status, severity, starts_at, labels, annotations)
VALUES
    (
        'd6-acl-test',
        'D6AclTest',
        'firing',
        'warning',
        '2026-12-13 00:00:00+00',
        '{"alertname":"D6AclTest"}',
        '{}'
    )
ON CONFLICT (fingerprint, status, starts_at) DO NOTHING;

DO $$
BEGIN
    IF (
        SELECT count(*)
        FROM ops.alerts
        WHERE fingerprint = 'd6-acl-test'
          AND status = 'firing'
          AND starts_at = '2026-12-13 00:00:00+00'
    ) <> 1 THEN
        RAISE EXCEPTION 'Alert lifecycle event deduplication failed';
    END IF;
END
$$;

ROLLBACK;
