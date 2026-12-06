-- D1 follow-up: enforce the agreed 0..1 ratio for mart_camera_daily.
-- Apply after 001_d1_marts_roles.sql. Existing invalid values cause failure.

BEGIN;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conrelid = 'mart.mart_camera_daily'::regclass
          AND conname = 'mart_camera_daily_violation_rate_max_check'
    ) THEN
        ALTER TABLE mart.mart_camera_daily
            ADD CONSTRAINT mart_camera_daily_violation_rate_max_check
            CHECK (violation_rate IS NULL OR violation_rate <= 1)
            NOT VALID;
    END IF;
END
$$;

ALTER TABLE mart.mart_camera_daily
    VALIDATE CONSTRAINT mart_camera_daily_violation_rate_max_check;

COMMIT;
