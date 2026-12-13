\set ON_ERROR_STOP on

-- Run monthly as svc_retention. Retention cutoffs follow Asia/Jakarta.
-- mart_freshness is a latest-state table and is intentionally not cleaned.
BEGIN;
SET LOCAL TIME ZONE 'Asia/Jakarta';

DELETE FROM mart.mart_traffic_hourly
WHERE hour_start < now() - INTERVAL '365 days';

DELETE FROM mart.mart_violation_hourly
WHERE hour_start < now() - INTERVAL '365 days';

DELETE FROM mart.mart_camera_daily
WHERE date < (now() AT TIME ZONE 'Asia/Jakarta')::date - 365;

DELETE FROM mart.mart_predictions
WHERE hour_start < now() - INTERVAL '180 days';

DELETE FROM ops.api_audit
WHERE ts < now() - INTERVAL '365 days';

COMMIT;
