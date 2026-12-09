-- Run after setup/02_late_arrivals.sql and the second pipeline update.
-- Replace <catalog>.<schema> with the pipeline's target.

-- 1. Subscription history: S1 has 3 versions (SIM swap on 1 Mar, terminated 1 May, last version open).
--    The 1 Feb activity-only change updates V1 in place. S2 reuses S1's MSISDN from 1 Aug.
--    __START_AT and __END_AT are struct<effective_ts, change_seq>; the effective_ts field is shown.
SELECT subscription_id, msisdn, iccid, status, change_seq, last_activity_ts,
       __START_AT.effective_ts AS start_ts, __END_AT.effective_ts AS end_ts
FROM <catalog>.<schema>.dim_subscription ORDER BY subscription_id, __START_AT;
-- expected:
-- S1 | ICCID-A1 | ACTIVE     | 2 | last_activity 2026-02-01 09:00 | 2026-01-01 | 2026-03-01
-- S1 | ICCID-A2 | ACTIVE     | 3 |                                | 2026-03-01 | 2026-05-01
-- S1 | ICCID-A2 | TERMINATED | 4 |                                | 2026-05-01 | NULL
-- S2 | ICCID-B1 | ACTIVE     | 1 |                                | 2026-08-01 | NULL
-- S3 | ICCID-C1 | ACTIVE     | 2 |                                | 2026-01-01 | NULL   (two changes share a timestamp: change_seq 2 wins, no tracked column changed, so one version)

-- 2. Rated usage. With the default rating_window_days (3650) every test CDR is inside the REPLACE WHERE window.
SELECT record_id, event_ts, subscription_id, product_offering_id, rated_amount
FROM <catalog>.<schema>.usage_rated ORDER BY record_id;
-- expected:
-- R1 | 2026-04-15 | S1   | PO1  | 1.00   (2 min at 0.50)
-- R2 | 2026-09-01 | S2   | PO2  | 0.30   (recycled number -> new subscription only; duplicate rated once)
-- R3 | 2026-07-02 | S3   | PO1  | 4.00   (500 MB at 0.008)
-- R5 | 2026-07-04 | S3   | PO1  | 0.40   (no IMSI: kept with a warning)
-- R6 | 2026-07-05 | NULL | NULL | NULL   (unknown number, kept for revenue assurance)
-- R7 | 2026-06-28 | S3   | PO1  | 1.00   (late TAP record, June tariff 0.50, not 0.80)
-- R4 (negative duration) and the NULL record_id row are dropped by expectations.

-- 3. Accumulating snapshot: all milestones present despite arriving after 'completed'.
SELECT * FROM <catalog>.<schema>.fact_product_order;
-- expected: O1 | CA1 | completed | 2026-03-01 09:00 | 2026-03-02 09:00 | 2026-03-03 12:00 | NULL

-- 4. Expectation counts from the event log.
SELECT timestamp, details:flow_progress:data_quality:expectations AS expectations
FROM event_log(TABLE(<catalog>.<schema>.fact_usage))
WHERE event_type = 'flow_progress' AND details:flow_progress:data_quality IS NOT NULL
ORDER BY timestamp DESC;
