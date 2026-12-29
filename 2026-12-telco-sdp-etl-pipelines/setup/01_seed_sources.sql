-- Synthetic source data for the companion pipeline. Run in your target catalog:
--   USE CATALOG <your_catalog>;
-- Every value here is made up. MSISDNs, IMSIs and ICCIDs are placeholders.

CREATE SCHEMA IF NOT EXISTS telco_sdp_bronze;

CREATE OR REPLACE TABLE telco_sdp_bronze.crm_subscription_changes (subscription_id STRING, customer_account_id STRING, msisdn STRING, imsi STRING, iccid STRING, product_offering_id STRING, status STRING, effective_ts TIMESTAMP, change_seq INT, last_activity_ts TIMESTAMP, operation STRING);
INSERT INTO telco_sdp_bronze.crm_subscription_changes VALUES
('S1','CA1','966500000001','IMSI-A','ICCID-A1','PO1','ACTIVE',     TIMESTAMP'2026-01-01 00:00:00',1,TIMESTAMP'2026-01-01 00:00:00','UPSERT'),
('S1','CA1','966500000001','IMSI-A','ICCID-A1','PO1','ACTIVE',     TIMESTAMP'2026-02-01 00:00:00',2,TIMESTAMP'2026-02-01 09:00:00','UPSERT'),
('S1','CA1','966500000001','IMSI-A','ICCID-A2','PO1','ACTIVE',     TIMESTAMP'2026-03-01 00:00:00',3,TIMESTAMP'2026-03-01 00:00:00','UPSERT'),
('S1','CA1','966500000001','IMSI-A','ICCID-A2','PO1','TERMINATED', TIMESTAMP'2026-05-01 00:00:00',4,TIMESTAMP'2026-05-01 00:00:00','UPSERT'),
('S2','CA2','966500000001','IMSI-B','ICCID-B1','PO2','ACTIVE',     TIMESTAMP'2026-08-01 00:00:00',1,TIMESTAMP'2026-08-01 00:00:00','UPSERT'),
('S3','CA3','966500000003','IMSI-C','ICCID-C1','PO1','ACTIVE',     TIMESTAMP'2026-01-01 00:00:00',1,TIMESTAMP'2026-01-01 00:00:00','UPSERT'),
('S3','CA3','966500000003','IMSI-C','ICCID-C1','PO1','ACTIVE',     TIMESTAMP'2026-01-01 00:00:00',2,TIMESTAMP'2026-01-01 00:00:00','UPSERT');
CREATE OR REPLACE TABLE telco_sdp_bronze.catalog_price_changes (product_offering_id STRING, offering_name STRING, voice_rate_per_min DECIMAL(10,4), data_rate_per_mb DECIMAL(10,4), effective_from TIMESTAMP, edited_at TIMESTAMP);
INSERT INTO telco_sdp_bronze.catalog_price_changes VALUES
('PO1','Postpaid 50',0.50,0.010,TIMESTAMP'2026-01-01 00:00:00',TIMESTAMP'2025-12-15 00:00:00'),
('PO1','Postpaid 50',0.40,0.008,TIMESTAMP'2026-07-01 00:00:00',TIMESTAMP'2026-06-10 00:00:00'),
('PO2','Prepaid Flex',0.30,0.020,TIMESTAMP'2026-01-01 00:00:00',TIMESTAMP'2025-12-15 00:00:00');
CREATE OR REPLACE TABLE telco_sdp_bronze.mediation_cdrs (record_id STRING, msisdn STRING, imsi STRING, cell_id STRING, usage_type STRING, event_ts TIMESTAMP, duration_sec INT, volume_mb DECIMAL(12,3), source_system STRING) TBLPROPERTIES (delta.enableRowTracking = true);
INSERT INTO telco_sdp_bronze.mediation_cdrs VALUES
('R1','966500000001','IMSI-A','C1','VOICE',TIMESTAMP'2026-04-15 10:00:00',120,NULL,'MSC'),
('R2','966500000001','IMSI-B','C1','VOICE',TIMESTAMP'2026-09-01 10:00:00',60,NULL,'MSC'),
('R2','966500000001','IMSI-B','C1','VOICE',TIMESTAMP'2026-09-01 10:00:00',60,NULL,'MSC'),
('R3','966500000003','IMSI-C','C2','DATA', TIMESTAMP'2026-07-02 08:00:00',0,500.000,'PGW'),
('R4','966500000003','IMSI-C','C2','VOICE',TIMESTAMP'2026-07-03 08:00:00',-5,NULL,'MSC'),
(NULL,'966500000003','IMSI-C','C2','VOICE',TIMESTAMP'2026-07-03 09:00:00',30,NULL,'MSC'),
('R5','966500000003',NULL,'C2','VOICE',TIMESTAMP'2026-07-04 09:00:00',60,NULL,'MSC'),
('R6','966500000009','IMSI-Z','C9','VOICE',TIMESTAMP'2026-07-05 09:00:00',60,NULL,'TAP');
CREATE OR REPLACE TABLE telco_sdp_bronze.product_order_events (order_id STRING, customer_account_id STRING, product_offering_id STRING, state STRING, event_ts TIMESTAMP) TBLPROPERTIES (delta.enableRowTracking = true);
INSERT INTO telco_sdp_bronze.product_order_events VALUES
('O1','CA1','PO1','completed',TIMESTAMP'2026-03-03 12:00:00');
