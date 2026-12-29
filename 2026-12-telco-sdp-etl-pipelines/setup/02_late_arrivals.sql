-- Run after the first pipeline update, then run the pipeline again (not a full refresh).
--   USE CATALOG <your_catalog>;

-- A roaming CDR for 28 June that lands after the 1 July price change was loaded.
INSERT INTO telco_sdp_bronze.mediation_cdrs VALUES
('R7','966500000003','IMSI-C','C2','VOICE',TIMESTAMP'2026-06-28 22:00:00',120,NULL,'TAP');

-- Order milestones that arrive after the order was already marked completed.
INSERT INTO telco_sdp_bronze.product_order_events VALUES
('O1','CA1','PO1','acknowledged',TIMESTAMP'2026-03-01 09:00:00'),
('O1','CA1','PO1','inProgress',  TIMESTAMP'2026-03-02 09:00:00');
