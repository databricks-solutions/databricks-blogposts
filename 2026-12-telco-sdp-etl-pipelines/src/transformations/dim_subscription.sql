CREATE OR REFRESH STREAMING TABLE dim_subscription;

CREATE FLOW dim_subscription_cdc AS AUTO CDC INTO dim_subscription
FROM stream(bronze.crm_subscription_changes)
KEYS (subscription_id)
SEQUENCE BY effective_ts
COLUMNS * EXCEPT (operation)
STORED AS SCD TYPE 2
TRACK HISTORY ON customer_account_id, msisdn, imsi, iccid, product_offering_id, status;
