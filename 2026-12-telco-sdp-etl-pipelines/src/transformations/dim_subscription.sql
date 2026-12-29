CREATE OR REFRESH STREAMING TABLE dim_subscription;

CREATE FLOW dim_subscription_cdc AS AUTO CDC INTO dim_subscription
FROM stream(telco_sdp_bronze.crm_subscription_changes)
KEYS (subscription_id)
SEQUENCE BY STRUCT(effective_ts, change_seq)
COLUMNS * EXCEPT (operation)
STORED AS SCD TYPE 2
TRACK HISTORY ON customer_account_id, msisdn, imsi, iccid, product_offering_id, status;
