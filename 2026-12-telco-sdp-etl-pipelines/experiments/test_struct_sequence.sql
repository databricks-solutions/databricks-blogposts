CREATE OR REFRESH STREAMING TABLE test_dim_subscription_struct;

CREATE FLOW test_struct_cdc AS AUTO CDC INTO test_dim_subscription_struct
FROM stream(bronze.crm_subscription_changes)
KEYS (subscription_id)
SEQUENCE BY STRUCT(effective_ts, change_seq)
COLUMNS * EXCEPT (operation)
STORED AS SCD TYPE 2;
