CREATE OR REFRESH STREAMING TABLE dim_tariff;

CREATE FLOW dim_tariff_cdc AS AUTO CDC INTO dim_tariff
FROM stream(telco_sdp_bronze.catalog_price_changes)
KEYS (product_offering_id)
SEQUENCE BY effective_from
COLUMNS product_offering_id, offering_name, voice_rate_per_min, data_rate_per_mb
STORED AS SCD TYPE 2;
