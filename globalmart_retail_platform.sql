-- Set database
USE DATABASE global_mart_db;

-- Use raw schema
USE SCHEMA raw;

-- JSON format
CREATE OR REPLACE FILE FORMAT ff_json
TYPE = JSON
STRIP_OUTER_ARRAY = TRUE;

-- ERP stage
CREATE OR REPLACE STAGE s3_erp_stage
URL = 's3://globalmart-data-lake-ujjawal/erp/'
STORAGE_INTEGRATION = s3_globalmart_int
FILE_FORMAT = (TYPE = PARQUET);

-- ERP orders raw table
CREATE OR REPLACE TABLE erp_orders_raw (

    order_id             VARCHAR,
    order_date           TIMESTAMP_NTZ,
    store_id             VARCHAR,
    store_city           VARCHAR,

    supplier_id          VARCHAR,
    supplier_name        VARCHAR,
    supplier_city        VARCHAR,

    product_sku          VARCHAR,
    category             VARCHAR,

    unit_cost            FLOAT,
    quantity_ordered     INTEGER,
    quantity_received    INTEGER,

    order_status         VARCHAR,
    expected_delivery    DATE,
    actual_delivery      DATE,

    warehouse_id         VARCHAR,
    lead_days            INTEGER,
    is_late              BOOLEAN,

    file_load_time       TIMESTAMP_NTZ,
    source_file_name     VARCHAR

);

-- ERP inventory raw table
CREATE OR REPLACE TABLE erp_inventory_raw (

    inventory_id         VARCHAR,
    store_id             VARCHAR,
    product_sku          VARCHAR,
    category             VARCHAR,

    stock_on_hand        INTEGER,
    reorder_level        INTEGER,
    safety_stock         INTEGER,

    last_restock_date    DATE,
    warehouse_id         VARCHAR,

    file_load_time       TIMESTAMP_NTZ,
    source_file_name     VARCHAR

);

-- Load ERP orders
COPY INTO erp_orders_raw
FROM (

    SELECT
        $1:order_id::VARCHAR,
        $1:order_date::TIMESTAMP_NTZ,
        $1:store_id::VARCHAR,
        $1:store_city::VARCHAR,

        $1:supplier_id::VARCHAR,
        $1:supplier_name::VARCHAR,
        $1:supplier_city::VARCHAR,

        $1:product_sku::VARCHAR,
        $1:category::VARCHAR,

        $1:unit_cost::FLOAT,
        $1:quantity_ordered::INTEGER,
        $1:quantity_received::INTEGER,

        $1:order_status::VARCHAR,
        $1:expected_delivery::DATE,
        $1:actual_delivery::DATE,

        $1:warehouse_id::VARCHAR,
        $1:lead_days::INTEGER,
        $1:is_late::BOOLEAN,

        CURRENT_TIMESTAMP(),
        METADATA$FILENAME

    FROM @s3_erp_stage

)
PATTERN = '.*erp_orders.*[.]parquet'
ON_ERROR = CONTINUE;

-- Load ERP inventory
COPY INTO erp_inventory_raw
FROM (

    SELECT
        $1:inventory_id::VARCHAR,
        $1:store_id::VARCHAR,
        $1:product_sku::VARCHAR,
        $1:category::VARCHAR,

        $1:stock_on_hand::INTEGER,
        $1:reorder_level::INTEGER,
        $1:safety_stock::INTEGER,

        $1:last_restock_date::DATE,
        $1:warehouse_id::VARCHAR,

        CURRENT_TIMESTAMP(),
        METADATA$FILENAME

    FROM @s3_erp_stage

)
PATTERN = '.*erp_inventory.*[.]parquet'
ON_ERROR = CONTINUE;

-- Check ERP raw
SELECT COUNT(*) FROM erp_orders_raw;
SELECT COUNT(*) FROM erp_inventory_raw;

-- Use staging schema
USE SCHEMA staging;

-- ERP silver table
CREATE OR REPLACE TABLE erp_orders_silver AS
SELECT
    order_id,
    order_date,
    store_id,
    store_city,

    supplier_id,
    supplier_name,
    supplier_city,

    product_sku,
    INITCAP(category) AS category,

    unit_cost,
    quantity_ordered,
    quantity_received,

    UPPER(order_status) AS order_status,
    expected_delivery,
    actual_delivery,

    warehouse_id,

    DATEDIFF(day, expected_delivery, actual_delivery) AS lead_days,

    IFF(
        actual_delivery > expected_delivery,
        TRUE,
        FALSE
    ) AS is_late,

    file_load_time,
    source_file_name

FROM global_mart_db.raw.erp_orders_raw;

-- Check ERP silver
SELECT COUNT(*) FROM erp_orders_silver;

-- Use raw schema
USE SCHEMA raw;

-- ERP stream
CREATE OR REPLACE STREAM erp_orders_stream
ON TABLE erp_orders_raw;

-- Test update
UPDATE erp_orders_raw
SET
    order_status = 'Delivered',
    actual_delivery = CURRENT_DATE()
WHERE order_id = 'ORD_000001';

-- Check stream
SELECT
    order_id,
    order_status,
    METADATA$ACTION,
    METADATA$ISUPDATE
FROM erp_orders_stream
WHERE order_id = 'ORD_000001';

-- Use staging schema
USE SCHEMA staging;

-- Merge ERP changes
MERGE INTO erp_orders_silver T
USING (

    SELECT *
    FROM global_mart_db.raw.erp_orders_stream
    WHERE METADATA$ACTION = 'INSERT'

) S
ON T.order_id = S.order_id

WHEN MATCHED THEN
UPDATE SET
    T.order_status      = UPPER(S.order_status),
    T.actual_delivery   = S.actual_delivery,
    T.lead_days         = DATEDIFF(day, S.expected_delivery, S.actual_delivery),
    T.is_late           = IFF(S.actual_delivery > S.expected_delivery, TRUE, FALSE),
    T.file_load_time    = CURRENT_TIMESTAMP()

WHEN NOT MATCHED THEN
INSERT (
    order_id,
    order_date,
    store_id,
    store_city,

    supplier_id,
    supplier_name,
    supplier_city,

    product_sku,
    category,

    unit_cost,
    quantity_ordered,
    quantity_received,

    order_status,
    expected_delivery,
    actual_delivery,

    warehouse_id,
    lead_days,
    is_late,

    file_load_time,
    source_file_name
)
VALUES (
    S.order_id,
    S.order_date,
    S.store_id,
    S.store_city,

    S.supplier_id,
    S.supplier_name,
    S.supplier_city,

    S.product_sku,
    INITCAP(S.category),

    S.unit_cost,
    S.quantity_ordered,
    S.quantity_received,

    UPPER(S.order_status),
    S.expected_delivery,
    S.actual_delivery,

    S.warehouse_id,
    DATEDIFF(day, S.expected_delivery, S.actual_delivery),
    IFF(S.actual_delivery > S.expected_delivery, TRUE, FALSE),

    CURRENT_TIMESTAMP(),
    S.source_file_name
);

-- Verify merge
SELECT
    order_id,
    order_status,
    actual_delivery,
    is_late
FROM erp_orders_silver
WHERE order_id = 'ORD_000001';

-- Use raw schema
USE SCHEMA raw;

-- IoT stage
CREATE OR REPLACE STAGE s3_iot_stage
URL = 's3://globalmart-data-lake-ujjawal/iot/'
STORAGE_INTEGRATION = s3_globalmart_int
FILE_FORMAT = ff_json;

-- Load IoT raw
CREATE OR REPLACE TABLE iot_events_raw AS
SELECT
    $1:event_id::VARCHAR       AS event_id,
    $1:event_type::VARCHAR     AS event_type,
    $1:store_id::VARCHAR       AS store_id,
    $1:timestamp::TIMESTAMP_NTZ AS event_ts,

    $1                         AS raw_payload,
    METADATA$FILENAME          AS source_file_name

FROM @s3_iot_stage (FILE_FORMAT => 'ff_json');

-- Sensor view
CREATE OR REPLACE VIEW v_iot_sensor_readings AS
SELECT
    e.event_id,
    e.store_id,
    e.event_ts,

    r.value:sensor::VARCHAR    AS sensor_name,
    r.value:value::FLOAT       AS sensor_value,
    r.value:unit::VARCHAR      AS sensor_unit,

    e.source_file_name

FROM iot_events_raw e,
LATERAL FLATTEN(input => e.raw_payload:readings) r;

-- Alert view
CREATE OR REPLACE VIEW v_iot_alerts AS
SELECT
    e.event_id,
    e.store_id,
    e.event_ts,

    a.value:alert_type::VARCHAR AS alert_type,
    a.value:severity::VARCHAR   AS severity,

    e.source_file_name

FROM iot_events_raw e,
LATERAL FLATTEN(input => e.raw_payload:alerts) a;

-- Check IoT
SELECT COUNT(*) FROM iot_events_raw;
SELECT COUNT(*) FROM v_iot_sensor_readings;
SELECT COUNT(*) FROM v_iot_alerts;

-- Clear old POS
TRUNCATE TABLE pos_transactions_raw;

-- Load POS files
COPY INTO pos_transactions_raw
FROM @s3_pos_stage
FILE_FORMAT = (
    TYPE = CSV
    SKIP_HEADER = 1
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
)
PATTERN = '.*pos_batch_(jan_apr|may_aug|sep_dec).*\.csv'
ON_ERROR = CONTINUE;

-- Check POS raw
SELECT COUNT(*) FROM pos_transactions_raw;

-- Use staging schema
USE SCHEMA staging;

-- POS silver table
CREATE OR REPLACE TABLE pos_transactions_silver AS
SELECT *
FROM global_mart_db.raw.pos_transactions_raw;

-- Check POS silver
SELECT COUNT(*) FROM pos_transactions_silver;

-- Use marts schema
USE SCHEMA marts;

-- Daily sales fact
CREATE OR REPLACE TABLE fct_daily_sales AS
SELECT
    transaction_date,
    store_id,
    category,

    COUNT(*)           AS total_transactions,
    SUM(quantity)      AS total_units,
    SUM(total_amount)  AS total_revenue,
    AVG(total_amount)  AS avg_basket_value

FROM global_mart_db.staging.pos_transactions_silver

GROUP BY
    transaction_date,
    store_id,
    category;

-- Check fact table
SELECT COUNT(*) FROM fct_daily_sales;

-- Store revenue MV
CREATE OR REPLACE MATERIALIZED VIEW mv_store_revenue_30d AS
SELECT
    store_id,
    SUM(total_revenue) AS revenue_30d
FROM fct_daily_sales
GROUP BY store_id;

-- Category revenue MV
CREATE OR REPLACE MATERIALIZED VIEW mv_category_by_region AS
SELECT
    category,
    SUM(total_revenue) AS total_revenue
FROM fct_daily_sales
GROUP BY category;

-- Final business report
SELECT
    p.store_id,
    p.category,

    SUM(p.total_revenue)                 AS pos_revenue,
    SUM(e.unit_cost * e.quantity_received) AS erp_cost,
    COUNT(DISTINCT i.event_id)           AS iot_alert_events

FROM global_mart_db.marts.fct_daily_sales p

LEFT JOIN global_mart_db.staging.erp_orders_silver e
ON p.store_id = e.store_id
AND p.category = e.category

LEFT JOIN global_mart_db.raw.v_iot_alerts i
ON p.store_id = i.store_id

GROUP BY
    p.store_id,
    p.category

ORDER BY pos_revenue DESC
LIMIT 20;