-- Bronze: ingest raw JSON as-is incrementally -----------------------------


CREATE OR REFRESH STREAMING TABLE bronze.status
    COMMENT "Raw orders JSON ingested incrementally"
    TBLPROPERTIES (
        "quality" = "bronze",
        "pipelines.reset.allowed" = false  -- prevent full table refresh
    )
AS
SELECT
    *,
    current_timestamp() AS processing_time,
    _metadata.file_name AS source_file
FROM STREAM
    read_files(
        "${source}/status",
        format => "JSON"
    );


-- Silver: silver status with two expectations -----------------------------


CREATE OR REFRESH STREAMING TABLE silver.status_cleansed
(
    -- Drop rows if order_status_timestamp is not valid
    CONSTRAINT valid_timestamp
    EXPECT (order_status_timestamp > "2021-12-26")
    ON VIOLATION DROP ROW,  

    -- Warn if order_status is not in the following list
    CONSTRAINT valid_order_status
    EXPECT (
        order_status IN (
            'on the way',
            'canceled',
            'return canceled',
            'delivered',
            'return processed',
            'placed',
            'preparing'
        )
    )
)
    COMMENT "Order with each status and timestamp"
    TBLPROPERTIES ("quality" = "silver")
AS
SELECT
    order_id,
    order_status,
    timestamp(status_timestamp) AS order_status_timestamp
FROM STREAM
    bronze.status;


-- Gold: join orders and statuses ------------------------------------------


CREATE OR REFRESH MATERIALIZED VIEW gold.full_order_info
    COMMENT "Orders joined with every status event"
    TBLPROPERTIES ("quality" = "gold")
AS
SELECT
    o.order_id,
    o.order_timestamp,
    o.customer_id,
    o.notifications,
    s.order_status,
    s.order_status_timestamp
FROM
    silver.orders_cleansed o
    INNER JOIN silver.status_cleansed s
        ON o.order_id = s.order_id;



-- Gold: cancelled orders --------------------------------------------------


CREATE OR REFRESH MATERIALIZED VIEW gold.cancelled_orders
    COMMENT "All cancelled orders"
    TBLPROPERTIES ("quality" = "gold")
AS
SELECT
    order_id,
    order_timestamp,
    order_status,
    order_status_timestamp,
    datediff(DAY, order_timestamp, order_status_timestamp) AS days_to_cancel  -- calculate days to cancel
FROM
    gold.full_order_info
WHERE
    order_status = 'canceled';



-- Gold: delivered orders -------------------------------------------------


CREATE OR REFRESH MATERIALIZED VIEW gold.delivered_orders
    COMMENT "All delivered orders"
    TBLPROPERTIES ("quality" = "gold")
AS
SELECT
    order_id,
    order_timestamp,
    order_status,
    order_status_timestamp,
    datediff(DAY, order_timestamp, order_status_timestamp) AS days_to_delivery  -- calculate days to deliver
FROM
    gold.full_order_info
WHERE
    order_status = 'delivered';

