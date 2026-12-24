-- Bronze: ingest raw orders JSON as-is incrementaly ------------------------


CREATE OR REFRESH STREAMING TABLE bronze.orders
    COMMENT "Raw orders JSON ingested incrementally"
    TBLPROPERTIES ("quality" = "bronze")
AS
SELECT
    *,
    current_timestamp() AS processing_time,
    _metadata.file_name AS source_file
FROM STREAM
    read_files(
        "${source}/orders",
        format => "JSON"
    );


-- Silver: clean up types, select needed columns ---------------------------


CREATE OR REFRESH STREAMING TABLE silver.orders_cleansed
(
    -- WARN: notifications should be 'Y' or 'N'
    CONSTRAINT valid_notifications EXPECT (notifications IN ('Y', 'N')),

    -- DROP ROW: orders before the cutoff date are not valid
    CONSTRAINT valid_date EXPECT (order_timestamp > "2021-12-26") ON VIOLATION DROP ROW,

    -- FAIL UPDATE: an order without a customer must never exist
    -- (there are no failing rows in this dataset)
    CONSTRAINT valid_id EXPECT (customer_id IS NOT NULL) ON VIOLATION FAIL UPDATE
)
    COMMENT "Orders with a proper timestamp type and data quality checks"
    TBLPROPERTIES ("quality" = "silver")
AS
SELECT
    order_id,
    timestamp(order_timestamp) AS order_timestamp,  -- epoch seconds -> TIMESTAMP
    customer_id,
    notifications
FROM STREAM
    bronze.orders;


-- Gold: materialize a view for orders per day


CREATE OR REFRESH MATERIALIZED VIEW gold.orders_by_date
    COMMENT "Number of orders per day"
    TBLPROPERTIES ("quality" = "gold")
AS
SELECT
    date(order_timestamp) AS order_date,
    count(*) AS total_daily_orders
FROM
    silver.orders_cleansed
GROUP BY
    date(order_timestamp);

