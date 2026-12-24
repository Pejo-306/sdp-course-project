-- Event log: temporary view of events logged by orders and status pipelines
-- Run both queries in databricks SQL editor


CREATE OR REPLACE TEMPORARY VIEW dq_source_vw AS
SELECT
    explode(
        from_json(
            details:flow_progress:data_quality:expectations,
            "array<struct<name: string, dataset: string, passed_records: int, failed_records: int>>"
        )
    ) AS row_expectations
FROM (
    SELECT * FROM sdp_course_project.bronze.event_log_orders
    UNION ALL
    SELECT * FROM sdp_course_project.bronze.event_log_status
)
WHERE
    event_type = 'flow_progress';


-- View the data

SELECT
    row_expectations.dataset AS dataset,
    row_expectations.name AS expectations,
    SUM(row_expectations.passed_records) AS passing_records,
    SUM(row_expectations.failed_records) AS warnings_records
FROM
    dq_source_vw
GROUP BY
    row_expectations.dataset,
    row_expectations.name
ORDER BY
    dataset;
