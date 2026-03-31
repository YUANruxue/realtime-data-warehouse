CREATE TABLE ads_device_metrics_10s (
    window_start TIMESTAMP(3),
    window_end TIMESTAMP(3),
    active_device_cnt BIGINT,
    running_event_cnt BIGINT,
    fault_event_cnt BIGINT,
    startup_event_cnt BIGINT,
    complete_event_cnt BIGINT,
    fault_rate DOUBLE
) WITH (
    'connector' = 'kafka',
    'topic' = 'ads_device_metrics_10s',
    'properties.bootstrap.servers' = 'localhost:9092',
    'format' = 'json'
);

INSERT INTO ads_device_metrics_10s
SELECT
    window_start,
    window_end,
    COUNT(DISTINCT device_id) AS active_device_cnt,
    CAST(SUM(CASE WHEN event_type = 'RUNNING' THEN 1 ELSE 0 END) AS BIGINT) AS running_event_cnt,
    CAST(SUM(CASE WHEN event_type = 'FAULT' THEN 1 ELSE 0 END) AS BIGINT) AS fault_event_cnt,
    CAST(SUM(CASE WHEN event_type = 'STARTUP' THEN 1 ELSE 0 END) AS BIGINT) AS startup_event_cnt,
    CAST(SUM(CASE WHEN event_type = 'COMPLETE' THEN 1 ELSE 0 END) AS BIGINT) AS complete_event_cnt,
    CAST(
        CAST(SUM(CASE WHEN event_type = 'FAULT' THEN 1 ELSE 0 END) AS DOUBLE)
        / CAST(COUNT(*) AS DOUBLE)
        AS DOUBLE
    ) AS fault_rate
FROM TABLE(
    TUMBLE(
        TABLE ods_device_event,
        DESCRIPTOR(row_time),
        INTERVAL '10' SECOND
    )
)
GROUP BY
    window_start,
    window_end;

