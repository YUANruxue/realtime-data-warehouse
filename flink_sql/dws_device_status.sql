-- =========================================
-- DWS: 10秒设备状态聚合
-- =========================================

CREATE TABLE dws_device_status_10s (
    window_start TIMESTAMP(3),
    window_end TIMESTAMP(3),
    line_id STRING,
    event_type STRING,
    event_cnt BIGINT,
    active_device_cnt BIGINT
) WITH (
    'connector' = 'kafka',
    'topic' = 'dws_device_status_10s',
    'properties.bootstrap.servers' = 'localhost:9092',
    'format' = 'json'
);

INSERT INTO dws_device_status_10s
SELECT
    window_start,
    window_end,
    line_id,
    event_type,
    COUNT(*) AS event_cnt,
    COUNT(DISTINCT device_id) AS active_device_cnt
FROM TABLE(
    TUMBLE(
        TABLE ods_device_event,
        DESCRIPTOR(row_time),
        INTERVAL '10' SECOND
    )
)
GROUP BY
    window_start,
    window_end,
    line_id,
    event_type;
