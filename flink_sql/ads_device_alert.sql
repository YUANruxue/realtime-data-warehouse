-- =========================================
-- ADS: 设备异常检测与告警输出（合并版）
-- =========================================

CREATE TABLE ads_device_alert (
    device_id STRING,
    line_id STRING,
    workshop_id STRING,
    event_type STRING,
    temperature DOUBLE,
    pressure DOUBLE,
    rpm BIGINT,
    alert_type STRING,
    alert_value DOUBLE,
    threshold_value DOUBLE,
    alert_level STRING,
    event_time STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'ads_device_alert',
    'properties.bootstrap.servers' = 'localhost:9092',
    'format' = 'json'
);

INSERT INTO ads_device_alert
SELECT
    device_id,
    line_id,
    workshop_id,
    event_type,
    temperature,
    pressure,
    rpm,
    CASE
        WHEN temperature > 90 THEN 'TEMP_HIGH'
        WHEN pressure > 1.8 THEN 'PRESSURE_HIGH'
    END AS alert_type,
    CASE
        WHEN temperature > 90 THEN temperature
        WHEN pressure > 1.8 THEN pressure
    END AS alert_value,
    CASE
        WHEN temperature > 90 THEN CAST(90.0 AS DOUBLE)
        WHEN pressure > 1.8 THEN CAST(1.8 AS DOUBLE)
    END AS threshold_value,
    CASE
        WHEN temperature > 90 THEN 'CRITICAL'
        WHEN pressure > 1.8 THEN 'WARN'
    END AS alert_level,
    event_time
FROM ods_device_event
WHERE temperature > 90 OR pressure > 1.8;
