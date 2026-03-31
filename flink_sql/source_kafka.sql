CREATE TABLE ods_device_event (
    event_id STRING,
    device_id STRING,
    line_id STRING,
    workshop_id STRING,
    event_type STRING,
    temperature DOUBLE,
    pressure DOUBLE,
    rpm INT,
    status_code INT,
    event_time STRING,
    ts_ms BIGINT,
    row_time AS TO_TIMESTAMP_LTZ(ts_ms, 3),
    WATERMARK FOR row_time AS row_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'ods_device_event',
    'properties.bootstrap.servers' = 'localhost:9092',
    'properties.group.id' = 'flink_ods_device_event_group',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
);
