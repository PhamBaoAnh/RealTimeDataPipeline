
SET 'state.backend' = 'rocksdb';
SET 'state.backend.incremental' = 'true';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'execution.checkpointing.interval' = '10s';
SET 'execution.checkpointing.min-pause' = '10s';
SET 'sql-client.execution.result-mode' = 'TABLEAU';
SET 'parallelism.default' = '1';

-- Load Required Jars
ADD JAR '/opt/flink/lib/flink-sql-connector-kafka-3.1.0-1.18.jar';
ADD JAR '/opt/flink/lib/flink-json-1.18.1.jar';
ADD JAR '/opt/flink/lib/iceberg-flink-runtime-1.18-1.5.0.jar';
ADD JAR '/opt/flink/lib/hadoop-common-2.8.3.jar';
ADD JAR '/opt/flink/lib/hadoop-hdfs-2.8.3.jar';
ADD JAR '/opt/flink/lib/hadoop-client-2.8.3.jar';
ADD JAR '/opt/flink/lib/flink-shaded-hadoop-2-uber-2.8.3-10.0.jar';
ADD JAR '/opt/flink/lib/bundle-2.20.18.jar';


-- =====================================================================
-- Iceberg REST Catalog (MinIO + REST server)
-- =====================================================================
DROP CATALOG IF EXISTS iceberg;
CREATE CATALOG iceberg WITH (
    'type'                 = 'iceberg',
    'catalog-type'         = 'rest',                      
    'uri'                  = 'http://iceberg-rest:8181',
    'warehouse'            = 's3://warehouse/',
    'io-impl'              = 'org.apache.iceberg.aws.s3.S3FileIO',
    's3.endpoint'          = 'http://minio:9000',
    's3.path-style-access' = 'true',
    'client.region'        = 'us-east-1',
    's3.access-key-id'     = 'admin',
    's3.secret-access-key' = 'password'
);

-- =====================================================================
-- 3. page_view_events → Iceberg sink
-- =====================================================================
DROP TABLE IF EXISTS page_view_events_source;
CREATE TABLE page_view_events_source (
    ts                BIGINT,
    event_time        AS TO_TIMESTAMP_LTZ(ts, 3),
    sessionId         INT,
    page              STRING,
    auth              STRING,
    status            INT,
    level             STRING,
    itemInSession     INT,
    city              STRING,
    zip               STRING,
    state             STRING,
    userAgent         STRING,
    lon               DOUBLE,
    lat               DOUBLE,
    userId            INT,
    lastName          STRING,
    firstName         STRING,
    gender            STRING,
    registration      BIGINT,
    registration_time AS TO_TIMESTAMP_LTZ(registration, 3),
    artist            STRING,
    song              STRING,
    duration          DOUBLE,

    WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'page_view_events',
    'properties.bootstrap.servers' = 'broker:29092',
    'properties.group.id' = 'flink-page-view-events-consumer',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true',
    'json.timestamp-format.standard' = 'ISO-8601'
);

DROP TABLE IF EXISTS iceberg.db.page_view_events_sink;
CREATE TABLE iceberg.db.page_view_events_sink (
    user_id           INT,
    first_name        STRING,
    last_name         STRING,
    gender            STRING,
    level             STRING,
    page              STRING,
    status            INT,
    artist            STRING,
    song              STRING,
    duration          DOUBLE,
    session_id        INT,
    item_in_session   INT,
    city              STRING,
    state             STRING,
    latitude          DOUBLE,
    longitude         DOUBLE,
    event_time        TIMESTAMP_LTZ(3),
    registration_time TIMESTAMP_LTZ(3)
) WITH (
    'format' = 'parquet'
);

INSERT INTO iceberg.db.page_view_events_sink
SELECT
    userId            AS user_id,
    firstName         AS first_name,
    lastName          AS last_name,
    gender,
    level,
    page,
    status,
    artist,
    song,
    duration,
    sessionId         AS session_id,
    itemInSession     AS item_in_session,
    city,
    state,
    lat               AS latitude,
    lon               AS longitude,
    event_time,
    registration_time
FROM page_view_events_source
WHERE page IS NOT NULL
  AND userId IS NOT NULL;