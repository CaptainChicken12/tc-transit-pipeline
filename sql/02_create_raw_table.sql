CREATE EXTERNAL TABLE IF NOT EXISTS transit_raw.vehicle_positions (
    vehicle_id STRING,
    route_id STRING,
    trip_id STRING,
    latitude DOUBLE,
    longitude DOUBLE,
    event_timestamp BIGINT,
    ingestion_timestamp BIGINT
)
PARTITIONED BY (
    ingestion_date STRING
)
STORED AS PARQUET
LOCATION 's3://YOUR_BUCKET_NAME/raw/vehicle_positions/';