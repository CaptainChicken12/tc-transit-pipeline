import json
import time
import boto3

from pathlib import Path
from datetime import datetime, timezone
from uuid import uuid4
from collections import defaultdict

import pyarrow as pa
import pyarrow.parquet as pq

from confluent_kafka import Consumer

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_NAME = "transit.vehicle-positions.raw"
GROUP_ID = "transit-parquet-consumer"

BATCH_SIZE = 1000
FLUSH_INTERVAL = 15

OUTPUT_DIR = Path("data/raw/vehicle_positions")

S3_BUCKET = "tc-transit-pipeline-071912547054-us-east-2-an"
AWS_REGION = "us-east-2"
AWS_PROFILE = "transit-pipeline"

VEHICLE_SCHEMA = pa.schema([
    ("vehicle_id", pa.string()),
    ("route_id", pa.string()),
    ("trip_id", pa.string()),
    ("latitude", pa.float64()),
    ("longitude", pa.float64()),
    ("event_timestamp", pa.int64()),
    ("ingestion_timestamp", pa.int64()),
])

def write_parquet(batch):
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    # create the timestamp for unique filenames
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")

    filename = OUTPUT_DIR / f"vehicles_{timestamp}_{uuid4().hex}.parquet"

    # create the arrow table from the current batch using the predefined schema.
    table = pa.Table.from_pylist(batch, schema=VEHICLE_SCHEMA)

    # create the parquet file from the arrow table.
    # we need to create the Arrow table first because it turn python dicts into columnar storage.
    pq.write_table(table, filename, compression="snappy")

    print(f"Saved {len(batch)} observations to {filename}")

    return filename

def upload_to_s3(s3, file_path, ingestion_date):
    # the object key is where the parquet file will be placed in the S3 bucket
    object_key = (
        f"raw/vehicle_positions/"
        f"ingestion_date={ingestion_date}/"
        f"{file_path.name}"
    )
    
    # str(file_path): where the file to send currently exists
    s3.upload_file(
        str(file_path),
        S3_BUCKET,
        object_key
    )

    print(f"Uploaded to s3://{S3_BUCKET}/{object_key}")


def flush_batch(consumer, s3, batch):
    if not batch:
        return

    # creates an empty list when a new dict key is encoutered
    partitions = defaultdict(list)

    # Separates observations into same day batches
    for vehicle in batch:
        ingestion_date = datetime.fromtimestamp(
            vehicle["ingestion_timestamp"],
            tz=timezone.utc
        ).strftime("%Y-%m-%d")

        partitions[ingestion_date].append(vehicle)

    for ingestion_date, observations in partitions.items():
        file_path = write_parquet(observations)

        upload_to_s3(s3, file_path, ingestion_date)

    consumer.commit(asynchronous=False)

    batch.clear()


def main():

    # A session maintains configuration information, 
    # including which credentials to use.
    session = boto3.Session(profile_name=AWS_PROFILE)

    s3 = session.client(
        "s3",
        region_name=AWS_REGION
    )

    conf = {
        "bootstrap.servers": "localhost:9092",
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False
    }

    consumer = Consumer(conf)

    # Even though our topic has three partitions, 
    # our single consumer can receive messages from all three.
    # A consumer can subscribe to many topics simultaneously tho.
    consumer.subscribe([TOPIC_NAME])

    batch = []
    last_flush = time.monotonic()

    print(f"Listening to {TOPIC_NAME}:")

    try:
        while True:
            # Poll for events
            message = consumer.poll(1.0)
            
            if message is None:
                continue
            
            if message.error():
                print(f"Error: {message.error()}")
                continue

            # Consumer receives bytes then transforms it into JSON string then dict
            vehicle = json.loads(message.value().decode('utf-8'))
            batch.append(vehicle)

            if batch and (
                len(batch) >= BATCH_SIZE or time.monotonic() - last_flush >= FLUSH_INTERVAL):
                flush_batch(consumer, s3, batch)
                last_flush = time.monotonic()

    except KeyboardInterrupt:
        print("Stopping consumer")
        flush_batch(consumer, s3, batch)

    finally:
        consumer.close()

if __name__ == "__main__":
    main()