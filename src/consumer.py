import json
import time

from pathlib import Path
from datetime import datetime, timezone
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

from confluent_kafka import Consumer

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_NAME = "transit.vehicle-positions.raw"
GROUP_ID = "transit-parquet-consumer"

BATCH_SIZE = 1000
FLUSH_INTERVAL = 15

OUTPUT_DIR = Path("data/raw/vehicle_positions")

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

    # create the parquet file from the arrow file
    pq.write_table(table, filename, compression="snappy")

    print(f"Saved {len(batch)} observations to {filename}")

def flush_batch(consumer, batch):
    if not batch:
        return

    # Force write the batch if it didn't hit max batch size before the time interval.
    write_parquet(batch)

    consumer.commit(asynchronous=False)

    batch.clear()


def main():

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
                flush_batch(consumer, batch)
                last_flush = time.monotonic()

    except KeyboardInterrupt:
        print("Stopping consumer")
        flush_batch(consumer, batch)

    finally:
        consumer.close()

if __name__ == "__main__":
    main()