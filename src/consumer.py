from confluent_kafka import Consumer
import json
import sys

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_NAME = "transit.vehicle-positions.raw"
GROUP_ID = "transit-storage-consumer"


def main():

    conf = {
        "bootstrap.servers": "localhost:9092",
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest"
    }

    consumer = Consumer(conf)

    # Even though our topic has three partitions, 
    # our single consumer can receive messages from all three.
    # A consumer can subscribe to many topics simultaneously tho.
    consumer.subscribe([TOPIC_NAME])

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
            print(vehicle)

    except KeyboardInterrupt:
        print("Stopping consumer")

    finally:
        consumer.close()

if __name__ == "__main__":
    main()