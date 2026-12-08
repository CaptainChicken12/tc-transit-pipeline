import requests
import time
import json

from google.transit import gtfs_realtime_pb2
from confluent_kafka import Producer

GTFS_URL = "https://svc.metrotransit.org/mtgtfs/vehiclepositions.pb"
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_NAME = "transit.vehicle-positions.raw"

# {
#     "vehicle_id": "1001",
#     "route_id": "21",
#     "trip_id": "987654",
#     "latitude": 44.97,
#     "longitude": -93.26,
#     "event_timestamp": 1796666400,
#     "ingestion_timestamp": 1796666408
# }


def fetch_feed():
    feed = gtfs_realtime_pb2.FeedMessage()
    response = requests.get(GTFS_URL, timeout=10) # without a timeout, program could hang indefinitely
    response.raise_for_status() # Checks the http request succeeded
    feed.ParseFromString(response.content)
    
    return feed

# Extract vehicle information from the live feed info. 
# Check for required fields.
def extract_vehicles(feed):
    skipped_count = 0
    vehicles = []
    ingestion_timestamp = int(time.time())
    
    for entity in feed.entity:
        if not entity.HasField('vehicle'):
            continue
        
        vp = entity.vehicle

        # Validate required fields
        if (
            not vp.vehicle.id.strip()
            or not vp.HasField("position")
            or not vp.position.HasField("latitude")
            or not vp.position.HasField("longitude")
        ):
            skipped_count += 1
            continue

        vehicle = {
            "vehicle_id": vp.vehicle.id,
            "route_id": vp.trip.route_id or None,
            "trip_id": vp.trip.trip_id or None,
            "latitude": vp.position.latitude,
            "longitude": vp.position.longitude,
            "event_timestamp": (
                vp.timestamp if vp.HasField("timestamp") else None
            ),
            "ingestion_timestamp": ingestion_timestamp,
        }

        vehicles.append(vehicle)

    print(f"Invalid observations skipped: {skipped_count}")
    
    return vehicles

# Produce our oberservations to the kafka topic
def publish_vehicles(producer, vehicles):

    for vehicle in vehicles:
        # Produce each vehicle data to the Kafka topic
        producer.produce(TOPIC_NAME, key=vehicle["vehicle_id"], value=json.dumps(vehicle))
    producer.flush()  # Ensure all messages are sent before exiting

def main():
    # Configure the Kafka producer with the bootstrap server address
    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})

    try:
        while True:
            feed = fetch_feed()
            vehicles = extract_vehicles(feed)

            publish_vehicles(producer, vehicles)

            print(f"processed {len(vehicles)} vehicle observations")

            time.sleep(10)
   
    except KeyboardInterrupt:
        print("Stopping producer")


if __name__ == "__main__":
    main()