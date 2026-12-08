import pyarrow as pa
import pyarrow.parquet as pq

vehicles = [
    {
        "vehicle_id": "1001",
        "route_id": "21",
        "trip_id": "987654",
        "latitude": 44.97,
        "longitude": -93.26,
        "event_timestamp": 1796666400,
        "ingestion_timestamp": 1796666408
    },
    {
        "vehicle_id": "1002",
        "route_id": "6",
        "trip_id": "987655",
        "latitude": 44.95,
        "longitude": -93.24,
        "event_timestamp": 1796666400,
        "ingestion_timestamp": 1796666408
    },
    {
        "vehicle_id": "1003",
        "route_id": None,
        "trip_id": "987656",
        "latitude": 44.98,
        "longitude": -93.28,
        "event_timestamp": None,
        "ingestion_timestamp": 1796666408
    }
]

# Convert Python dictionaries into an Arrow table
table = pa.Table.from_pylist(vehicles)

# Write the table to a Parquet file
pq.write_table(table, "vehicles.parquet", compression="snappy")

print("Successfully created Parquet file")

# Read the Parquet file back into an arrow file
loaded_table = pq.read_table("vehicles.parquet")

print("\nSchema:")
print(loaded_table.schema)

print("\nData:")
print(loaded_table.to_pylist())