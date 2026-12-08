import pyarrow.parquet as pq

DATA_DIR = "data/raw/vehicle_positions"

table = pq.read_table(DATA_DIR)

print("Schema:")
print(table.schema)

print(f"\nTotal observations: {table.num_rows}")
print(f"Total columns: {table.num_columns}")

print("\nFirst five observations:")
for vehicle in table.slice(0, 5).to_pylist():
    print(vehicle)