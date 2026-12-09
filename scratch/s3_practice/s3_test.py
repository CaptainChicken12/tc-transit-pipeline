import boto3
from pathlib import Path

BUCKET_NAME = "tc-transit-pipeline-071912547054-us-east-2-an"
REGION = "us-east-2"

DATA_DIR = Path("data/raw/vehicle_positions")

# Create a boto client. 
# This allows python to run methods for aws.
s3 = boto3.client("s3", region_name=REGION)

# Grab the first matching parquet file.
file_path = next(DATA_DIR.glob("*.parquet"))

object_key = f"scratch/boto3_test/{file_path.name}"

# str(file_path): where the file to send currently exists
s3.upload_file(
    str(file_path),
    BUCKET_NAME,
    object_key
)

print(f"Successfully uploaded {file_path.name}")
print(f"S3 location: s3://{BUCKET_NAME}/{object_key}")