import time
from datetime import timedelta

import boto3
import pendulum

from airflow.sdk import dag, task

AWS_REGION = "us-east-2"
S3_BUCKET = "tc-transit-pipeline-071912547054-us-east-2-an"
DATABASE = "transit_raw"

QUERY_OUTPUT = f"s3://{S3_BUCKET}/athena-results/"


def execute_athena_query(query):
    # Create the client connection so we can talk to Athena
    athena = boto3.client(
        "athena",
        region_name=AWS_REGION
    )

    # Submit the query to Athena
    # Also give the database to execute the query on and
    # Where to output the results in s3
    response = athena.start_query_execution(
        QueryString=query,
        QueryExecutionContext={
            "Database": DATABASE
        },
        ResultConfiguration={
            "OutputLocation": QUERY_OUTPUT
        },
        WorkGroup="primary"
    )

    # Athena returns a query id instead of the actual results
    query_id = response["QueryExecutionId"]

    print(f"Submitted Athena query: {query_id}")

    deadline = time.monotonic() + 300

    # Check that Athena completed our query 
    # and in reasonable time.
    while time.monotonic() < deadline:
        response = athena.get_query_execution(
            QueryExecutionId=query_id
        )

        status = response["QueryExecution"]["Status"]
        state = status["State"]

        if state == "SUCCEEDED":
            print("Athena query succeeded")
            return query_id

        if state in ("FAILED", "CANCELLED"):
            reason = status.get(
                "StateChangeReason",
                "Unknown reason"
            )

            raise RuntimeError(
                f"Athena query {state}: {reason}"
            )

        time.sleep(2)

    athena.stop_query_execution(
        QueryExecutionId=query_id
    )

    raise TimeoutError("Athena query timed out")


@dag(
    dag_id="transit_pipeline",
    description="Orchestrate transit data processing",
    schedule=None, # schedule="0 * * * *" runs this dag every hour
    start_date=pendulum.datetime(
        2026, 12, 1, tz="UTC"
    ),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=1)
    },
    tags=["transit", "athena"]
)
def transit_pipeline():

    @task
    def register_partitions():
        query = """
            MSCK REPAIR TABLE
            transit_raw.vehicle_positions;
        """

        execute_athena_query(query)

    @task
    def count_observations():
        query = """
            SELECT COUNT(*) AS total_observations
            FROM transit_raw.vehicle_positions;
        """

        query_id = execute_athena_query(query)

        athena = boto3.client(
            "athena",
            region_name=AWS_REGION
        )

        response = athena.get_query_results(
            QueryExecutionId=query_id
        )

        # Athena returns a nested response structure.
        rows = response["ResultSet"]["Rows"]

        total = int(
            rows[1]["Data"][0]["VarCharValue"]
        )

        print(f"Total transit observations: {total}")

        return total

    register_partitions() >> count_observations()


transit_pipeline()
