import pendulum

from airflow.sdk import dag, task


@dag(
    dag_id="practice_dag",
    description="Practice Airflow task dependencies",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    tags=["practice"],
)
def practice_pipeline():

    @task
    def extract():
        observations = [100, 200, 300, 400, 500]

        print(f"Extracted observations: {observations}")

        return observations

    @task
    def transform(observations):
        cleaned = [value * 2 for value in observations]

        print(f"Transformed observations: {cleaned}")

        return cleaned

    @task
    def load(observations):
        total = sum(observations)

        print(f"Loaded {len(observations)} observations")
        print(f"Total: {total}")

    raw_data = extract()

    cleaned_data = transform(raw_data)

    load(cleaned_data)


practice_pipeline()