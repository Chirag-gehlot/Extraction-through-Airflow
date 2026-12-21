
from airflow.sdk import dag, task
from airflow.providers.standard.sensors.filesystem import FileSensor
from pendulum import datetime
from pathlib import Path
import pandas as pd

DATA_DIR = Path("/usr/local/airflow/include/data")

INCOMING_DIR = DATA_DIR / "incoming"
PROCESSED_DIR = DATA_DIR / "processed"

@dag(
    dag_id="wait_for_incoming_file",
    schedule=None,
    start_date=datetime(2026, 12, 15, tz="UTC"),
    catchup=False
)
def file_sensor_pipeline():

    # Task 1: Wait for incoming CSV
    wait_for_file = FileSensor(
        task_id="wait_for_sales_file",
        filepath=str(INCOMING_DIR / "sales.csv"),
        poke_interval=15,
        timeout=300,
        mode="reschedule"
    )

    # Task 2: Process the CSV
    @task
    def process_file():

        file_path = INCOMING_DIR / "sales.csv"

        df = pd.read_csv(file_path)

        print("Extracted Data:")
        print(df)

        # Basic validation
        if df.empty:
            raise ValueError("CSV file is empty")

        PROCESSED_DIR.mkdir(
            parents=True,
            exist_ok=True
        )

        output_path = PROCESSED_DIR / "processed_sales.csv"

        df.to_csv(output_path, index=False)

        print("File processed successfully!")

    processing_task = process_file()

    # Define dependencies
    wait_for_file >> processing_task


file_sensor_pipeline()
