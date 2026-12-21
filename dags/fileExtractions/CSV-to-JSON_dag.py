
from airflow.sdk import dag, task
from pendulum import datetime
from pathlib import Path
import pandas as pd

DATA_DIR = Path(__file__).resolve().parents[2] / "include" / "data"

@dag(
    schedule="@daily",
    start_date=datetime(2026, 12, 15, tz="UTC"),
    catchup=False
)
def CSV_to_JSON_dag():

    @task
    def extract_from_csv():

        data = pd.read_csv(DATA_DIR / "users.csv")

        print(data)

        # Save extracted data to an intermediate JSON file
        json_path = DATA_DIR / "users.json"

        data.to_json(json_path, orient="records", indent=4)

        return str(json_path)

    @task
    def verify_json(file_path):

        data = pd.read_json(file_path)

        print(data)

        print(f"Total records: {len(data)}")

    json_file = extract_from_csv()

    verify_json(json_file)


CSV_to_JSON_dag()
