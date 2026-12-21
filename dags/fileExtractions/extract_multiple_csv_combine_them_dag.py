
from airflow.sdk import dag, task
from pendulum import datetime
from pathlib import Path
import pandas as pd
import glob
import os

DATA_DIR = Path(__file__).resolve().parents[2] / "include" / "data"


@dag(
    schedule="@daily",
    start_date=datetime(2026, 12, 15, tz="UTC"),
    catchup=False
)
def extracting_multiple_csv():

    @task
    def extract_csv():

        input_directory = str(DATA_DIR)

        csv_files = glob.glob(
            os.path.join(input_directory, "*.csv")
        )

        return csv_files

    @task
    def combining_csv(csv_files):

        dataframes = []

        for file in csv_files:
            df = pd.read_csv(file)
            dataframes.append(df)

        combined_df = pd.concat(
            dataframes,
            ignore_index=True
        )

        json_path = DATA_DIR / "users.json"

        combined_df.to_json(
            json_path,
            orient="records",
            indent=4
        )

        return str(json_path)

    @task
    def save_csv(json_path):

        data = pd.read_json(json_path)

        data.to_csv(
            DATA_DIR / "total_sales_data.csv",
            index=False
        )

    save_csv(combining_csv(extract_csv()))


extracting_multiple_csv()
