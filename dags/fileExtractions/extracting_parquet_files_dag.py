from airflow.sdk import dag, task
from pendulum import datetime
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq

DATA_DIR = Path(__file__).resolve().parents[2] / "include" / "data" / "parquetFiles"


@dag(
    dag_id="large_parquet_extraction",
    schedule="@daily",
    start_date=datetime(2026, 12, 15, tz="UTC"),
    catchup=False
)
def parquet_extraction():

    @task
    def extract_parquet():

        input_file = DATA_DIR / "experimental_users.parquet"
        output_file = DATA_DIR / "extracted_data.parquet"

        parquet_file = pq.ParquetFile(input_file)

        writer = None
        total_rows = 0

        try:
            for batch in parquet_file.iter_batches(
                batch_size=10,
                columns=["name", "city"]
            ):

                table = pa.Table.from_batches([batch])

                if writer is None:
                    writer = pq.ParquetWriter(
                        output_file,
                        table.schema,
                        compression="snappy"
                    )

                writer.write_table(table)

                total_rows += batch.num_rows

                print(f"Processed {total_rows} rows")

        finally:
            if writer is not None:
                writer.close()

        return str(output_file)

    @task
    def verify_extraction(file_path):

        parquet_file = pq.ParquetFile(file_path)

        print("Total extracted rows:",
              parquet_file.metadata.num_rows)

        print("Extracted schema:",
              parquet_file.schema)

    output_path = extract_parquet()

    verify_extraction(output_path)


parquet_extraction()

