# Extraction through Airflow

A practice project for learning data **extraction** with Apache Airflow. It runs locally with the [Astro CLI](https://www.astronomer.io/docs/astro/cli/overview) and covers four cases: a single CSV, multiple CSVs, a Parquet file read in batches, and waiting for a file to arrive.

## The DAGs at a glance

| DAG ID (shown in the UI) | File (in `dags/`) | Schedule | What it teaches |
|---|---|---|---|
| `CSV_to_JSON_dag` | `fileExtractions/CSV-to-JSON_dag.py` | `@daily` | Read a CSV, convert it to JSON, verify it |
| `extracting_multiple_csv` | `fileExtractions/extract_multiple_csv_combine_them_dag.py` | `@daily` | Find many CSVs and combine them |
| `large_parquet_extraction` | `fileExtractions/extracting_parquet_files_dag.py` | `@daily` | Read Parquet in batches, selected columns only |
| `wait_for_incoming_file` | `fileExtractions/file_sensor_dag.py` | Manual | Wait for a file with a `FileSensor` |
| `example_astronauts` | `exampledag.py` | `@daily` | Astro's starter example (not part of the extraction work) |

## Project structure

```
.
├── dags/
│   ├── exampledag.py
│   └── fileExtractions/        # the four extraction DAGs
├── include/data/
│   ├── users.csv               # input: CSV to JSON
│   ├── sales_january.csv       # input: combine CSVs
│   ├── sales_february.csv      #   "
│   ├── sales_march.csv         #   "
│   ├── users.json              # output (written by two DAGs)
│   ├── total_sales_data.csv    # output: combine CSVs
│   ├── incoming/sales.csv      # input: file sensor
│   ├── processed/              # output: file sensor
│   └── parquetFiles/
│       ├── experimental_users.parquet   # input
│       └── extracted_data.parquet       # output
├── python_scripts/generate_parquet.py   # creates the sample Parquet file
├── tests/dags/                 # Astro's default DAG tests
├── Dockerfile                  # Astro Runtime 3.4-2 (Airflow 3)
├── requirements.txt            # requests, pyarrow
└── packages.txt                # OS packages (empty)
```

## How to run

You need Docker and the Astro CLI.

```bash
git clone https://github.com/Chirag-gehlot/Extraction-through-Airflow.git
cd Extraction-through-Airflow
astro dev start
```

Open the Airflow UI at the URL the command prints (commonly `http://localhost:8080`). Unpause a DAG, trigger it, then open a task to read its logs, where the `print()` output appears.

```bash
astro dev restart   # after changing requirements.txt, packages.txt or Dockerfile
astro dev stop      # shut everything down
```

## DAG walkthroughs

### 1. CSV to JSON

```
extract_from_csv  →  verify_json
```

1. `extract_from_csv` reads `users.csv` with pandas and writes `users.json` (`orient="records"`, so one JSON object per row).
2. It returns the **path** of the JSON file.
3. `verify_json` reads that file and prints the data and record count.

### 2. Combine multiple CSVs

```
extract_csv  →  combining_csv  →  save_csv
```

1. `extract_csv` uses `glob` to list every `*.csv` directly inside `include/data` (subfolders are not searched).
2. `combining_csv` reads each one, stacks them with `pd.concat`, and writes the result to `users.json`.
3. `save_csv` reads that JSON and writes `total_sales_data.csv`.

`pd.concat` matches columns by name. Files with different columns (users and sales) leave empty cells, and integers in those columns become floats (`1` → `1.0`). See [Known issues](#known-issues) before trusting the output.

### 3. Parquet extraction in batches

```
extract_parquet  →  verify_extraction
```

The input has 100 rows, 8 columns (`user_id`, `name`, `age`, `city`, `signup_date`, `is_active`, `total_orders`, `total_spend`), 5 row groups of 20 rows, and Snappy compression.

1. `extract_parquet` reads **10 rows at a time** with `iter_batches`, keeping only `name` and `city`.
2. It creates a `ParquetWriter` on the first batch (that is when the schema is known) and appends every batch to `extracted_data.parquet`.
3. The `finally` block closes the writer even if something fails. A Parquet file that isn't closed has no footer and can't be read.
4. `verify_extraction` prints the row count and schema from the file.

Why this matters: the whole file is never loaded into memory, so the same pattern works for much larger files. The sample is small; the "large" in the DAG ID refers to the technique.

To recreate the sample input (the script writes to your current folder; it needs `pandas` and `pyarrow`):

```bash
cd include/data/parquetFiles
python ../../../python_scripts/generate_parquet.py
```

### 4. File sensor

```
wait_for_sales_file  >>  process_file
```

1. `FileSensor` checks for `incoming/sales.csv` every 15 seconds (`poke_interval`), and fails after 300 seconds (`timeout`).
2. `mode="reschedule"` frees the worker slot between checks. The default `poke` mode holds it the whole time.
3. `process_file` reads the CSV, raises an error if it has no rows, and saves it to `processed/processed_sales.csv`.

`schedule=None` means it only runs when you trigger it. `sales.csv` is already in the repo, so the sensor succeeds immediately. To see it wait, move the file away, trigger the DAG, then put it back.

The sensor uses the `fs_default` connection. If the task says that connection isn't defined, create it:

```bash
astro dev run connections add fs_default --conn-type fs
```

## Concepts used

| Concept | Meaning | Where |
|---|---|---|
| TaskFlow API (`@dag`, `@task`) | Write DAGs and tasks as Python functions | All DAGs |
| XCom | How tasks pass small values. Here, file paths go through XCom while the data stays in files | All extraction DAGs |
| Dependencies | Implied by passing one task's output to another, or set with `>>` | `>>` in the file sensor |
| `catchup=False` | Don't backfill runs for dates since `start_date` | All extraction DAGs |
| Sensor | A task that waits for a condition | File sensor |
| Dynamic task mapping (`.expand`) | One task instance per item in a list | Astronaut example |
| Assets (`outlets`) | Mark data a task updates, so other DAGs can be scheduled on it | Astronaut example |

## Known issues

**1. The combined CSV grows on every run.** `combining_csv` reads all `*.csv` files in `include/data`, which includes its own output, `total_sales_data.csv`, and also `users.csv`. Each run re-adds the previous result. The committed file has 63 rows, but only 9 are unique (6 sales, 3 users), each repeated 7 times.

Fix: match only the monthly files, then delete `total_sales_data.csv` once.

```python
glob.glob(os.path.join(input_directory, "sales_*.csv"))
```

**2. Two DAGs write `users.json`.** `CSV_to_JSON_dag` and `extracting_multiple_csv` overwrite each other's file, and both run daily. Give the second one its own name, such as `combined_sales.json`.

**3. The default tests don't match these DAGs.** `tests/dags/test_dag_example.py` requires every DAG to have tags and at least 2 retries. The four extraction DAGs set neither, so `astro dev pytest` will fail for them. Add `tags=[...]` and `default_args={"retries": 2}`, or relax the tests.

**4. Smaller points**
- `file_sensor_dag.py` hardcodes `/usr/local/airflow/include/data`, so it only works inside the container. The other DAGs build the path from `__file__`, which is more portable.
- `pandas` is imported but not listed in `requirements.txt`. Add it if you get an import error.
