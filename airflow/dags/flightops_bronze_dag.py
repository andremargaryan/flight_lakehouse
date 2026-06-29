from __future__ import annotations

import os
import subprocess
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator

from ingestion.batch.ingest_flights import ingest_flights, ingest_lookup
from ingestion.storage import BRONZE, get_storage_options, table_uri

KAGGLE_DATASET = "usdot/flight-delays"


def _download_dataset() -> None:
    raw = Path(os.getenv("FLIGHTOPS_RAW_DIR", "/opt/airflow/data/raw"))
    if (raw / "flights.csv").exists():
        print("flights.csv deja present")
        return
    raw.mkdir(parents=True, exist_ok=True)
    subprocess.run(
        ["kaggle", "datasets", "download", "-d", KAGGLE_DATASET, "-p", str(raw), "--unzip"],
        check=True,
    )


def _ingest_airlines() -> None:
    ingest_lookup("airlines.csv", "airlines")


def _ingest_airports() -> None:
    ingest_lookup("airports.csv", "airports")


def _ingest_flights() -> None:
    ingest_flights()


def _validate_bronze() -> None:
    from deltalake import DeltaTable

    expected = {"airlines": 1, "airports": 1, "flights": 1_000_000}
    for table, minimum in expected.items():
        dt = DeltaTable(table_uri(BRONZE, table), storage_options=get_storage_options())
        n = dt.to_pyarrow_dataset().count_rows()
        print(f"  bronze/{table}: {n:,} lignes")
        if n < minimum:
            raise ValueError(f"bronze/{table}: {n} < {minimum}")


default_args = {
    "owner": "flightops",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="flightops_bronze_ingestion",
    description="Kaggle Flight Delays -> Bronze (Delta sur MinIO)",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["flightops", "bronze", "batch"],
) as dag:
    download = PythonOperator(task_id="download_dataset", python_callable=_download_dataset)
    airlines = PythonOperator(task_id="ingest_airlines", python_callable=_ingest_airlines)
    airports = PythonOperator(task_id="ingest_airports", python_callable=_ingest_airports)
    flights = PythonOperator(task_id="ingest_flights", python_callable=_ingest_flights)
    validate = PythonOperator(task_id="validate_bronze", python_callable=_validate_bronze)

    download >> [airlines, airports, flights] >> validate
