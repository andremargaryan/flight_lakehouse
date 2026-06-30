from __future__ import annotations

import os
from pathlib import Path

import pyarrow.parquet as pq
from deltalake import DeltaTable
from dotenv import load_dotenv
from google.cloud import bigquery

from ingestion.storage import get_storage_options, table_uri

load_dotenv()

EXPORT_DIR = Path(__file__).resolve().parents[1] / "data" / "_export"


def export_silver_to_parquet(silver_table: str, out_path: Path) -> int:
    dataset = DeltaTable(
        table_uri("silver", silver_table), storage_options=get_storage_options()
    ).to_pyarrow_dataset()

    writer = None
    rows = 0
    for batch in dataset.to_batches():
        if writer is None:
            writer = pq.ParquetWriter(out_path, batch.schema)
        writer.write_batch(batch)
        rows += batch.num_rows
    if writer is not None:
        writer.close()
    return rows


def load_parquet_to_bigquery(parquet_path: Path, dataset: str, table: str) -> int:
    project = os.environ["GCP_PROJECT_ID"]
    client = bigquery.Client(project=project)
    table_id = f"{project}.{dataset}.{table}"
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )
    with open(parquet_path, "rb") as f:
        client.load_table_from_file(f, table_id, job_config=job_config).result()
    return client.get_table(table_id).num_rows


def main() -> None:
    raw_dataset = os.environ["BIGQUERY_DATASET_RAW"]
    EXPORT_DIR.mkdir(parents=True, exist_ok=True)

    parquet_path = EXPORT_DIR / "silver_flights.parquet"
    print(f">>> export silver/flights -> {parquet_path}")
    n = export_silver_to_parquet("flights", parquet_path)
    print(f"    {n:,} lignes exportees")

    print(f">>> chargement -> BigQuery {raw_dataset}.flights")
    loaded = load_parquet_to_bigquery(parquet_path, raw_dataset, "flights")
    print(f"    {loaded:,} lignes dans BigQuery")
    print("OK")


if __name__ == "__main__":
    main()
