from __future__ import annotations

import os
import time
from pathlib import Path

import pandas as pd
from deltalake import DeltaTable

from ingestion.batch.bronze import write_to_bronze
from ingestion.storage import BRONZE, get_storage_options, table_uri

RAW_DIR = Path(
    os.getenv("FLIGHTOPS_RAW_DIR", str(Path(__file__).resolve().parents[2] / "data" / "raw"))
)
SOURCE = "kaggle_usdot_flight_delays_2015"
CHUNK_SIZE = int(os.getenv("FLIGHTOPS_CHUNK_SIZE", "500000"))


def ingest_lookup(csv_name: str, table: str) -> None:
    path = RAW_DIR / csv_name
    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    write_to_bronze(df, table, source=SOURCE, mode="overwrite")
    print(f"  bronze/{table} : {len(df)} lignes")


def ingest_flights(csv_name: str = "flights.csv", table: str = "flights") -> None:
    path = RAW_DIR / csv_name
    print(f"  ingestion {csv_name} par chunks de {CHUNK_SIZE:,}")
    total = 0
    reader = pd.read_csv(path, dtype=str, keep_default_na=False, chunksize=CHUNK_SIZE)
    for i, chunk in enumerate(reader):
        mode = "overwrite" if i == 0 else "append"
        write_to_bronze(chunk, table, source=SOURCE, mode=mode, partition_by=["MONTH"])
        total += len(chunk)
        print(f"    chunk {i + 1:>2} (mode={mode:<9}) cumul {total:,}")
    print(f"  bronze/{table} : {total:,} lignes")


def verify() -> None:
    for table in ("airlines", "airports", "flights"):
        dt = DeltaTable(table_uri(BRONZE, table), storage_options=get_storage_options())
        n = dt.to_pyarrow_dataset().count_rows()
        parts = dt.metadata().partition_columns
        print(f"  bronze/{table:<8} v{dt.version()} {n:>9,} lignes partitions={parts}")


def main() -> None:
    t0 = time.time()
    print(f"Ingestion Bronze depuis {RAW_DIR}")
    ingest_lookup("airlines.csv", "airlines")
    ingest_lookup("airports.csv", "airports")
    ingest_flights()
    verify()
    print(f"Termine en {time.time() - t0:.0f}s")


if __name__ == "__main__":
    main()
