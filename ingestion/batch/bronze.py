from __future__ import annotations

from datetime import datetime, timezone

import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from ingestion.storage import BRONZE, get_storage_options, table_uri


def write_to_bronze(
    df: pd.DataFrame,
    table: str,
    *,
    source: str,
    mode: str = "append",
    partition_by: list[str] | None = None,
) -> str:
    enriched = df.copy()
    enriched["_ingested_at"] = datetime.now(timezone.utc)
    enriched["_source"] = source

    arrow_table = pa.Table.from_pandas(enriched, preserve_index=False)

    uri = table_uri(BRONZE, table)
    write_deltalake(
        uri,
        arrow_table,
        mode=mode,
        partition_by=partition_by,
        storage_options=get_storage_options(),
    )
    return uri


def read_bronze(table: str) -> pd.DataFrame:
    uri = table_uri(BRONZE, table)
    return DeltaTable(uri, storage_options=get_storage_options()).to_pandas()


def _smoke_test() -> None:
    print("Smoke test Bronze <-> MinIO")
    sample = pd.DataFrame(
        {
            "airline": ["AF", "LH", "BA"],
            "origin": ["CDG", "FRA", "LHR"],
            "dep_delay_min": [12, -3, 45],
        }
    )
    uri = write_to_bronze(sample, "_smoke_test", source="smoke", mode="overwrite")
    print(f"  ecrit : {uri}")

    dt = DeltaTable(uri, storage_options=get_storage_options())
    print(f"  version Delta : {dt.version()}")
    back = dt.to_pandas()
    print(f"  relu : {len(back)} lignes, colonnes = {list(back.columns)}")
    assert len(back) == 3
    assert {"_ingested_at", "_source"}.issubset(back.columns)
    print("OK")


if __name__ == "__main__":
    _smoke_test()
