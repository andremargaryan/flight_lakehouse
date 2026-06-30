from __future__ import annotations

import os
from functools import lru_cache

import pandas as pd
from dotenv import load_dotenv
from google.cloud import bigquery

load_dotenv()

AIRLINE_MAP = {
    "AFR": "Air France",
    "TVF": "Transavia France",
    "TVP": "Transavia",
    "RYR": "Ryanair",
    "EZY": "easyJet",
    "EJU": "easyJet Europe",
    "BAW": "British Airways",
    "DLH": "Lufthansa",
    "EWG": "Eurowings",
    "VLG": "Vueling",
    "IBE": "Iberia",
    "KLM": "KLM",
    "SWR": "Swiss",
    "TAP": "TAP Portugal",
    "WZZ": "Wizz Air",
    "BEL": "Brussels Airlines",
    "AUA": "Austrian Airlines",
    "SAS": "SAS",
    "FIN": "Finnair",
    "THY": "Turkish Airlines",
    "UAE": "Emirates",
    "QTR": "Qatar Airways",
    "ETD": "Etihad",
    "AEE": "Aegean",
    "AZA": "ITA Airways",
    "DAL": "Delta",
    "UAL": "United",
    "AAL": "American Airlines",
    "ELY": "El Al",
    "ABR": "Air Contractors",
}


def _client() -> bigquery.Client:
    return bigquery.Client(project=os.environ["GCP_PROJECT_ID"])


@lru_cache(maxsize=8)
def get_gold(table: str) -> pd.DataFrame:
    project = os.environ["GCP_PROJECT_ID"]
    dataset = os.environ["BIGQUERY_DATASET_GOLD"]
    sql = f"select * from `{project}.{dataset}.{table}`"
    return _client().query(sql).to_dataframe()


@lru_cache(maxsize=1)
def get_positions() -> pd.DataFrame:
    try:
        from deltalake import DeltaTable

        from ingestion.storage import get_storage_options

        df = DeltaTable(
            "s3://silver/positions", storage_options=get_storage_options()
        ).to_pandas()
        df = df.dropna(subset=["latitude", "longitude"]).drop_duplicates("icao24")
        df["statut"] = df["on_ground"].fillna(False).map({True: "au sol", False: "en vol"})
        code = df["callsign"].fillna("").str.strip().str[:3].str.upper()
        df["compagnie_code"] = code
        df["compagnie"] = code.map(AIRLINE_MAP).fillna(code)
        return df
    except Exception as exc:
        print(f"positions indisponibles ({exc}) — MinIO est-il lancé ?")
        return pd.DataFrame(
            columns=["latitude", "longitude", "statut", "callsign", "origin_country", "compagnie"]
        )
