from __future__ import annotations

import os

from dotenv import load_dotenv

load_dotenv()

BRONZE = "bronze"
SILVER = "silver"
GOLD = "gold"


def get_storage_options() -> dict[str, str]:
    return {
        "AWS_ENDPOINT_URL": os.getenv("AWS_ENDPOINT_URL", "http://localhost:9000"),
        "AWS_ACCESS_KEY_ID": os.getenv("AWS_ACCESS_KEY_ID", "minioadmin"),
        "AWS_SECRET_ACCESS_KEY": os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin"),
        "AWS_REGION": os.getenv("AWS_REGION", "us-east-1"),
        "AWS_ALLOW_HTTP": "true",
        "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
    }


def table_uri(layer: str, table: str) -> str:
    return f"s3://{layer}/{table}"
