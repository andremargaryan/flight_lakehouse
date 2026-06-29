#!/usr/bin/env bash
set -euo pipefail

DATASET="usdot/flight-delays"
DEST="data/raw"

cd "$(dirname "$0")/.."
mkdir -p "$DEST"

uv run kaggle datasets download -d "$DATASET" -p "$DEST" --unzip

ls -lh "$DEST"
