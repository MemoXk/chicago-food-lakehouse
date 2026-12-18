#!/usr/bin/env bash
# Download the Chicago Food Inspections CSV (full export) and record the download time.
# Usage: scripts/get_data.sh [target_dir]      (default: ../food-data/raw, outside the repo)
set -euo pipefail
DIR="${1:-../food-data/raw}"
mkdir -p "$DIR"
date -u +"%Y-%m-%dT%H:%M:%SZ" > "$DIR/download_time_utc.txt"
# --compressed asks the portal for gzip, which is about 5x faster than the plain stream.
curl -sS -L --compressed -o "$DIR/food_inspections.csv" \
  "https://data.cityofchicago.org/api/v3/views/4ijn-s7e5/export.csv?accessType=DOWNLOAD"
ls -l "$DIR/food_inspections.csv"
