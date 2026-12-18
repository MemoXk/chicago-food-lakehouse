#!/usr/bin/env bash
# Copy the downloaded CSV into HDFS of the course cluster (namenode container).
# Usage: scripts/load_raw_to_hdfs.sh path/to/food_inspections.csv
set -euo pipefail
export MSYS_NO_PATHCONV=1                      # Git Bash on Windows: keep container paths as they are
hostpath() { if command -v cygpath >/dev/null 2>&1; then cygpath -w "$1"; else echo "$1"; fi; }
CSV="$(hostpath "$1")"
docker cp "$CSV" namenode:/tmp/food_inspections.csv
docker exec namenode hdfs dfs -mkdir -p /food/raw
docker exec namenode hdfs dfs -put -f /tmp/food_inspections.csv /food/raw/food_inspections.csv
docker exec namenode rm -f /tmp/food_inspections.csv
docker exec namenode hdfs dfs -ls /food/raw
