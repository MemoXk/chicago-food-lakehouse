#!/usr/bin/env bash
# Full pipeline, in order. Run from the repo root after scripts/load_raw_to_hdfs.sh.
set -euo pipefail
cd "$(dirname "$0")/.."
J=scripts/run_job.sh
bash $J tests/test_transforms.py                  # known-answer tests (Spark local mode)
bash $J jobs/01_csv_to_parquet.py                  # Task 2.1, 2.2, 2.5
bash $J jobs/02_csv_vs_parquet.py                  # Task 2.3, 2.4
for b in 1 2 3 4; do                               # Task 3.1, 3.2, 3.4, 5.1
  bash $J jobs/03_incremental_load.py --batch "$b"
done
bash $J jobs/03_incremental_load.py --batch 3 --tag rerun   # Task 5.2 idempotency proof
bash $J jobs/04_delta_operations.py                # Task 3.5
bash $J jobs/05_gold.py                            # Task 3.3
bash $J jobs/06_analysis.py                        # Task 4
bash $J jobs/07_optimization.py                    # Task 5.3, 5.4
python tools/make_charts.py                        # figures for the report (runs on the host)
