# Chicago Food Inspections: Spark Lakehouse Pipeline

A PySpark and Delta Lake pipeline for the City of Chicago *Food Inspections* dataset:

```
CSV (raw, HDFS) -> Parquet (by year) -> Bronze Delta -> Silver Delta -> Gold Delta
                                                 \-> quarantine + dq_results (data quality)
```

The repository holds code, configuration and small result files (JSON, text plans, logs).
It does **not** hold the dataset or any Parquet/Delta data. Those are created in HDFS when the jobs run.

## Environment used

| Component | Version / setting |
|---|---|
| Cluster | Docker Desktop (WSL2): course Hadoop cluster (HDFS 3.2.1, 3 datanodes) plus a Spark standalone master and 1 worker |
| Spark | 3.5.7 (Scala 2.12, Java 8), Python 3.10 |
| Delta Lake | `io.delta:delta-spark_2.12:3.3.3` (downloaded by `spark.jars.packages`) |
| Resources | 1 executor, 1 core, 1 GB (see `conf/spark-defaults.conf`) |

## Repository layout

| Path | Purpose |
|---|---|
| `conf/pipeline.json` | HDFS paths, the four date batches, codecs to test, timing repeats, dataset info |
| `conf/spark-defaults.conf` | Spark and Delta settings passed to every job with `--properties-file` |
| `src/lakehouse/transforms.py` | explicit CSV schema, cleaning, validation rules, de-duplication, violation parsing |
| `src/lakehouse/common.py` | Spark session, timing (median of runs), plan capture, HDFS sizes, REST metrics |
| `jobs/01_csv_to_parquet.py` | Task 2.1, 2.2, 2.5: explicit schema, year-partitioned Parquet, codec comparison |
| `jobs/02_csv_vs_parquet.py` | Task 2.3, 2.4: four equivalent queries on CSV and Parquet (time, size, plans) |
| `jobs/03_incremental_load.py` | Task 3.1, 3.2, 3.4, 5.1, 5.2: one batch into Bronze, Silver, quarantine and dq_results (idempotent) |
| `jobs/04_delta_operations.py` | Task 3.5: history, time travel, schema evolution and enforcement, constraints, MERGE, RESTORE |
| `jobs/05_gold.py` | Task 3.3: Gold KPI and aggregate tables |
| `jobs/06_analysis.py` | Task 4: KPIs, outcomes by time, risk, facility and ZIP, violation patterns |
| `jobs/07_optimization.py` | Task 5.3, 5.4: partition pruning, caching, broadcast join, repartitioning |
| `tests/test_transforms.py` | known-answer tests for the transformations (Spark local mode) |
| `tools/make_charts.py` | draws the report figures from `results/*.json` (host Python with matplotlib) |
| `tools/ui_demo.py` | reruns a pruned scan and both join strategies, then waits so the Spark UI (port 4040) can be screenshotted |
| `scripts/*.sh` | download, load into HDFS, run one job, run everything |
| `results/` | JSON results, `plans/` (`explain("formatted")` output), `logs/` (console output of each run) |

## How to run

Requirements: Docker Desktop with the course `docker-hadoop` cluster, Git Bash (on Windows) or any bash shell, and Python 3 with matplotlib on the host (only needed for the charts).

1. Start the cluster from the course folder:
   ```bash
   docker compose -f docker-compose.yml -f docker-compose.spark.yml up -d
   ```
2. Download the data. It goes outside the repository by default (`../food-data/raw`):
   ```bash
   bash scripts/get_data.sh
   ```
3. Put the CSV into HDFS (`/food/raw/food_inspections.csv`):
   ```bash
   bash scripts/load_raw_to_hdfs.sh ../food-data/raw/food_inspections.csv
   ```
4. Run everything, or one job at a time:
   ```bash
   bash scripts/run_all.sh
   bash scripts/run_job.sh jobs/03_incremental_load.py --batch 2
   bash scripts/run_job.sh jobs/03_incremental_load.py --batch 3 --tag rerun   # idempotency check
   ```
   `run_job.sh` copies `conf/`, `src/`, `jobs/`, `tests/` and `tools/` into the `spark-master` container. It then runs `spark-submit --properties-file conf/spark-defaults.conf` and copies `results/` back.
5. Draw the figures: `python tools/make_charts.py` (writes `results/figures/*.png`).

Without the course cluster, any Spark 3.5 installation works. Change `spark.master` in `conf/spark-defaults.conf` (for example `local[*]`). Then change the `hdfs://` paths in `conf/pipeline.json` to local or cloud paths, and run each job with `spark-submit --properties-file conf/spark-defaults.conf jobs/<job>.py`.

## Batches (date-based incremental load)

| Batch | Inspection dates | Mode |
|---|---|---|
| 1 | 2010-01-01 to 2018-06-30 | initial load (the old violation list, codes 1 to 45 and 70) |
| 2 | 2018-07-01 to 2021-12-31 | incremental (the new list from 1 July 2018) |
| 3 | 2022-01-01 to 2024-12-31 | incremental (pipeline v2 adds two lineage columns to Bronze, which is the schema-evolution case) |
| 4 | 2025-01-01 to 2026-12-31 | incremental |

Rerunning a batch never creates duplicates:

- Bronze appends with Delta `txnAppId`/`txnVersion`, so a repeated batch is skipped.
- Silver uses `MERGE` on `inspection_id`, which updates a row only if its hash changed.
- Violations, quarantine and dq_results are overwritten with `replaceWhere` on the batch's slice.

## Data source

City of Chicago Data Portal, *Food Inspections*, view `4ijn-s7e5`: https://data.cityofchicago.org/Health-Human-Services/Food-Inspections/4ijn-s7e5. Downloaded 2026-12-17 (full export, 320,014 rows, inspection dates 2010-01-04 to 2026-12-16).
