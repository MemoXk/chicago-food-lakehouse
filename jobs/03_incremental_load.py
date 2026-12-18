"""Task 3.1, 3.2, 3.4, 5.1, 5.2 - load ONE date-based batch through the lakehouse:

    Parquet (year-partitioned) -> Bronze Delta -> Silver Delta (+ parsed violations)
                                              \-> quarantine (invalid rows) + dq_results

Batch 1 is the initial load; later batches are incremental. Every write is idempotent:
  Bronze      APPEND with Delta's txnAppId/txnVersion -> a rerun of the same batch is skipped
  Silver      MERGE on inspection_id (update only if the row hash changed, insert new ids)
  violations  overwrite with replaceWhere on the batch's date range
  quarantine  overwrite with replaceWhere on _batch_id
  dq_results  overwrite with replaceWhere on batch_id

Usage: run_job.sh jobs/03_incremental_load.py --batch 2 [--tag rerun]
"""
import argparse
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql import types as T

from lakehouse.common import banner, delete_path, get_spark, load_config, save_json, show
from lakehouse.transforms import (BUSINESS_COLS, VALID_RESULTS, clean_inspections, dedupe,
                                  flag_duplicate_reports, parse_violations, to_silver)

RULES = {
    "E1_missing_inspection_id": ("error", "quarantine", "inspection_id is NULL"),
    "E2_missing_or_bad_date": ("error", "quarantine", "inspection_date is NULL or not MM/dd/yyyy"),
    "E3_future_date": ("error", "quarantine", "inspection_date is after the processing date"),
    "E4_unknown_result": ("error", "quarantine", "results not in the 7 documented values"),
    "E5_no_establishment_id": ("error", "quarantine", "no DBA name and no license number"),
    "E6_malformed_csv_row": ("error", "quarantine", "CSV line could not be parsed with the schema"),
    "E7_pass_contradicts_violations": ("error", "quarantine",
                                       "Pass although a critical/serious (1-29) violation is listed, pre-2018 rules"),
    "E8_duplicate_report": ("error", "quarantine (first copy kept)",
                            "same licence, name, address, date, type, result and violations, different id"),
    "W1_risk_missing_or_All": ("warning", "set risk='Unknown', risk_level NULL", "risk empty or 'All'"),
    "W2_facility_type_missing": ("warning", "set facility_type='UNKNOWN'", "facility type empty"),
    "W3_city_imputed_from_zip": ("warning", "city set to CHICAGO", "city empty but zip starts with 606"),
    "W4_city_misspelling_fixed": ("warning", "city set to CHICAGO", "e.g. CCHICAGO, CHICAGOO, 312CHICAGO"),
    "W5_outside_chicago_or_no_city": ("warning", "flag only", "city is not Chicago after cleaning"),
    "W6_zip_missing_or_invalid": ("warning", "zip set to NULL", "zip is not 5 digits"),
    "W7_no_coordinates": ("warning", "flag only", "latitude/longitude missing"),
    "W8_coordinates_out_of_bounds": ("warning", "coordinates set to NULL", "point outside the Chicago box"),
    "W9_violations_on_non_inspection_result": ("warning", "flag only",
                                               "violations listed on Out of Business / No Entry / Not Ready"),
}

ap = argparse.ArgumentParser()
ap.add_argument("--batch", type=int, required=True)
ap.add_argument("--tag", default="", help="label for the result file, e.g. 'rerun'")
args = ap.parse_args()

cfg = load_config()
P = cfg["paths"]
B = next(b for b in cfg["batches"] if b["id"] == args.batch)
RUN = f"batch{B['id']}" + (f"_{args.tag}" if args.tag else "")
Y0, Y1 = int(B["start"][:4]), int(B["end"][:4])
spark = get_spark(f"03_incremental_{RUN}")
spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "false")
rep = {"batch": B, "run": RUN, "steps": {}}


def is_delta(path):
    return DeltaTable.isDeltaTable(spark, path)


def snapshot():
    """Row count and latest version of every table this job writes."""
    snap = {}
    for name in ("bronze", "silver", "silver_violations", "quarantine", "dq_results"):
        p = P[name]
        if is_delta(p):
            snap[name] = {"rows": spark.read.format("delta").load(p).count(),
                          "version": DeltaTable.forPath(spark, p).history(1).first()["version"]}
        else:
            snap[name] = {"rows": 0, "version": None}
    return snap


def last_op(path):
    h = DeltaTable.forPath(spark, path).history(1).first()
    return {"version": h["version"], "operation": h["operation"],
            "metrics": dict(h["operationMetrics"] or {})}


rep["before"] = snapshot()
print("before:", rep["before"], flush=True)

# ---------------------------------------------------------------- 1. Bronze (APPEND, idempotent)
banner(f"{RUN}: Parquet -> Bronze  ({B['start']} .. {B['end']})")
t0 = time.perf_counter()
src = (spark.read.parquet(P["parquet"])
       .filter(F.col("inspection_year").between(Y0, Y1))          # partition pruning
       .filter(F.col("inspection_date").between(B["start"], B["end"])))
bronze_df = src.withColumn("_batch_id", F.lit(B["id"])).withColumn("_ingested_at", F.current_timestamp())
if B["id"] >= cfg["bronze"]["lineage_columns_from_batch"]:
    # Pipeline v2 adds two lineage columns -> schema evolution on the Bronze table.
    bronze_df = (bronze_df.withColumn("_source_file", F.input_file_name())
                 .withColumn("_record_hash", F.sha2(F.to_json(F.struct(*BUSINESS_COLS)), 256)))
(bronze_df.write.format("delta").mode("append")
 .option("txnAppId", cfg["bronze"]["txn_app_id"])
 .option("txnVersion", B["id"])          # same batch again -> Delta skips the write
 .option("mergeSchema", "true")
 .partitionBy("inspection_year")
 .save(P["bronze"]))
v_after = DeltaTable.forPath(spark, P["bronze"]).history(1).first()["version"]
rep["steps"]["bronze"] = {"source_rows": src.count(), "seconds": round(time.perf_counter() - t0, 2),
                          "version_before": rep["before"]["bronze"]["version"], "version_after": v_after,
                          "write_skipped_by_txn": v_after == rep["before"]["bronze"]["version"]}
print(rep["steps"]["bronze"], flush=True)

# ---------------------------------------------------------------- 2. Clean + validate
banner(f"{RUN}: Bronze -> clean + validate")
t0 = time.perf_counter()
bronze_batch = (spark.read.format("delta").load(P["bronze"])
                .filter(F.col("inspection_year").between(Y0, Y1))
                .filter(F.col("_batch_id") == B["id"]))
cleaned = flag_duplicate_reports(clean_inspections(bronze_batch)).cache()
n_in = cleaned.count()
valid = cleaned.filter(F.size("dq_errors") == 0)
invalid = cleaned.filter(F.size("dq_errors") > 0)
n_valid = valid.count()
n_exact_dupes = n_valid - valid.drop("_ingested_at").dropDuplicates().count()
n_id_dupes = n_valid - valid.select("inspection_id").distinct().count()
valid_dedup = dedupe(valid)
silver_batch = (to_silver(valid_dedup)
                .withColumn("_batch_id", F.lit(B["id"]))
                .withColumn("_processed_at", F.current_timestamp()))

# data-quality results for this batch (one row per rule)
counts = {r["code"]: r["n"] for r in
          cleaned.select(F.explode(F.concat("dq_errors", "dq_warnings")).alias("code"))
          .groupBy("code").agg(F.count("*").alias("n")).collect()}
dq_rows = [(B["id"], code, sev, action, desc, n_in, counts.get(code, 0),
            round(100.0 * counts.get(code, 0) / max(n_in, 1), 3))
           for code, (sev, action, desc) in RULES.items()]
dq_rows += [
    (B["id"], "D1_exact_duplicate_rows", "duplicate", "dropped", "identical rows in the batch",
     n_valid, n_exact_dupes, round(100.0 * n_exact_dupes / max(n_valid, 1), 3)),
    (B["id"], "D2_duplicate_inspection_id", "duplicate", "keep 1 row per id",
     "same inspection_id more than once", n_valid, n_id_dupes, round(100.0 * n_id_dupes / max(n_valid, 1), 3)),
]
dq_df = (spark.createDataFrame(dq_rows, "batch_id int, rule_id string, severity string, action string, "
                                        "description string, rows_checked long, rows_failed long, "
                                        "failed_pct double")
         .withColumn("checked_at", F.current_timestamp()))
rep["steps"]["validate"] = {"rows_in": n_in, "valid": n_valid, "invalid": n_in - n_valid,
                            "exact_duplicates": n_exact_dupes, "duplicate_ids": n_id_dupes,
                            "quarantined_by_rule": {k: v for k, v in counts.items() if k.startswith("E")},
                            "seconds": round(time.perf_counter() - t0, 2)}
print(rep["steps"]["validate"], flush=True)

# ---------------------------------------------------------------- 3. Silver (initial INSERT, then MERGE)
banner(f"{RUN}: Silver MERGE")
t0 = time.perf_counter()
if not is_delta(P["silver"]):
    # Create the empty table first so the constraints exist before any data arrives.
    # NOT NULL has to be part of the schema at creation time; CHECK constraints are added after.
    schema = T.StructType([T.StructField(f.name, f.dataType, f.name != "inspection_id")
                           for f in silver_batch.schema.fields])
    (DeltaTable.createIfNotExists(spark).location(P["silver"]).addColumns(schema)
     .partitionedBy("inspection_year").execute())
    tbl = f"delta.`{P['silver']}`"
    allowed = ", ".join(f"'{r}'" for r in VALID_RESULTS)
    spark.sql(f"ALTER TABLE {tbl} ADD CONSTRAINT valid_result CHECK (results IN ({allowed}))")
    spark.sql(f"ALTER TABLE {tbl} ADD CONSTRAINT valid_date CHECK (inspection_date >= '2010-01-01')")
    spark.sql(f"ALTER TABLE {tbl} ADD CONSTRAINT valid_risk_level "
              f"CHECK (risk_level IS NULL OR risk_level BETWEEN 1 AND 3)")
silver_empty = spark.read.format("delta").load(P["silver"]).limit(1).count() == 0
if silver_empty:
    silver_batch.write.format("delta").mode("append").save(P["silver"])
    mode = "initial load (INSERT into empty table)"
else:
    (DeltaTable.forPath(spark, P["silver"]).alias("t")
     .merge(silver_batch.alias("s"),
            f"t.inspection_year BETWEEN {Y0} AND {Y1} AND t.inspection_id = s.inspection_id")
     .whenMatchedUpdateAll(condition="t._row_hash <> s._row_hash")
     .whenNotMatchedInsertAll()
     .execute())
    mode = "incremental (MERGE on inspection_id)"
rep["steps"]["silver"] = {"mode": mode, "last_operation": last_op(P["silver"]),
                          "seconds": round(time.perf_counter() - t0, 2)}
print(rep["steps"]["silver"], flush=True)

# ---------------------------------------------------------------- 4. Silver violations (replaceWhere)
banner(f"{RUN}: parse violations")
t0 = time.perf_counter()
viol = parse_violations(valid_dedup).withColumn("_batch_id", F.lit(B["id"]))
w = viol.write.format("delta").partitionBy("inspection_year")
if is_delta(P["silver_violations"]):
    w = w.mode("overwrite").option("replaceWhere",
                                   f"inspection_date >= '{B['start']}' AND inspection_date <= '{B['end']}'")
else:
    w = w.mode("append")
w.save(P["silver_violations"])
rep["steps"]["silver_violations"] = {"last_operation": last_op(P["silver_violations"]),
                                     "seconds": round(time.perf_counter() - t0, 2)}

# ---------------------------------------------------------------- 5. Quarantine + DQ results
banner(f"{RUN}: quarantine + dq_results")
q_cols = BUSINESS_COLS + ["inspection_year", "_corrupt_record", "_batch_id", "_ingested_at", "dq_errors"]
quarantine = invalid.select(*q_cols).withColumn("_quarantined_at", F.current_timestamp())
for df, path, pred in ((quarantine, P["quarantine"], f"_batch_id = {B['id']}"),
                       (dq_df, P["dq_results"], f"batch_id = {B['id']}")):
    w = df.write.format("delta")
    w = w.mode("overwrite").option("replaceWhere", pred) if is_delta(path) else w.mode("append")
    w.save(path)
show(spark.read.format("delta").load(P["dq_results"]).filter(f"batch_id = {B['id']}")
     .select("rule_id", "severity", "rows_checked", "rows_failed", "failed_pct", "action")
     .orderBy("rule_id"), 30, truncate=False)

# ---------------------------------------------------------------- 6. After-state + duplicate check
rep["after"] = snapshot()
silver = spark.read.format("delta").load(P["silver"])
rep["duplicate_ids_in_silver"] = silver.groupBy("inspection_id").count().filter("count > 1").count()
rep["silver_rows_by_batch"] = {r["_batch_id"]: r["count"] for r in silver.groupBy("_batch_id").count().collect()}
print("after:", rep["after"], flush=True)
print("duplicate inspection_id values in Silver:", rep["duplicate_ids_in_silver"], flush=True)

if args.tag == "rerun":
    # Contrast: what a plain (non-idempotent) append would have done with the same rerun.
    tmp = f"{P['scratch']}/naive_append_demo"
    delete_path(spark, tmp)
    one_batch = src.limit(10**9)
    one_batch.write.format("delta").mode("append").save(tmp)
    first = spark.read.format("delta").load(tmp).count()
    one_batch.write.format("delta").mode("append").save(tmp)
    second = spark.read.format("delta").load(tmp).count()
    rep["naive_append_demo"] = {"after_first_run": first, "after_rerun": second}
    print("naive append demo:", rep["naive_append_demo"], flush=True)
    delete_path(spark, tmp)

save_json(f"03_incremental_{RUN}", rep)
cleaned.unpersist()
spark.stop()
