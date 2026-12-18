"""Task 3.5 - Delta Lake operations on the tables built by job 03:
table history, time travel (versionAsOf / timestampAsOf / SQL VERSION AS OF), schema evolution and
schema enforcement, CHECK constraints, an UPDATE+INSERT MERGE, and RESTORE.

The MERGE demo uses a small, clearly labelled *simulated* correction feed and is rolled back with
RESTORE at the end, so the analysis (jobs 05-06) runs on the real data only.
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from lakehouse.common import banner, get_spark, load_config, rows_to_dicts, save_json, show

cfg = load_config()
P = cfg["paths"]
spark = get_spark("04_delta_operations")
out = {}


def history(path, n=30):
    h = (DeltaTable.forPath(spark, path).history(n)
         .select("version", "timestamp", "operation", "operationParameters", "operationMetrics")
         .orderBy("version"))
    rows = []
    for r in h.collect():
        m = r["operationMetrics"] or {}
        keep = ["numOutputRows", "numTargetRowsInserted", "numTargetRowsUpdated", "numSourceRows",
                "numTargetFilesAdded", "numTargetFilesRemoved", "numFiles", "numRemovedFiles",
                "numRestoredFiles"]
        params = r["operationParameters"] or {}
        rows.append({"version": r["version"], "timestamp": str(r["timestamp"]), "operation": r["operation"],
                     "parameters": {k: v for k, v in params.items()
                                    if k in ("mode", "partitionBy", "predicate", "name", "expr", "version",
                                             "matchedPredicates", "notMatchedPredicates", "column")},
                     "metrics": {k: m[k] for k in keep if k in m}})
    return rows


def short_error(e):
    msg = str(e).strip().splitlines()
    return " ".join(msg[:3])[:600]


# ---------------------------------------------------------------- 1. history
banner("1. Table history (DESCRIBE HISTORY)")
for name in ("bronze", "silver", "silver_violations", "quarantine", "dq_results"):
    out[f"history_{name}"] = history(P[name])
show(spark.sql(f"DESCRIBE HISTORY delta.`{P['bronze']}`")
     .select("version", "timestamp", "operation", F.col("operationParameters")["mode"].alias("mode"),
             F.col("operationMetrics")["numOutputRows"].alias("rows_written")).orderBy("version"), 20, False)
show(spark.sql(f"DESCRIBE HISTORY delta.`{P['silver']}`")
     .select("version", "operation", F.col("operationMetrics")["numOutputRows"].alias("rows_out"),
             F.col("operationMetrics")["numTargetRowsInserted"].alias("inserted"),
             F.col("operationMetrics")["numTargetRowsUpdated"].alias("updated")).orderBy("version"), 20, False)

# ---------------------------------------------------------------- 2. time travel
banner("2. Time travel")
tt = []
for h in out["history_silver"]:
    v = h["version"]
    n = spark.read.format("delta").option("versionAsOf", v).load(P["silver"]).count()
    tt.append({"version": v, "operation": h["operation"], "rows": n})
    print(f"silver VERSION AS OF {v:2d} ({h['operation']:>22s}) -> {n:,} rows", flush=True)
out["silver_rows_per_version"] = tt
first_load = next(x for x in tt if x["rows"] > 0)
sql_v = spark.sql(f"SELECT COUNT(*) AS n FROM delta.`{P['silver']}` VERSION AS OF {first_load['version']}").first()["n"]
# commit timestamp formatted by Spark itself (session time zone), so timestampAsOf reads it back the same way
ts = (spark.sql(f"DESCRIBE HISTORY delta.`{P['silver']}`")
      .filter(F.col("version") == first_load["version"])
      .select(F.date_format("timestamp", "yyyy-MM-dd HH:mm:ss.SSS").alias("ts")).first()["ts"])
by_ts = spark.read.format("delta").option("timestampAsOf", ts).load(P["silver"]).count()
out["time_travel_sql"] = {"query": f"SELECT COUNT(*) FROM delta.`silver` VERSION AS OF {first_load['version']}",
                          "rows": sql_v, "timestampAsOf": ts, "rows_by_timestamp": by_ts}
print(out["time_travel_sql"], flush=True)

# ---------------------------------------------------------------- 3. schema evolution + enforcement
banner("3. Schema evolution (Bronze) and schema enforcement")
bh = out["history_bronze"]
v_first, v_last = bh[0]["version"], bh[-1]["version"]
cols_old = spark.read.format("delta").option("versionAsOf", v_first).load(P["bronze"]).columns
cols_new = spark.read.format("delta").load(P["bronze"]).columns
out["schema_evolution"] = {"bronze_version_first": v_first, "bronze_version_latest": v_last,
                           "columns_at_first_version": len(cols_old), "columns_now": len(cols_new),
                           "added_columns": [c for c in cols_new if c not in cols_old]}
lineage = (spark.read.format("delta").load(P["bronze"])
           .groupBy("_batch_id")
           .agg(F.count("*").alias("rows"),
                F.sum(F.col("_record_hash").isNotNull().cast("int")).alias("rows_with_record_hash"))
           .orderBy("_batch_id"))
out["schema_evolution"]["lineage_by_batch"] = show(lineage, 10, False)
print(out["schema_evolution"], flush=True)

# enforcement: an append with an unexpected column and no mergeSchema must be rejected
bad = (spark.read.format("delta").load(P["bronze"]).limit(1)
       .withColumn("unexpected_column", F.lit("x")))
v_before = DeltaTable.forPath(spark, P["bronze"]).history(1).first()["version"]
try:
    bad.write.format("delta").mode("append").save(P["bronze"])
    out["schema_enforcement"] = {"rejected": False}
except Exception as e:  # AnalysisException from Delta
    out["schema_enforcement"] = {"rejected": True, "error": short_error(e)}
out["schema_enforcement"]["bronze_version_unchanged"] = (
    DeltaTable.forPath(spark, P["bronze"]).history(1).first()["version"] == v_before)
print(out["schema_enforcement"], flush=True)

# ---------------------------------------------------------------- 4. constraints
banner("4. CHECK / NOT NULL constraints on Silver")
detail_props = spark.sql(f"DESCRIBE DETAIL delta.`{P['silver']}`").first()["properties"] or {}
out["constraints"] = {k: v for k, v in detail_props.items() if k.startswith("delta.constraints")}
out["not_null_columns"] = [f.name for f in spark.read.format("delta").load(P["silver"]).schema.fields
                           if not f.nullable]
for k, v in out["constraints"].items():
    print(f"{k} = {v}")
print("NOT NULL columns:", out["not_null_columns"], flush=True)
sample = spark.read.format("delta").load(P["silver"]).limit(1)
attempts = {
    "invalid_result": sample.withColumn("inspection_id", F.lit(990000001)).withColumn("results", F.lit("Passed")),
    "date_before_2010": sample.withColumn("inspection_id", F.lit(990000002))
                              .withColumn("inspection_date", F.to_date(F.lit("2009-12-31"))),
    "null_inspection_id": sample.withColumn("inspection_id", F.lit(None).cast("int")),
}
v_before = DeltaTable.forPath(spark, P["silver"]).history(1).first()["version"]
out["constraint_tests"] = {}
for name, df in attempts.items():
    try:
        df.write.format("delta").mode("append").save(P["silver"])
        out["constraint_tests"][name] = {"rejected": False}
    except Exception as e:
        out["constraint_tests"][name] = {"rejected": True, "error": short_error(e)}
    print(name, out["constraint_tests"][name], flush=True)
out["constraint_tests"]["silver_version_unchanged"] = (
    DeltaTable.forPath(spark, P["silver"]).history(1).first()["version"] == v_before)

# ---------------------------------------------------------------- 5. MERGE with updates + RESTORE
banner("5. MERGE (update + insert) with a SIMULATED correction feed, then RESTORE")
silver = spark.read.format("delta").load(P["silver"])
v_pre = DeltaTable.forPath(spark, P["silver"]).history(1).first()["version"]
targets = (silver.filter("inspection_year = 2026 AND results = 'Pass w/ Conditions'")
           .orderBy("inspection_id").limit(2))
ids = [r["inspection_id"] for r in targets.select("inspection_id").collect()]
corrections = (targets.withColumn("results", F.lit("Pass")).withColumn("outcome", F.lit("Pass"))
               .withColumn("_row_hash", F.sha2(F.concat_ws("|", "_row_hash", F.lit("corrected")), 256)))
new_row = (silver.filter("inspection_year = 2026").orderBy("inspection_id").limit(1)
           .withColumn("inspection_id", F.lit(990000010))
           .withColumn("dba_name", F.lit("DEMO ROW - SIMULATED LATE ARRIVAL")))
feed = corrections.unionByName(new_row)
(DeltaTable.forPath(spark, P["silver"]).alias("t")
 .merge(feed.alias("s"), "t.inspection_year = 2026 AND t.inspection_id = s.inspection_id")
 .whenMatchedUpdateAll(condition="t._row_hash <> s._row_hash")
 .whenNotMatchedInsertAll()
 .execute())
h = DeltaTable.forPath(spark, P["silver"]).history(1).first()
v_merge = h["version"]
m = dict(h["operationMetrics"])
watch = ids + [990000010]
before = (spark.read.format("delta").option("versionAsOf", v_pre).load(P["silver"])
          .filter(F.col("inspection_id").isin(watch)).select("inspection_id", "dba_name", "results"))
after = (spark.read.format("delta").load(P["silver"])
         .filter(F.col("inspection_id").isin(watch)).select("inspection_id", "dba_name", "results"))
out["merge_demo"] = {"version_before": v_pre, "version_after_merge": v_merge,
                     "metrics": {k: m.get(k) for k in ("numSourceRows", "numTargetRowsUpdated",
                                                       "numTargetRowsInserted", "numTargetFilesAdded",
                                                       "numTargetFilesRemoved")},
                     "rows_before (VERSION AS OF %d)" % v_pre: show(before.orderBy("inspection_id"), 5, False),
                     "rows_after_merge": show(after.orderBy("inspection_id"), 5, False)}
spark.sql(f"RESTORE TABLE delta.`{P['silver']}` TO VERSION AS OF {v_pre}")
h = DeltaTable.forPath(spark, P["silver"]).history(1).first()
restored = (spark.read.format("delta").load(P["silver"])
            .filter(F.col("inspection_id").isin(watch)).select("inspection_id", "dba_name", "results"))
out["restore"] = {"version": h["version"], "operation": h["operation"],
                  "restored_to": v_pre, "rows_after_restore": show(restored.orderBy("inspection_id"), 5, False),
                  "row_count_now": spark.read.format("delta").load(P["silver"]).count()}
print(out["merge_demo"]["metrics"], out["restore"]["operation"], flush=True)

# ---------------------------------------------------------------- 6. table details
banner("6. DESCRIBE DETAIL")
det = {}
for name in ("bronze", "silver", "silver_violations", "quarantine", "dq_results"):
    d = spark.sql(f"DESCRIBE DETAIL delta.`{P[name]}`").first()
    det[name] = {"numFiles": d["numFiles"], "sizeInBytes": d["sizeInBytes"],
                 "partitionColumns": d["partitionColumns"],
                 "rows": spark.read.format("delta").load(P[name]).count()}
out["table_details"] = det
print(det, flush=True)
out["silver_schema"] = spark.read.format("delta").load(P["silver"])._jdf.schema().treeString()
out["violations_schema"] = spark.read.format("delta").load(P["silver_violations"])._jdf.schema().treeString()
# ---------------------------------------------------------------- 7. data-quality results
banner("7. Data-quality results (all batches) and quarantine")
dq = spark.read.format("delta").load(P["dq_results"])
dq_pivot = (dq.groupBy("rule_id", "severity", "action").pivot("batch_id").agg(F.first("rows_failed"))
            .orderBy("rule_id"))
out["dq_results"] = rows_to_dicts(dq_pivot)
out["dq_rows_checked"] = {r["batch_id"]: r["n"] for r in
                          dq.groupBy("batch_id").agg(F.max("rows_checked").alias("n")).collect()}
show(dq_pivot, 30, False)
q = spark.read.format("delta").load(P["quarantine"])
out["quarantine_by_reason"] = rows_to_dicts(
    q.select(F.explode("dq_errors").alias("reason"), "_batch_id").groupBy("reason").pivot("_batch_id").count()
    .orderBy("reason"))
out["quarantine_sample"] = show(
    q.select("inspection_id", "license_no", "inspection_date", "results",
             F.substring("violations", 1, 38).alias("violations"), "dq_errors").orderBy("inspection_id"), 6, False)
sv = spark.read.format("delta").load(P["silver"])
vt = spark.read.format("delta").load(P["silver_violations"])
sample_id = vt.filter("inspection_year = 2026").agg(F.max("inspection_id")).first()[0]
out["violations_sample"] = show(
    vt.filter(F.col("inspection_id") == sample_id)
    .select("inspection_id", "violation_seq", "violation_code", F.substring("violation_desc", 1, 34).alias("violation_desc"),
            F.substring("violation_comment", 1, 30).alias("violation_comment"), "severity")
    .orderBy("violation_seq"), 6, False)
out["silver_sample"] = show(
    sv.filter("inspection_year = 2026").orderBy(F.desc("inspection_id"))
    .select("inspection_id", "facility_group", "risk_level", "city", "zip", "inspection_category",
            "is_reinspection", "outcome", "violation_count", "dq_warnings"), 4, False)
out["silver_warning_counts"] = rows_to_dicts(
    sv.select(F.explode("dq_warnings").alias("warning")).groupBy("warning").count().orderBy("warning"))
out["silver_rows_with_any_warning"] = sv.filter(F.size("dq_warnings") > 0).count()
save_json("04_delta_operations", out)
spark.stop()
