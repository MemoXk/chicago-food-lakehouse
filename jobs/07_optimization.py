"""Task 5.3, 5.4 - before/after measurements for four optimisation techniques, each with
explain("formatted") plans and scan metrics taken from the Spark UI REST API:

  A. partition pruning      flat Parquet vs year-partitioned Parquet (and the same filter written on
                            inspection_date only, which cannot prune)
  B. caching                a 4-query workload on Silver, without and with an in-memory cache
  C. broadcast join         violations x inspections as sort-merge join vs broadcast hash join
  D. repartitioning         320 small files vs the same data compacted into 3 files
"""
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from pyspark.sql import functions as F

from lakehouse.common import (banner, delete_path, get_spark, last_sql_metrics, load_config, save_json,
                              save_plan, storage, time_it)

cfg = load_config()
P = cfg["paths"]
R = cfg["experiments"]["timing_repeats"]
spark = get_spark("07_optimization")
out = {}


def measure(name, build, repeats=R):
    """Time `build().collect()` (fresh DataFrame each run), then save the plan and the scan metrics."""
    timing = time_it(lambda: build().collect(), repeats=repeats)
    df = build()
    rows = df.collect()
    plan = save_plan(name, df)
    metrics = last_sql_metrics(spark)
    print(f"{name:45s} median={timing['median_s']:.3f}s  runs={timing['runs_s']}", flush=True)
    return {"timing": timing, "metrics": metrics, "result_rows": len(rows),
            "plan_head": [ln for ln in plan.splitlines() if ln.strip()][:14]}


# ---------------------------------------------------------------- A. partition pruning
banner("A. Partition pruning")
YEAR_SQL = """
    SELECT upper(trim(facility_type)) AS facility_type, COUNT(*) AS inspections,
           ROUND(100 * AVG(CASE WHEN results = 'Fail' THEN 1 ELSE 0 END), 2) AS fail_pct
    FROM {t} WHERE {pred} AND results IN ('Pass','Fail','Pass w/ Conditions')
    GROUP BY upper(trim(facility_type)) ORDER BY inspections DESC LIMIT 10"""
spark.read.parquet(P["parquet_flat"]).createOrReplaceTempView("flat")
spark.read.parquet(P["parquet"]).createOrReplaceTempView("by_year")
date_pred = "inspection_date BETWEEN DATE'2024-01-01' AND DATE'2024-12-31'"
A = {
    "A0_flat_parquet_date_filter": lambda: spark.sql(YEAR_SQL.format(t="flat", pred=date_pred)),
    "A1_partitioned_date_filter_only": lambda: spark.sql(YEAR_SQL.format(t="by_year", pred=date_pred)),
    "A2_partitioned_partition_filter": lambda: spark.sql(
        YEAR_SQL.format(t="by_year", pred="inspection_year = 2024 AND " + date_pred)),
}
out["A_partition_pruning"] = {k: measure(k, f) for k, f in A.items()}
same = len({tuple(map(tuple, f().collect())) for f in A.values()}) == 1
out["A_partition_pruning"]["same_result"] = same
print("same result:", same)

# ---------------------------------------------------------------- B. caching
banner("B. Caching (4-query workload on Silver)")
COLS = ["inspection_id", "inspection_year", "risk", "facility_group", "zip", "outcome",
        "violation_count", "inspection_category", "is_reinspection"]


def workload(df):
    q = [df.groupBy("inspection_year", "outcome").count(),
         df.groupBy("risk").agg(F.avg((F.col("outcome") == "Fail").cast("int"))),
         df.groupBy("facility_group").agg(F.avg("violation_count")),
         df.filter("is_reinspection").groupBy("inspection_category", "outcome").count()]
    for x in q:
        x.collect()
    return q


def base():
    return spark.read.format("delta").load(P["silver"]).select(*COLS)


no_cache = time_it(lambda: workload(base()), repeats=3)
q_nc = base().groupBy("risk").agg(F.avg((F.col("outcome") == "Fail").cast("int")))
q_nc.collect()
save_plan("B0_no_cache_query", q_nc)
m_nc = last_sql_metrics(spark)

cached = base().cache()
t0 = time.perf_counter()
n = cached.count()                                     # materialise the cache once
t_fill = round(time.perf_counter() - t0, 3)
with_cache = time_it(lambda: workload(cached), repeats=3)
q_c = cached.groupBy("risk").agg(F.avg((F.col("outcome") == "Fail").cast("int")))
q_c.collect()
save_plan("B1_cached_query", q_c)
m_c = last_sql_metrics(spark)
storage_info = [{"name": r.name(), "mem_bytes": r.memSize(), "disk_bytes": r.diskSize(),
                 "cached_partitions": r.numCachedPartitions()}
                for r in spark.sparkContext._jsc.sc().getRDDStorageInfo()]
cached.unpersist()
out["B_caching"] = {"rows": n, "workload_no_cache": no_cache, "cache_fill_s": t_fill,
                    "workload_with_cache": with_cache, "cache_storage": storage_info,
                    "metrics_no_cache": m_nc, "metrics_cached": m_c}
print(f"no cache median={no_cache['median_s']}s  cache fill={t_fill}s  cached median={with_cache['median_s']}s")

# ---------------------------------------------------------------- C. broadcast join
banner("C. Broadcast join (violations x inspections)")


def join_query(hint):
    v = spark.read.format("delta").load(P["silver_violations"]).select("inspection_id", "violation_code",
                                                                        "food_code_era")
    i = spark.read.format("delta").load(P["silver"]).select("inspection_id", "facility_group", "outcome")
    i = F.broadcast(i) if hint else i
    return (v.join(i, "inspection_id")
            .groupBy("facility_group", "food_code_era")
            .agg(F.count("*").alias("citations"),
                 F.round(100 * F.avg((F.col("outcome") == "Fail").cast("int")), 2).alias("fail_pct")))


spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")            # force the shuffle join
spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")   # and stop AQE switching it
out["C_broadcast_join"] = {"C0_sort_merge_join": measure("C0_sort_merge_join", lambda: join_query(False)),
                           "C1_broadcast_hash_join": measure("C1_broadcast_hash_join", lambda: join_query(True))}
spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")
spark.conf.unset("spark.sql.adaptive.autoBroadcastJoinThreshold")

# ---------------------------------------------------------------- D. repartitioning / small files
banner("D. Repartitioning: 320 small files vs 3 compacted files")
small = f"{P['scratch']}/small_files_320"
delete_path(spark, small)
spark.read.parquet(P["parquet_flat"]).repartition(320).write.mode("overwrite").parquet(small)


def agg_on(path):
    return (spark.read.parquet(path).groupBy("risk", "results")
            .agg(F.count("*").alias("n"), F.avg(F.length("violations")).alias("avg_len")))


out["D_repartition"] = {
    "storage_small": storage(spark, small), "storage_compacted": storage(spark, P["parquet_flat"]),
    "D0_320_small_files": measure("D0_320_small_files", lambda: agg_on(small)),
    "D1_3_compacted_files": measure("D1_3_compacted_files", lambda: agg_on(P["parquet_flat"])),
}
delete_path(spark, small)

save_json("07_optimization", out)
spark.stop()
