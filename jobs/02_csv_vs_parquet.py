"""Task 2.3, 2.4 - run the same four analytical queries on CSV and on Parquet and compare
execution time, storage size and the physical plans."""
import os
import re
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from lakehouse.common import (banner, get_spark, load_config, save_json, save_plan, show, storage,
                              time_it)
from lakehouse.transforms import read_raw_csv, with_year

cfg = load_config()
P = cfg["paths"]
REPEATS = cfg["experiments"]["timing_repeats"]
spark = get_spark("02_csv_vs_parquet")

# Both views expose the same columns, including inspection_year
# (computed on the fly for CSV, a partition column for Parquet).
with_year(read_raw_csv(spark, P["raw_csv"])).drop("_corrupt_record").createOrReplaceTempView("insp_csv")
spark.read.parquet(P["parquet"]).drop("_corrupt_record").createOrReplaceTempView("insp_parquet")

CONCL = "('Pass','Fail','Pass w/ Conditions')"
QUERIES = {
    "Q1_outcome_distribution": """
        SELECT results, COUNT(*) AS inspections
        FROM {t} GROUP BY results ORDER BY inspections DESC""",
    "Q2_fail_rate_by_risk_2023_2025": f"""
        SELECT inspection_year, risk, COUNT(*) AS inspections,
               ROUND(100 * AVG(CASE WHEN results = 'Fail' THEN 1 ELSE 0 END), 2) AS fail_pct
        FROM {{t}}
        WHERE inspection_year BETWEEN 2023 AND 2025 AND results IN {CONCL}
        GROUP BY inspection_year, risk ORDER BY inspection_year, risk""",
    "Q3_top_facility_types_by_fail_rate": f"""
        SELECT upper(trim(facility_type)) AS facility_type, COUNT(*) AS inspections,
               ROUND(100 * AVG(CASE WHEN results = 'Fail' THEN 1 ELSE 0 END), 2) AS fail_pct
        FROM {{t}} WHERE results IN {CONCL}
        GROUP BY upper(trim(facility_type)) HAVING COUNT(*) >= 500
        ORDER BY fail_pct DESC, facility_type LIMIT 10""",
    "Q4_rodent_mentions_per_year": """
        SELECT inspection_year, COUNT(*) AS inspections_mentioning_rodents
        FROM {t}
        WHERE upper(violations) LIKE '%RODENT%' OR upper(violations) LIKE '%MICE%'
        GROUP BY inspection_year ORDER BY inspection_year""",
}


def scan_facts(plan):
    """Pull the scan-related lines out of a formatted plan."""
    keys = ("Scan ", "ReadSchema", "PartitionFilters", "PushedFilters", "DataFilters", "Location")
    return [ln.strip() for ln in plan.splitlines() if any(ln.strip().startswith(k) for k in keys)][:12]


results = {"storage": {"csv": storage(spark, P["raw_csv"]), "parquet_snappy_by_year": storage(spark, P["parquet"])},
           "queries": {}}
for name, sql in QUERIES.items():
    banner(name)
    entry = {"sql": " ".join(sql.split())}
    answers = {}
    for fmt, view in (("csv", "insp_csv"), ("parquet", "insp_parquet")):
        # fresh DataFrame per run -> every run re-reads the files (no reused shuffle output)
        timing = time_it(lambda: spark.sql(sql.format(t=view)).collect(), repeats=REPEATS)
        q = spark.sql(sql.format(t=view))
        q.collect()                                   # run once so the plan shows the final AQE plan
        plan = save_plan(f"{name}_{fmt}", q)
        answers[fmt] = [tuple(r) for r in q.collect()]
        entry[fmt] = {"timing": timing, "scan": scan_facts(plan)}
        print(f"{fmt:8s} median={timing['median_s']:.3f}s runs={timing['runs_s']}", flush=True)
    entry["same_result"] = answers["csv"] == answers["parquet"]
    entry["speedup"] = round(entry["csv"]["timing"]["median_s"] / entry["parquet"]["timing"]["median_s"], 2)
    entry["output"] = show(spark.sql(sql.format(t="insp_parquet")), 25)
    print(f"same result on both formats: {entry['same_result']}  speed-up x{entry['speedup']}")
    results["queries"][name] = entry

save_json("02_csv_vs_parquet", results)
spark.stop()
