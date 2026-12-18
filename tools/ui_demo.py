"""Keeps a Spark application (and its UI on port 4040) alive for screenshots of the SQL tab.
Runs a partition-pruned query and the two join strategies, then waits.

    bash scripts/run_job.sh tools/ui_demo.py        (UI: http://localhost:4040/SQL/)
"""
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from pyspark.sql import functions as F

from lakehouse.common import get_spark, load_config

cfg = load_config()
P = cfg["paths"]
spark = get_spark("ui_demo_for_screenshots")

spark.sparkContext.setJobDescription("pruned scan: Parquet, inspection_year = 2024")
spark.read.parquet(P["parquet"]).filter("inspection_year = 2024").groupBy("results").count().collect()

v = spark.read.format("delta").load(P["silver_violations"]).select("inspection_id", "violation_code")
i = spark.read.format("delta").load(P["silver"]).select("inspection_id", "facility_group", "outcome")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
spark.sparkContext.setJobDescription("join: sort-merge (broadcast disabled)")
v.join(i, "inspection_id").groupBy("facility_group").count().collect()
spark.sparkContext.setJobDescription("join: broadcast hint")
v.join(F.broadcast(i), "inspection_id").groupBy("facility_group").count().collect()

print("UI ready at http://localhost:4040/SQL/ - waiting", flush=True)
time.sleep(int(os.environ.get("UI_WAIT_SECONDS", "240")))
spark.stop()
