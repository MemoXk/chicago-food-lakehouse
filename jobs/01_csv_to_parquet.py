"""Task 2.1, 2.2, 2.5 - load the CSV with an explicit schema, write year-partitioned Parquet,
and compare Parquet compression codecs (size, write time, scan time)."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from pyspark.sql import functions as F

from lakehouse.common import (banner, get_spark, load_config, save_json, save_plan, save_text, show,
                              storage, time_it, timed_once)
from lakehouse.transforms import read_raw_csv, with_year

cfg = load_config()
P = cfg["paths"]
spark = get_spark("01_csv_to_parquet")
out = {}

banner("1. Load CSV with an explicit schema")
raw = read_raw_csv(spark, P["raw_csv"])
save_text("schema_raw_csv.txt", raw._jdf.schema().treeString())
raw.printSchema()
raw = raw.cache()
n_rows, t_count = timed_once(lambda: raw.count())
n_corrupt = raw.filter(F.col("_corrupt_record").isNotNull()).count()
rng = raw.agg(F.min("inspection_date").alias("min_date"), F.max("inspection_date").alias("max_date")).first()
print(f"rows={n_rows:,}  malformed rows={n_corrupt}  dates {rng.min_date} .. {rng.max_date}")
out["csv"] = {"rows": n_rows, "malformed_rows": n_corrupt, "min_date": rng.min_date, "max_date": rng.max_date,
              "csv_input_partitions": raw.rdd.getNumPartitions(), "storage": storage(spark, P["raw_csv"])}
out["sample_rows"] = show(raw.select("inspection_id", "dba_name", "facility_type", "risk", "inspection_date",
                                     "results", "latitude"), 5)
raw.unpersist()

banner("2. Write Parquet partitioned by inspection_year (snappy)")
df = with_year(read_raw_csv(spark, P["raw_csv"]))
# One shuffle by the partition column -> one file per year instead of (tasks x years) small files.
writer = (df.repartition("inspection_year").write.mode("overwrite")
          .option("compression", "snappy").partitionBy("inspection_year"))
_, t_write = timed_once(lambda: writer.parquet(P["parquet"]))
pq = spark.read.parquet(P["parquet"])
save_text("schema_parquet.txt", pq._jdf.schema().treeString())
out["parquet_partitioned"] = {"write_s": t_write, "storage": storage(spark, P["parquet"]),
                              "rows": pq.count(),
                              "partitions": sorted(r[0] for r in pq.select("inspection_year").distinct().collect())}
by_year = pq.groupBy("inspection_year").count().orderBy("inspection_year")
out["rows_per_year"] = {r["inspection_year"]: r["count"] for r in by_year.collect()}
show(by_year, 30)

# Same data without partitioning (used by the partition-pruning experiment in job 07).
_, t_flat = timed_once(lambda: df.coalesce(4).write.mode("overwrite").option("compression", "snappy")
                       .parquet(P["parquet_flat"]))
out["parquet_flat"] = {"write_s": t_flat, "storage": storage(spark, P["parquet_flat"])}
print(out["parquet_partitioned"]["storage"], out["parquet_flat"]["storage"])

banner("3. Compression codecs (same data, 4 files each)")
codecs = {}
src = spark.read.parquet(P["parquet_flat"]).cache()
src.count()
for codec in cfg["experiments"]["codecs"]:
    path = f'{P["codec_dir"]}/{codec}'
    # write 3 times and keep the median (single writes to HDFS vary a lot)
    tw = time_it(lambda: src.coalesce(4).write.mode("overwrite").option("compression", codec).parquet(path),
                 repeats=3, warmup=0)
    t_w = tw["median_s"]
    # Scan query that has to read and decompress the largest column (violations).
    # A new DataFrame is built for every run, so no shuffle output is reused between runs.
    def scan(p=path):
        return (spark.read.parquet(p).groupBy("results")
                .agg(F.count("*").alias("n"), F.sum(F.length("violations")).alias("chars")))
    tq = time_it(lambda: scan().collect(), repeats=cfg["experiments"]["timing_repeats"])
    codecs[codec] = {"write_s": t_w, "write_runs_s": tw["runs_s"], "storage": storage(spark, path), "scan_query": tq}
    print(f"{codec:13s} size={codecs[codec]['storage']['mb']:8.2f} MB  write={t_w:6.2f}s  "
          f"scan median={tq['median_s']:.3f}s", flush=True)
    if codec == "zstd":
        q = scan(); q.collect(); save_plan("codec_scan_zstd", q)
src.unpersist()
out["codecs"] = codecs
save_json("01_csv_to_parquet", out)
spark.stop()
