"""Shared helpers: config, Spark session, timing, plans, storage sizes and result files."""
import json
import os
import statistics
import time

from pyspark.sql import SparkSession

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
RESULTS = os.path.join(REPO, "results")


def load_config():
    path = os.environ.get("PIPELINE_CONFIG", os.path.join(REPO, "conf", "pipeline.json"))
    with open(path) as f:
        return json.load(f)


def get_spark(app_name):
    """Spark session with Delta Lake enabled (cluster settings come from conf/spark-defaults.conf)."""
    spark = (SparkSession.builder.appName(app_name)
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog",
                     "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


def banner(title):
    line = "=" * 78
    print(f"\n{line}\n{title}\n{line}", flush=True)


# ---------------------------------------------------------------- result files
def save_json(name, obj):
    os.makedirs(RESULTS, exist_ok=True)
    path = os.path.join(RESULTS, f"{name}.json")
    with open(path, "w") as f:
        json.dump(obj, f, indent=2, default=str)
    print(f"[saved] results/{name}.json", flush=True)
    return path


def load_json(name):
    with open(os.path.join(RESULTS, f"{name}.json")) as f:
        return json.load(f)


def save_text(rel_path, text):
    path = os.path.join(RESULTS, rel_path)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        f.write(text)
    print(f"[saved] results/{rel_path}", flush=True)


def rows_to_dicts(df, limit=None):
    rows = df.limit(limit).collect() if limit else df.collect()
    return [r.asDict(recursive=True) for r in rows]


def show(df, n=20, truncate=True):
    """Print a DataFrame (like df.show) and also return the text."""
    text = df._jdf.showString(n, 20 if truncate else 0, False)
    print(text, flush=True)
    return text


# ---------------------------------------------------------------- plans & timing
def plan_string(df, mode="formatted"):
    """Same text as df.explain(mode), returned as a string."""
    return df.sparkSession._jvm.PythonSQLUtils.explainString(df._jdf.queryExecution(), mode)


def save_plan(name, df, mode="formatted"):
    text = plan_string(df, mode)
    save_text(os.path.join("plans", f"{name}.txt"), text)
    return text


def time_it(action, repeats=5, warmup=1):
    """Run `action` warmup+repeats times; report the median of the timed runs."""
    for _ in range(warmup):
        action()
    runs = []
    for _ in range(repeats):
        t0 = time.perf_counter()
        action()
        runs.append(time.perf_counter() - t0)
    return {"median_s": round(statistics.median(runs), 3), "min_s": round(min(runs), 3),
            "max_s": round(max(runs), 3), "runs_s": [round(r, 3) for r in runs]}


def timed_once(action):
    t0 = time.perf_counter()
    out = action()
    return out, round(time.perf_counter() - t0, 3)


# ---------------------------------------------------------------- HDFS helpers
def _fs(spark, path):
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()), p


def exists(spark, path):
    fs, p = _fs(spark, path)
    return fs.exists(p)


def delete_path(spark, path):
    fs, p = _fs(spark, path)
    if fs.exists(p):
        fs.delete(p, True)


def storage(spark, path, data_only=True):
    """Bytes and file count under a path. data_only skips _delta_log, _SUCCESS and crc files."""
    fs, p = _fs(spark, path)
    if not fs.exists(p):
        return {"bytes": 0, "files": 0}
    it = fs.listFiles(p, True)
    total, files = 0, 0
    while it.hasNext():
        st = it.next()
        sp = st.getPath().toString()
        name = st.getPath().getName()
        if data_only and ("/_delta_log" in sp or name.startswith(("_", ".")) or name.endswith(".crc")):
            continue
        total += st.getLen()
        files += 1
    return {"bytes": total, "files": files, "mb": round(total / 1024 / 1024, 2)}


# ---------------------------------------------------------------- SQL metrics from the Spark UI REST API
def last_sql_metrics(spark, wanted=("Scan", "InMemoryTableScan", "Exchange", "BroadcastExchange",
                                    "SortMergeJoin", "BroadcastHashJoin")):
    """Metrics of the most recent SQL execution (files read, bytes read, rows, shuffle size, ...)."""
    import urllib.request
    sc = spark.sparkContext
    url = (f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/sql"
           f"?details=true&planDescription=false&offset=0&length=100000")
    try:
        data = json.load(urllib.request.urlopen(url, timeout=30))
    except Exception as e:  # UI disabled or not reachable
        return {"error": str(e)}
    ex = max(data, key=lambda e: e["id"])
    nodes = []
    for n in ex.get("nodes", []):
        if n["nodeName"].startswith(wanted):
            metrics = {m["name"]: " ".join(m["value"].split()) for m in n.get("metrics", [])}
            nodes.append({"node": n["nodeName"], "metrics": metrics})
    return {"execution_id": ex["id"], "duration_ms": ex.get("duration"), "nodes": nodes}
