"""Task 3.3 - Gold Delta tables (rebuilt from Silver on every run, so they are idempotent).

KPI definitions (conclusive = Pass, Pass w/ Conditions or Fail):
  K1 pass rate            (Pass + Pass w/ Conditions) / conclusive
  K2 fail rate            Fail / conclusive
  K3 re-inspection pass   passing re-inspections / conclusive re-inspections
  K4 violation density    average violations per conclusive inspection
  K5 follow-up time       median days from a Fail to the same licence's next inspection
  K6 wasted visits        share of visits with no inspection (Out of Business, No Entry, Not Ready, ...)
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from lakehouse.common import banner, get_spark, load_config, save_json, show

cfg = load_config()
P = cfg["paths"]
spark = get_spark("05_gold")
G = P["gold"]

silver = spark.read.format("delta").load(P["silver"]).cache()
viol = spark.read.format("delta").load(P["silver_violations"])
silver.createOrReplaceTempView("silver")
viol.createOrReplaceTempView("violations")
print("silver rows:", silver.count())

CONCL = "outcome IN ('Pass','Pass w/ Conditions','Fail')"


def outcome_aggs():
    c = F.col("outcome")
    concl = c.isin("Pass", "Pass w/ Conditions", "Fail")
    return [
        F.count("*").alias("visits"),
        F.sum(concl.cast("int")).alias("inspections"),
        F.sum((c == "Pass").cast("int")).alias("pass"),
        F.sum((c == "Pass w/ Conditions").cast("int")).alias("pass_w_conditions"),
        F.sum((c == "Fail").cast("int")).alias("fail"),
        F.round(100 * F.sum(c.isin("Pass", "Pass w/ Conditions").cast("int")) / F.sum(concl.cast("int")), 2)
         .alias("pass_rate_pct"),
        F.round(100 * F.sum((c == "Fail").cast("int")) / F.sum(concl.cast("int")), 2).alias("fail_rate_pct"),
        F.round(100 * F.sum((c == "Pass w/ Conditions").cast("int")) / F.sum(concl.cast("int")), 2)
         .alias("pwc_rate_pct"),
        F.round(F.avg(F.when(concl, F.col("violation_count"))), 2).alias("avg_violations"),
        F.round(100 * F.sum((~concl).cast("int")) / F.count("*"), 2).alias("wasted_visit_pct"),
    ]


def save(df, name):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(f"{G}/{name}")
    n = spark.read.format("delta").load(f"{G}/{name}").count()
    print(f"[gold] {name}: {n} rows", flush=True)
    return n


tables = {}
banner("Gold tables")

# follow-up after a Fail (K5): next inspection of the same licence
w = Window.partitionBy("license_no").orderBy("inspection_date", "inspection_id")
seq = (silver.filter("license_no IS NOT NULL AND license_no > 0")
       .withColumn("next_date", F.lead("inspection_date").over(w))
       .withColumn("next_outcome", F.lead("outcome").over(w)))
fails = (seq.filter("outcome = 'Fail'")
         .withColumn("days_to_next", F.datediff("next_date", "inspection_date")))
followup = (fails.groupBy("inspection_year").agg(
    F.count("*").alias("fails"),
    F.sum(F.col("next_date").isNotNull().cast("int")).alias("with_next_visit"),
    F.percentile_approx("days_to_next", 0.5).alias("median_days_to_next"),
    F.round(100 * F.avg((F.col("days_to_next") <= 30).cast("int")), 2).alias("next_within_30d_pct"),
    F.round(100 * F.avg(F.when(F.col("next_outcome").isin("Pass", "Pass w/ Conditions"), 1)
                        .when(F.col("next_outcome") == "Fail", 0)), 2).alias("next_visit_pass_pct"))
    .orderBy("inspection_year"))
tables["gold_followup_after_fail"] = save(followup, "gold_followup_after_fail")

reinsp = (silver.filter(F.col("is_reinspection"))
          .groupBy("inspection_year")
          .agg(F.round(100 * F.avg(F.when(F.col("outcome").isin("Pass", "Pass w/ Conditions"), 1)
                                   .when(F.col("outcome") == "Fail", 0)), 2).alias("reinspection_pass_rate_pct")))
yearly = (silver.groupBy("inspection_year").agg(*outcome_aggs())
          .join(reinsp, "inspection_year", "left")
          .join(followup.select("inspection_year", "median_days_to_next"), "inspection_year", "left")
          .orderBy("inspection_year"))
tables["gold_kpi_yearly"] = save(yearly, "gold_kpi_yearly")

overall = silver.agg(*outcome_aggs()).crossJoin(
    silver.filter(F.col("is_reinspection")).agg(
        F.round(100 * F.avg(F.when(F.col("outcome").isin("Pass", "Pass w/ Conditions"), 1)
                            .when(F.col("outcome") == "Fail", 0)), 2).alias("reinspection_pass_rate_pct"))
).crossJoin(fails.agg(F.percentile_approx("days_to_next", 0.5).alias("median_days_to_next"),
                      F.round(100 * F.avg((F.col("days_to_next") <= 30).cast("int")), 2)
                      .alias("next_within_30d_pct")))
tables["gold_kpi_overall"] = save(overall, "gold_kpi_overall")

tables["gold_outcomes_by_risk_year"] = save(
    silver.groupBy("inspection_year", "risk").agg(*outcome_aggs()).orderBy("inspection_year", "risk"),
    "gold_outcomes_by_risk_year")
tables["gold_outcomes_by_facility"] = save(
    silver.groupBy("facility_group").agg(*outcome_aggs(), F.countDistinct("license_no").alias("establishments"))
    .orderBy(F.desc("inspections")), "gold_outcomes_by_facility")
tables["gold_outcomes_by_inspection_type"] = save(
    silver.groupBy("inspection_category", "is_reinspection").agg(*outcome_aggs())
    .orderBy(F.desc("inspections")), "gold_outcomes_by_inspection_type")
tables["gold_outcomes_by_zip"] = save(
    silver.filter("city = 'CHICAGO' AND zip IS NOT NULL").groupBy("zip")
    .agg(*outcome_aggs(), F.countDistinct("license_no").alias("establishments"),
         F.round(F.avg("latitude"), 5).alias("lat"), F.round(F.avg("longitude"), 5).alias("lon"))
    .orderBy("zip"), "gold_outcomes_by_zip")

# violation statistics: frequency and how often an inspection that has the code fails
v_insp = viol.select("inspection_id", "food_code_era", "violation_code", "violation_desc", "severity") \
    .join(silver.select("inspection_id", "outcome"), "inspection_id")
desc_w = Window.partitionBy("food_code_era", "violation_code").orderBy(F.desc("n"))
names = (viol.groupBy("food_code_era", "violation_code", "violation_desc").agg(F.count("*").alias("n"))
         .withColumn("r", F.row_number().over(desc_w)).filter("r = 1")
         .select("food_code_era", "violation_code", F.col("violation_desc").alias("description")))
era_totals = silver.filter(CONCL).groupBy("food_code_era").agg(F.count("*").alias("era_inspections"))
vstats = (v_insp.filter(F.col("outcome").isin("Pass", "Pass w/ Conditions", "Fail"))
          .groupBy("food_code_era", "violation_code")
          .agg(F.count("*").alias("citations"),
               F.countDistinct("inspection_id").alias("inspections_cited"),
               F.round(100 * F.avg((F.col("outcome") == "Fail").cast("int")), 2).alias("fail_rate_when_cited_pct"),
               F.first("severity").alias("severity_example"))
          .join(names, ["food_code_era", "violation_code"], "left")
          .join(era_totals, "food_code_era")
          .withColumn("share_of_inspections_pct",
                      F.round(100 * F.col("inspections_cited") / F.col("era_inspections"), 2))
          .orderBy("food_code_era", F.desc("citations")))
tables["gold_violation_stats"] = save(vstats, "gold_violation_stats")

sev = (v_insp.filter(F.col("outcome").isin("Pass", "Pass w/ Conditions", "Fail"))
       .groupBy("food_code_era", "severity", "outcome").agg(F.count("*").alias("citations"))
       .orderBy("food_code_era", "severity", "outcome"))
tables["gold_violation_severity"] = save(sev, "gold_violation_severity")

show(spark.read.format("delta").load(f"{G}/gold_kpi_overall"), 5, False)
show(spark.read.format("delta").load(f"{G}/gold_kpi_yearly"), 20, False)
save_json("05_gold", {"tables": tables})
spark.stop()
