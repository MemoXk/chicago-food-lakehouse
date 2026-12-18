"""Task 4 - KPIs, outcome analysis (time, risk, facility type, location), violation patterns.
Mostly Spark SQL over the Gold and Silver Delta tables. Every result is printed and saved to
results/06_analysis.json (the charts in the report are drawn from that file by tools/make_charts.py)."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from lakehouse.common import banner, get_spark, load_config, rows_to_dicts, save_json, show

cfg = load_config()
P = cfg["paths"]
spark = get_spark("06_analysis")
G = P["gold"]
for t in ("gold_kpi_overall", "gold_kpi_yearly", "gold_outcomes_by_risk_year", "gold_outcomes_by_facility",
          "gold_outcomes_by_inspection_type", "gold_outcomes_by_zip", "gold_violation_stats",
          "gold_violation_severity", "gold_followup_after_fail"):
    spark.read.format("delta").load(f"{G}/{t}").createOrReplaceTempView(t)
spark.read.format("delta").load(P["silver"]).createOrReplaceTempView("silver")
spark.read.format("delta").load(P["silver_violations"]).createOrReplaceTempView("violations")

QUERIES = {
    # ---------------- KPIs
    "kpi_overall": "SELECT * FROM gold_kpi_overall",
    "kpi_yearly": """SELECT inspection_year AS year, visits, inspections, pass_rate_pct, fail_rate_pct,
                            pwc_rate_pct, avg_violations, reinspection_pass_rate_pct, median_days_to_next,
                            wasted_visit_pct
                     FROM gold_kpi_yearly ORDER BY year""",
    "followup_after_fail": "SELECT * FROM gold_followup_after_fail ORDER BY inspection_year",
    # ---------------- outcomes by risk
    "outcomes_by_risk": """
        SELECT risk, SUM(inspections) AS inspections,
               ROUND(100 * SUM(pass) / SUM(inspections), 2) AS pass_pct,
               ROUND(100 * SUM(pass_w_conditions) / SUM(inspections), 2) AS pwc_pct,
               ROUND(100 * SUM(fail) / SUM(inspections), 2) AS fail_pct
        FROM gold_outcomes_by_risk_year GROUP BY risk ORDER BY risk""",
    "fail_rate_by_risk_and_era": """
        SELECT CASE WHEN inspection_year <= 2017 THEN '2010-2017' ELSE '2019-2026' END AS period, risk,
               SUM(inspections) AS inspections, ROUND(100 * SUM(fail) / SUM(inspections), 2) AS fail_pct,
               ROUND(100 * SUM(pass_w_conditions) / SUM(inspections), 2) AS pwc_pct
        FROM gold_outcomes_by_risk_year
        WHERE inspection_year <> 2018 AND risk <> 'Unknown'
        GROUP BY 1, 2 ORDER BY 1, 2""",
    # ---------------- outcomes by facility group / inspection type
    "outcomes_by_facility": """
        SELECT facility_group, inspections, establishments, pass_rate_pct, pwc_rate_pct, fail_rate_pct,
               avg_violations
        FROM gold_outcomes_by_facility WHERE inspections >= 1000 ORDER BY fail_rate_pct DESC""",
    "outcomes_by_inspection_type": """
        SELECT inspection_category, is_reinspection, inspections, pass_rate_pct, pwc_rate_pct,
               fail_rate_pct, avg_violations
        FROM gold_outcomes_by_inspection_type WHERE inspections >= 500 ORDER BY fail_rate_pct DESC""",
    # ---------------- location
    "zip_highest_fail_rate": """
        SELECT zip, inspections, establishments, fail_rate_pct, pwc_rate_pct, lat, lon
        FROM gold_outcomes_by_zip WHERE inspections >= 1000 ORDER BY fail_rate_pct DESC LIMIT 10""",
    "zip_lowest_fail_rate": """
        SELECT zip, inspections, establishments, fail_rate_pct, pwc_rate_pct, lat, lon
        FROM gold_outcomes_by_zip WHERE inspections >= 1000 ORDER BY fail_rate_pct ASC LIMIT 5""",
    "zip_spread": """
        SELECT COUNT(*) AS zips, MIN(fail_rate_pct) AS min_fail_pct,
               percentile_approx(fail_rate_pct, 0.5) AS median_fail_pct, MAX(fail_rate_pct) AS max_fail_pct
        FROM gold_outcomes_by_zip WHERE inspections >= 1000""",
    "zip_all": """SELECT zip, inspections, fail_rate_pct, lat, lon FROM gold_outcomes_by_zip
                  WHERE inspections >= 300 AND lat IS NOT NULL""",
    # ---------------- seasonality (time)
    "fail_rate_by_month": """
        SELECT month(inspection_date) AS month, COUNT(*) AS inspections,
               ROUND(100 * AVG(CASE WHEN outcome = 'Fail' THEN 1 ELSE 0 END), 2) AS fail_pct
        FROM silver WHERE outcome <> 'Not inspected' GROUP BY 1 ORDER BY 1""",
    # ---------------- violations
    "top_violations_old_code": """
        SELECT violation_code AS code, substr(description, 1, 70) AS description, citations,
               share_of_inspections_pct, fail_rate_when_cited_pct
        FROM gold_violation_stats WHERE food_code_era = '2010-2018 code'
        ORDER BY citations DESC LIMIT 10""",
    "top_violations_new_code": """
        SELECT violation_code AS code, substr(description, 1, 70) AS description, citations,
               share_of_inspections_pct, fail_rate_when_cited_pct
        FROM gold_violation_stats WHERE food_code_era = '2018+ code'
        ORDER BY citations DESC LIMIT 10""",
    "fail_drivers_new_code": """
        SELECT violation_code AS code, substr(description, 1, 70) AS description, citations,
               fail_rate_when_cited_pct
        FROM gold_violation_stats WHERE food_code_era = '2018+ code' AND citations >= 2000
        ORDER BY fail_rate_when_cited_pct DESC LIMIT 8""",
    "fail_drivers_old_code": """
        SELECT violation_code AS code, substr(description, 1, 70) AS description, citations,
               fail_rate_when_cited_pct
        FROM gold_violation_stats WHERE food_code_era = '2010-2018 code' AND citations >= 2000
        ORDER BY fail_rate_when_cited_pct DESC LIMIT 8""",
    "violations_per_outcome": """
        SELECT food_code_era, outcome, COUNT(*) AS inspections, ROUND(AVG(violation_count), 2) AS avg_violations,
               ROUND(100 * AVG(CASE WHEN violation_count = 0 THEN 1 ELSE 0 END), 2) AS zero_violation_pct
        FROM silver WHERE outcome <> 'Not inspected' GROUP BY 1, 2 ORDER BY 1, 2""",
    "severity_by_outcome_old_code": """
        SELECT severity, outcome, citations FROM gold_violation_severity
        WHERE food_code_era = '2010-2018 code' ORDER BY severity, outcome""",
    "pest_violations_and_failure": """
        SELECT food_code_era,
               ROUND(100 * AVG(CASE WHEN has_pest THEN 1 ELSE 0 END), 2) AS pct_inspections_with_pest_finding,
               ROUND(100 * AVG(CASE WHEN has_pest AND outcome = 'Fail' THEN 1
                                    WHEN has_pest THEN 0 END), 2) AS fail_pct_with_pest,
               ROUND(100 * AVG(CASE WHEN NOT has_pest AND outcome = 'Fail' THEN 1
                                    WHEN NOT has_pest THEN 0 END), 2) AS fail_pct_without_pest
        FROM (SELECT s.inspection_id, s.food_code_era, s.outcome,
                     COALESCE(p.has_pest, false) AS has_pest
              FROM silver s
              LEFT JOIN (SELECT DISTINCT inspection_id, true AS has_pest FROM violations
                         WHERE upper(violation_comment) RLIKE 'RODENT|MICE|MOUSE|RAT DROPPINGS|ROACH|INSECT')
                     p ON s.inspection_id = p.inspection_id
              WHERE s.outcome <> 'Not inspected')
        GROUP BY food_code_era ORDER BY food_code_era""",
}

res = {}
for name, sql in QUERIES.items():
    banner(name)
    df = spark.sql(sql)
    if name != "zip_all":
        show(df, 25, truncate=False)
    res[name] = rows_to_dicts(df)

save_json("06_analysis", res)
spark.stop()
