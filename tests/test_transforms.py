"""Known-answer tests for the Silver transformations (runs in Spark local mode, no HDFS needed).

    spark-submit --master local[1] tests/test_transforms.py
"""
import datetime as dt
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lakehouse.transforms import (RAW_SCHEMA, clean_inspections, dedupe, flag_duplicate_reports,
                                  parse_violations, with_year)

spark = SparkSession.builder.master("local[1]").appName("tests").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

V = ("3. MANAGEMENT, FOOD EMPLOYEE AND CONDITIONAL EMPLOYEE; KNOWLEDGE, RESPONSIBILITIES AND REPORTING - "
     "Comments: OBSERVED NO SIGNED EMPLOYEES HEALTH POLICIES (PRIORITY FOUNDATION 7-38-010) | "
     "38. INSECTS, RODENTS, & ANIMALS NOT PRESENT - Comments: OBSERVED A GAP ALONG BOTTOM OF REAR DOOR")
OLD = "18. NO EVIDENCE OF RODENT OR INSECT OUTER OPENINGS PROTECTED/RODENT PROOFED - Comments: MICE DROPPINGS"


def row(iid, city="CHICAGO", zip_="60601", risk="Risk 1 (High)", res="Pass", viol=None,
        date=dt.date(2025, 5, 1), lat=41.88, lon=-87.63, ftype="Restaurant", dba="SOME PLACE"):
    return (iid, dba, None, 123, ftype, risk, "1 MAIN ST", city, "IL", zip_, date, "Canvass Re-Inspection",
            res, viol, lat, lon, None, None)


rows = [
    row(1, viol=V, res="Pass w/ Conditions"),
    row(2, city="CCHICAGO"),
    row(3, city="312CHICAGO", risk="All"),
    row(4, city=None, zip_="60614", ftype=None),
    row(5, city="EVANSTON", zip_="60201", lat=42.04, lon=-87.69),
    row(6, res="Passed?"),
    row(7, date=dt.date(2015, 3, 2), viol=OLD, res="Pass"),
    row(8, lat=40.0, lon=-80.0),
    row(None),
]
df = with_year(spark.createDataFrame(rows, RAW_SCHEMA)).withColumn("_ingested_at", F.current_timestamp())
c = {r["inspection_id"]: r for r in clean_inspections(df).collect()}

assert c[1]["violation_count"] == 2 and c[1]["violation_codes"] == [3, 38]
assert c[2]["city_clean"] == "CHICAGO" and "W4_city_misspelling_fixed" in c[2]["dq_warnings"]
assert c[3]["city_clean"] == "CHICAGO" and c[3]["risk_clean"] == "Unknown" and c[3]["risk_level"] is None
assert c[4]["city_clean"] == "CHICAGO" and "W3_city_imputed_from_zip" in c[4]["dq_warnings"]
assert c[4]["facility_type_clean"] == "UNKNOWN" and c[4]["facility_group"] == "UNKNOWN"
assert c[5]["city_clean"] == "EVANSTON" and "W5_outside_chicago_or_no_city" in c[5]["dq_warnings"]
assert "E4_unknown_result" in c[6]["dq_errors"]
assert c[7]["critical_serious_count"] == 1 and c[7]["dq_errors"] == ["E7_pass_contradicts_violations"]
assert c[8]["lat_clean"] is None and "W8_coordinates_out_of_bounds" in c[8]["dq_warnings"]
assert c[None]["dq_errors"] == ["E1_missing_inspection_id"]
assert c[1]["is_reinspection"] and c[1]["inspection_category"] == "CANVASS"
assert c[1]["dq_errors"] == [] and c[1]["facility_group"] == "RESTAURANT"

p = {(r["inspection_id"], r["violation_seq"]): r for r in parse_violations(df).collect()}
assert p[(1, 1)]["violation_code"] == 3 and p[(1, 1)]["severity"] == "Priority Foundation"
assert p[(1, 2)]["violation_desc"] == "INSECTS, RODENTS, & ANIMALS NOT PRESENT"
assert p[(1, 2)]["violation_comment"] == "OBSERVED A GAP ALONG BOTTOM OF REAR DOOR"
assert p[(7, 1)]["violation_code"] == 18 and p[(7, 1)]["severity"] == "Serious"
assert len(p) == 3

dup = df.filter("inspection_id = 2").unionByName(df.filter("inspection_id = 2"))
assert dedupe(clean_inspections(dup)).count() == 1

# duplicate report: same fields, different id -> only the copy with the higher id is flagged
twin = df.filter("inspection_id = 1").withColumn("inspection_id", F.lit(11))
fl = {r["inspection_id"]: r["dq_errors"] for r in
      flag_duplicate_reports(clean_inspections(df.unionByName(twin))).collect()}
assert fl[1] == [] and fl[11] == ["E8_duplicate_report"] and fl[2] == []

print("ALL TESTS PASSED (%d inspections, %d violations)" % (len(c), len(p)))
spark.stop()
