"""Pure DataFrame transformations used by the jobs (no I/O here, so they can be unit-tested).

Only built-in Spark SQL functions are used (no Python UDFs), so executors need no Python code.
"""
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

# ------------------------------------------------------------------ raw layer
# Explicit schema for the CSV export (17 columns, in file order) plus a column
# that receives malformed lines in PERMISSIVE mode.
RAW_SCHEMA = T.StructType([
    T.StructField("inspection_id", T.IntegerType()),
    T.StructField("dba_name", T.StringType()),
    T.StructField("aka_name", T.StringType()),
    T.StructField("license_no", T.IntegerType()),
    T.StructField("facility_type", T.StringType()),
    T.StructField("risk", T.StringType()),
    T.StructField("address", T.StringType()),
    T.StructField("city", T.StringType()),
    T.StructField("state", T.StringType()),
    T.StructField("zip", T.StringType()),
    T.StructField("inspection_date", T.DateType()),
    T.StructField("inspection_type", T.StringType()),
    T.StructField("results", T.StringType()),
    T.StructField("violations", T.StringType()),
    T.StructField("latitude", T.DoubleType()),
    T.StructField("longitude", T.DoubleType()),
    T.StructField("location", T.StringType()),
    T.StructField("_corrupt_record", T.StringType()),
])

BUSINESS_COLS = [f.name for f in RAW_SCHEMA.fields if f.name != "_corrupt_record"]

VALID_RESULTS = ["Pass", "Pass w/ Conditions", "Fail", "Out of Business",
                 "No Entry", "Not Ready", "Business Not Located"]
CONCLUSIVE = ["Pass", "Pass w/ Conditions", "Fail"]

# Chicago bounding box (generous) used to sanity-check coordinates.
LAT_MIN, LAT_MAX, LON_MIN, LON_MAX = 41.60, 42.05, -87.95, -87.50
FOOD_CODE_CHANGE = "2018-07-01"   # new violation list (1-64) from this date


def read_raw_csv(spark, path):
    """CSV -> DataFrame with the explicit schema (no inferSchema pass over the data)."""
    return (spark.read.format("csv")
            .schema(RAW_SCHEMA)
            .option("header", True)
            .option("dateFormat", "MM/dd/yyyy")
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_corrupt_record")
            .option("multiLine", False)          # no field contains a line break -> file is splittable
            .option("escape", '"')
            .load(path))


def with_year(df):
    return df.withColumn("inspection_year", F.year("inspection_date"))


# ------------------------------------------------------------------ helpers
def _clean_text(c):
    """Trim, upper-case and collapse repeated spaces; empty string -> NULL."""
    s = F.upper(F.regexp_replace(F.trim(c), r"\s+", " "))
    return F.when(s == "", None).otherwise(s)


def facility_group(col):
    c = F.coalesce(col, F.lit(""))
    return (F.when(c == "", "UNKNOWN")
            .when(c.rlike("RESTAURANT|RESTUARANT"), "RESTAURANT")
            .when(c.rlike("GROCERY|CONVENIENCE|MARKET|DELI"), "GROCERY / MARKET")
            .when(c.rlike("DAY ?CARE|CHILDREN|CHILDERN|1586|1023"), "DAYCARE / CHILDREN")
            .when(c.rlike("SCHOOL|COLLEGE|UNIVERSITY|ACADEMY"), "SCHOOL")
            .when(c.rlike("LONG TERM|HOSPITAL|NURSING|ASSISTED|SENIOR|REHAB|GOLDEN DINER"), "HEALTH CARE / SENIOR")
            .when(c.rlike("BAKERY|PASTRY|DONUT"), "BAKERY")
            .when(c.rlike("MOBILE|FOOD TRUCK|CART|PUSH"), "MOBILE FOOD")
            .when(c.rlike("CATER|SHARED KITCHEN|COMMISSARY|BANQUET|KITCHEN"), "CATERING / SHARED KITCHEN")
            .when(c.rlike("TAVERN|BAR|LIQUOR|WINE|BREW|LOUNGE|NIGHT"), "BAR / LIQUOR")
            .otherwise("OTHER"))


def inspection_category(col):
    c = F.coalesce(col, F.lit(""))
    return (F.when(c.rlike("POISON"), "SUSPECTED FOOD POISONING")
            .when(c.rlike("COMPLAIN"), "COMPLAINT")
            .when(c.rlike("CANVAS"), "CANVASS")
            .when(c.rlike("LICEN"), "LICENSE")
            .when(c.rlike("TASK ?FORCE"), "TASK FORCE")
            .when(c.rlike("CONSULT"), "CONSULTATION")
            .otherwise("OTHER"))


# ------------------------------------------------------------------ silver: clean + validate
def clean_inspections(df):
    """Bronze rows -> typed, standardised Silver columns plus dq_errors / dq_warnings arrays.

    dq_errors   : hard rule failures -> the row goes to quarantine, not to Silver.
    dq_warnings : soft issues that were fixed or flagged; the row stays in Silver.
    """
    city_raw = _clean_text(F.col("city"))
    city_alpha = F.regexp_replace(F.coalesce(city_raw, F.lit("")), "[^A-Z ]", "")
    zip_raw = F.trim(F.col("zip"))
    zip_ok = zip_raw.rlike(r"^\d{5}$")
    city_fixed = (F.when(city_raw.isNull() & zip_raw.startswith("606"), F.lit("CHICAGO"))
                  .when(city_alpha.rlike("^(CHICAGO)+$"), "CHICAGO")
                  .when(F.levenshtein(city_alpha, F.lit("CHICAGO")) <= 2, "CHICAGO")
                  .otherwise(city_raw))
    risk_raw = F.trim(F.col("risk"))
    risk_level = F.regexp_extract(risk_raw, r"^Risk (\d)", 1)
    results_raw = F.trim(F.col("results"))
    lat_ok = F.col("latitude").between(LAT_MIN, LAT_MAX) & F.col("longitude").between(LON_MIN, LON_MAX)
    ftype = _clean_text(F.col("facility_type"))
    itype = _clean_text(F.col("inspection_type"))

    parts = F.split(F.col("violations"), r" \| ")
    codes = F.transform(parts, lambda x: F.regexp_extract(x, r"^\s*(\d+)\.", 1).cast("int"))
    has_viol = F.col("violations").isNotNull() & (F.trim(F.col("violations")) != "")
    era_old = F.col("inspection_date") < F.lit(FOOD_CODE_CHANGE).cast("date")

    out = (df
           .withColumn("dba_name", _clean_text(F.col("dba_name")))
           .withColumn("aka_name", F.coalesce(_clean_text(F.col("aka_name")), _clean_text(F.col("dba_name"))))
           .withColumn("facility_type_clean", F.coalesce(ftype, F.lit("UNKNOWN")))
           .withColumn("facility_group", facility_group(ftype))
           .withColumn("risk_clean", F.when(risk_level != "", risk_raw).otherwise("Unknown"))
           .withColumn("risk_level", F.when(risk_level != "", risk_level.cast("int")))
           .withColumn("address", _clean_text(F.col("address")))
           .withColumn("city_clean", city_fixed)
           .withColumn("state_clean", F.coalesce(_clean_text(F.col("state")),
                                                 F.when(city_fixed == "CHICAGO", F.lit("IL"))))
           .withColumn("zip_clean", F.when(zip_ok, zip_raw))
           .withColumn("inspection_type_clean", F.coalesce(itype, F.lit("UNKNOWN")))
           .withColumn("inspection_category", inspection_category(itype))
           .withColumn("is_reinspection", F.coalesce(itype.rlike("RE-? ?INSP"), F.lit(False)))
           .withColumn("results_clean", results_raw)
           .withColumn("outcome", F.when(results_raw.isin(CONCLUSIVE), results_raw).otherwise("Not inspected"))
           .withColumn("violation_count", F.when(has_viol, F.size(parts)).otherwise(F.lit(0)))
           .withColumn("violation_codes", F.when(has_viol, codes).otherwise(F.array().cast("array<int>")))
           .withColumn("food_code_era", F.when(era_old, "2010-2018 code").otherwise("2018+ code"))
           .withColumn("critical_serious_count",
                       F.when(era_old, F.size(F.filter("violation_codes", lambda c: c.between(1, 29)))))
           .withColumn("lat_clean", F.when(lat_ok, F.col("latitude")))
           .withColumn("lon_clean", F.when(lat_ok, F.col("longitude")))
           )

    errors = F.array_compact(F.array(
        F.when(F.col("inspection_id").isNull(), F.lit("E1_missing_inspection_id")),
        F.when(F.col("inspection_date").isNull(), F.lit("E2_missing_or_bad_date")),
        F.when(F.col("inspection_date") > F.current_date(), F.lit("E3_future_date")),
        F.when(~F.col("results_clean").isin(VALID_RESULTS) | F.col("results_clean").isNull(),
               F.lit("E4_unknown_result")),
        F.when(F.col("dba_name").isNull() & F.col("license_no").isNull(), F.lit("E5_no_establishment_id")),
        F.when(F.col("_corrupt_record").isNotNull(), F.lit("E6_malformed_csv_row")),
        # inconsistent record: under the pre-2018 rules a Pass means no critical (1-14) or
        # serious (15-29) violation, so a Pass that lists one contradicts itself
        F.when((F.col("results_clean") == "Pass") & (F.col("critical_serious_count") > 0),
               F.lit("E7_pass_contradicts_violations")),
    ))
    warnings = F.array_compact(F.array(
        F.when(F.col("risk_level").isNull(), F.lit("W1_risk_missing_or_All")),
        F.when(ftype.isNull(), F.lit("W2_facility_type_missing")),
        F.when(city_raw.isNull() & (F.col("city_clean") == "CHICAGO"), F.lit("W3_city_imputed_from_zip")),
        F.when(city_raw.isNotNull() & (city_raw != F.col("city_clean")), F.lit("W4_city_misspelling_fixed")),
        F.when(F.col("city_clean").isNull() | (F.col("city_clean") != "CHICAGO"), F.lit("W5_outside_chicago_or_no_city")),
        F.when(F.col("zip_clean").isNull(), F.lit("W6_zip_missing_or_invalid")),
        F.when(F.col("latitude").isNull() | F.col("longitude").isNull(), F.lit("W7_no_coordinates")),
        F.when(F.col("latitude").isNotNull() & ~lat_ok, F.lit("W8_coordinates_out_of_bounds")),
        F.when(~F.col("results_clean").isin(CONCLUSIVE) & (F.col("violation_count") > 0),
               F.lit("W9_violations_on_non_inspection_result")),
    ))
    return out.withColumn("dq_errors", errors).withColumn("dq_warnings", warnings)


SILVER_COLUMNS = [
    ("inspection_id", "inspection_id"), ("license_no", "license_no"), ("dba_name", "dba_name"),
    ("aka_name", "aka_name"), ("facility_type_clean", "facility_type"), ("facility_group", "facility_group"),
    ("risk_clean", "risk"), ("risk_level", "risk_level"), ("address", "address"), ("city_clean", "city"),
    ("state_clean", "state"), ("zip_clean", "zip"), ("inspection_date", "inspection_date"),
    ("inspection_year", "inspection_year"), ("inspection_type_clean", "inspection_type"),
    ("inspection_category", "inspection_category"), ("is_reinspection", "is_reinspection"),
    ("results_clean", "results"), ("outcome", "outcome"), ("violation_count", "violation_count"),
    ("violation_codes", "violation_codes"), ("critical_serious_count", "critical_serious_count"),
    ("food_code_era", "food_code_era"), ("lat_clean", "latitude"), ("lon_clean", "longitude"),
    ("dq_warnings", "dq_warnings"),
]


def to_silver(cleaned):
    """Select/rename the Silver columns and add a hash used by MERGE to detect real changes."""
    out = cleaned.select([F.col(a).alias(b) for a, b in SILVER_COLUMNS])
    hash_cols = [c for _, c in SILVER_COLUMNS if c not in ("dq_warnings",)]
    return out.withColumn("_row_hash", F.sha2(F.to_json(F.struct(*hash_cols)), 256))


DUPLICATE_REPORT_KEY = ["license_no", "dba_name", "address", "inspection_date", "inspection_type_clean",
                        "results_clean", "violations", "facility_type_clean", "risk_clean"]


def flag_duplicate_reports(df):
    """Same establishment, date, type, result and violation text under different inspection ids:
    keep the lowest id, mark the other copies with error E8 (they go to quarantine)."""
    w = Window.partitionBy(*DUPLICATE_REPORT_KEY).orderBy(F.col("inspection_id").asc_nulls_last())
    return (df.withColumn("_dup_rank", F.row_number().over(w))
              .withColumn("dq_errors", F.when(F.col("_dup_rank") > 1,
                                              F.concat("dq_errors", F.array(F.lit("E8_duplicate_report"))))
                                        .otherwise(F.col("dq_errors")))
              .drop("_dup_rank"))


def dedupe(df, key="inspection_id"):
    """Drop exact duplicates, then keep one row per key (most violations, then latest ingest)."""
    w = Window.partitionBy(key).orderBy(F.col("violation_count").desc(), F.col("_ingested_at").desc())
    return (df.dropDuplicates()
              .withColumn("_rn", F.row_number().over(w))
              .filter("_rn = 1").drop("_rn"))


# ------------------------------------------------------------------ silver: parsed violations
def parse_violations(df):
    """One row per violation: code, description, inspector comment and severity."""
    v = (df.filter(F.col("violations").isNotNull() & (F.trim("violations") != ""))
         .select("inspection_id", "inspection_date", "inspection_year",
                 F.posexplode(F.split("violations", r" \| ")).alias("pos", "v")))
    code = F.regexp_extract("v", r"^\s*(\d+)\.", 1).cast("int")
    desc = F.trim(F.regexp_extract("v", r"^\s*\d+\.\s*(.*?)(?:\s+-\s+Comments:|$)", 1))
    comment = F.trim(F.regexp_extract("v", r"-\s+Comments:\s*(.*)$", 1))
    up = F.upper(comment)
    era_old = F.col("inspection_date") < F.lit(FOOD_CODE_CHANGE).cast("date")
    severity = (F.when(era_old & code.between(1, 14), "Critical")
                .when(era_old & code.between(15, 29), "Serious")
                .when(era_old, "Minor / other")
                .when(up.contains("PRIORITY FOUNDATION"), "Priority Foundation")
                .when(up.contains("PRIORITY"), "Priority")
                .when(up.contains("CORE"), "Core")
                .otherwise("Not stated"))
    return (v.select(
        "inspection_id", "inspection_date", "inspection_year",
        (F.col("pos") + 1).alias("violation_seq"),
        code.alias("violation_code"),
        F.upper(desc).alias("violation_desc"),
        F.when(comment != "", comment).alias("violation_comment"),
        F.when(era_old, "2010-2018 code").otherwise("2018+ code").alias("food_code_era"),
        severity.alias("severity")))
