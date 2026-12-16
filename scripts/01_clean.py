"""Step 1: load the raw 3.8 GB CSV with PySpark, clean it, and save a small Parquet table.

Run from the repo root:  python scripts/01_clean.py
"""
import json
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StringType, StructField, StructType

RAW = "data/raw/intake_log.csv"
CLEAN = "data/clean/intakes.parquet"
SUMMARY = Path("data/summary")

# Column order exactly as in the file header. Reading everything as text first means a
# failed conversion later shows up as a null we can count, not a silent guess by Spark.
COLUMNS = """intake_id synthetic_data client_display_name age household_type children_count
program_type contact_type intake_date presenting_reason prior_living_situation_reported
reported_housing_instability_days employment_status_reported income_status_reported
primary_barrier immediate_needs potential_referral referral_status client_goal follow_up_days
follow_up_target_date housing_eligibility_verified staff_role note_word_count intake_note
intake_photo_b64""".split()

spark = (
    SparkSession.builder.master("local[4]").appName("nyc-shelters-clean")
    .config("spark.driver.memory", "4g")
    .config("spark.sql.session.timeZone", "America/New_York")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

raw = (
    spark.read
    .option("header", True)
    .option("multiLine", True)        # intake notes contain line breaks inside quotes
    .option("escape", '"')            # quotes inside a field are doubled ("")
    .option("maxCharsPerColumn", -1)  # the embedded photo is one very long field
    .option("enforceSchema", False)   # fail if the header does not match COLUMNS
    .schema(StructType([StructField(c, StringType()) for c in COLUMNS]))
    .csv(RAW)
)

# Drop the photo (about 94% of the bytes), the free-text note, and the client name:
# none is needed for the analysis.
slim = raw.drop("intake_photo_b64", "intake_note", "client_display_name")

typed = (
    slim
    .select([F.trim(F.col(c)).alias(c) for c in slim.columns])
    .withColumn("intake_date", F.to_date("intake_date", "yyyy-MM-dd"))
    .withColumn("follow_up_target_date", F.to_date("follow_up_target_date", "yyyy-MM-dd"))
    .withColumn("synthetic_data", F.col("synthetic_data").cast("boolean"))
    .withColumn("housing_eligibility_verified", F.col("housing_eligibility_verified").cast("boolean"))
)
for c in ["age", "children_count", "reported_housing_instability_days", "follow_up_days", "note_word_count"]:
    typed = typed.withColumn(c, F.col(c).cast("int"))

# "meals; phone access; clothing" -> ["meals", "phone access", "clothing"]
typed = typed.withColumn("needs", F.split("immediate_needs", r"\s*;\s*"))

# Parsing the big file is slow, so write once and run every check on the Parquet copy.
typed.write.mode("overwrite").parquet(CLEAN)
df = spark.read.parquet(CLEAN)

is_family = F.col("household_type") == "Family with children"
n = lambda cond: F.sum(F.when(cond, 1).otherwise(0))
checks = df.agg(
    F.count("*").alias("rows"),
    F.countDistinct("intake_id").alias("distinct_ids"),
    n(F.col("synthetic_data")).alias("synthetic_rows"),
    F.min("intake_date").cast("string").alias("first_date"),
    F.max("intake_date").cast("string").alias("last_date"),
    F.countDistinct("intake_date").alias("distinct_dates"),
    n(is_family & (F.col("children_count") < 1)).alias("families_without_children"),
    n(~is_family & (F.col("children_count") > 0)).alias("nonfamilies_with_children"),
    n(F.date_add("intake_date", F.col("follow_up_days")) != F.col("follow_up_target_date")).alias("followup_mismatch"),
    F.min(F.size("needs")).alias("min_needs"),
    F.max(F.size("needs")).alias("max_needs"),
    n(F.size(F.array_distinct("needs")) != F.size("needs")).alias("repeated_need"),
    *[n(F.col(c).isNull()).alias(f"null_{c}") for c in df.columns],
).first().asDict()
checks["total_nulls"] = sum(checks.pop(f"null_{c}") for c in df.columns)

SUMMARY.mkdir(parents=True, exist_ok=True)
(SUMMARY / "checks.json").write_text(json.dumps(checks, indent=2) + "\n")
print(json.dumps(checks, indent=2))

assert checks["rows"] == checks["distinct_ids"] == 111_000, "row count or ID uniqueness changed"
assert checks["total_nulls"] == 0, "a value is missing or failed type conversion"
spark.stop()
