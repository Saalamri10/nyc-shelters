"""Step 2: aggregate the cleaned table with PySpark into the small CSVs the manuscript reads.

Run from the repo root, after 01_clean.py:  python scripts/02_summarize.py
"""
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

OUT = Path("data/summary")
spark = (
    SparkSession.builder.master("local[4]").appName("nyc-shelters-summarize")
    .config("spark.sql.session.timeZone", "America/New_York")
    .config("spark.sql.shuffle.partitions", 8)
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
df = spark.read.parquet("data/clean/intakes.parquet").cache()


def save(sdf, name):
    """Aggregates are tiny, so collecting them to one CSV is safe."""
    pdf = sdf.toPandas()
    pdf.to_csv(OUT / f"{name}.csv", index=False)
    print(f"\n{name}: {len(pdf)} rows\n{pdf.head(12).to_string(index=False)}")


# Intakes per day, one column per household type
save(
    df.groupBy("intake_date")
    .pivot("household_type", ["Single adult", "Family with children", "Young adult"])
    .count().na.fill(0).orderBy("intake_date"),
    "daily_intakes",
)

# Household profile: intakes, people, age, time without stable housing
save(
    df.groupBy("household_type").agg(
        F.count("*").alias("intakes"),
        F.sum("children_count").alias("children"),
        F.min("age").alias("min_age"),
        F.expr("percentile(age, 0.5)").alias("median_age"),
        F.max("age").alias("max_age"),
        F.expr("percentile(reported_housing_instability_days, 0.25)").alias("p25_unstable_days"),
        F.expr("percentile(reported_housing_instability_days, 0.5)").alias("median_unstable_days"),
        F.expr("percentile(reported_housing_instability_days, 0.75)").alias("p75_unstable_days"),
    ).orderBy(F.desc("intakes")),
    "household_profile",
)

# One row per need: explode turns a 4-item list into 4 rows
save(
    df.select("household_type", F.explode("needs").alias("need"))
    .groupBy("need", "household_type").count().orderBy("need", "household_type"),
    "needs_by_household",
)

# How reason, barrier and referral line up with household type
save(
    df.groupBy("presenting_reason", "primary_barrier", "potential_referral",
               "prior_living_situation_reported", "household_type")
    .count().orderBy("household_type", "presenting_reason"),
    "reason_profile",
)
spark.stop()
