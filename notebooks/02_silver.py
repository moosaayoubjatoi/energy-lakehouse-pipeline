# Databricks notebook source
# MAGIC %md
# MAGIC # 02 Clean (silver)
# MAGIC Reads every raw JSON file from the bronze volume, turns it into one row per
# MAGIC series and hour, keeps only the newest value per hour (SMARD files are
# MAGIC downloaded again every day), and merges the result into the Delta table
# MAGIC `workspace.energy.silver_readings`. Simple data-quality checks stop the job
# MAGIC if something looks wrong.

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql import functions as F

spark.conf.set("spark.sql.session.timeZone", "UTC")

VOLUME = "/Volumes/workspace/energy/raw"
TABLE = "workspace.energy.silver_readings"

# Only the fields we need; everything else in the JSON is ignored.
RAW_SCHEMA = "source_url STRING, fetched_utc STRING, payload STRUCT<series: ARRAY<ARRAY<DOUBLE>>>"

# COMMAND ----------

raw = (
    spark.read.option("multiLine", True)
    .schema(RAW_SCHEMA)
    .json(f"{VOLUME}/*/*.json")
    .select("*", F.col("_metadata.file_path").alias("file_path"))
)

readings = (
    raw.select(
        # folder name = series name, e.g. /Volumes/.../raw/solar/solar_....json
        F.regexp_extract("file_path", r"/raw/([^/]+)/", 1).alias("series"),
        F.to_timestamp("fetched_utc", "yyyyMMdd'T'HHmmss'Z'").alias("fetched_utc"),
        "source_url",
        F.explode("payload.series").alias("point"),
    )
    .select(
        "series",
        F.timestamp_millis(F.col("point")[0].cast("long")).alias("ts_utc"),
        F.col("point")[1].alias("value"),
        "fetched_utc",
        "source_url",
    )
    .where(F.col("value").isNotNull())  # future hours are null in SMARD files
)

# Keep the newest download for each series + hour
newest = Window.partitionBy("series", "ts_utc").orderBy(F.col("fetched_utc").desc())
latest = (
    readings.withColumn("rn", F.row_number().over(newest))
    .where("rn = 1")
    .drop("rn")
)

# COMMAND ----------

# Data-quality checks (fail the run instead of writing bad data)
n_rows = latest.count()
assert n_rows > 0, "No readings found in the bronze volume"

price_out_of_range = latest.where(
    (F.col("series") == "price_day_ahead") & ~F.col("value").between(-500, 4000)
).count()  # EUR/MWh limits of the day-ahead auction
assert price_out_of_range == 0, f"{price_out_of_range} prices outside -500..4000 EUR/MWh"

negative_mwh = latest.where(
    (F.col("series") != "price_day_ahead") & (F.col("value") < 0)
).count()
assert negative_mwh == 0, f"{negative_mwh} negative MWh values"

print(f"Checks passed: {n_rows} rows")
display(latest.groupBy("series").agg(F.count("*").alias("hours"), F.min("ts_utc"), F.max("ts_utc")))

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TABLE} (
  series STRING, ts_utc TIMESTAMP, value DOUBLE,
  fetched_utc TIMESTAMP, source_url STRING
) USING DELTA
""")

latest.createOrReplaceTempView("latest_readings")

# Insert new hours; update an hour only if a newer download changed it
spark.sql(f"""
MERGE INTO {TABLE} t
USING latest_readings s
ON t.series = s.series AND t.ts_utc = s.ts_utc
WHEN MATCHED AND s.fetched_utc > t.fetched_utc AND s.value <> t.value THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""").show()
