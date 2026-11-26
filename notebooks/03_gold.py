# Databricks notebook source
# MAGIC %md
# MAGIC # 03 Business tables (gold)
# MAGIC Builds two tables from silver:
# MAGIC - `gold_hourly`: one row per hour (Berlin time) with price, forecast
# MAGIC   renewable share and actual generation.
# MAGIC - `gold_daily`: one row per day with the cheapest, greenest and best hour.
# MAGIC
# MAGIC Renewable share = forecast (solar + wind onshore + wind offshore) / forecast
# MAGIC total generation. Forecasts are used so that tomorrow and the past are
# MAGIC computed the same way.

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql import functions as F

spark.conf.set("spark.sql.session.timeZone", "UTC")

SILVER = "workspace.energy.silver_readings"
SERIES = [
    "price_day_ahead", "solar", "wind_onshore", "wind_offshore", "consumption",
    "fc_solar", "fc_wind_onshore", "fc_wind_offshore", "fc_total",
]

# COMMAND ----------

wide = (
    spark.table(SILVER)
    .groupBy("ts_utc")
    .pivot("series", SERIES)  # fixed list: same columns even if a series is missing
    .agg(F.first("value"))
)

ts_berlin = F.from_utc_timestamp("ts_utc", "Europe/Berlin")
fc_renewable = F.col("fc_solar") + F.col("fc_wind_onshore") + F.col("fc_wind_offshore")

hourly = (
    wide.where(F.col("price_day_ahead").isNotNull())
    .select(
        "ts_utc",
        ts_berlin.alias("ts_berlin"),
        F.to_date(ts_berlin).alias("date_berlin"),
        F.hour(ts_berlin).alias("hour_berlin"),
        F.col("price_day_ahead").alias("price_eur_mwh"),
        F.round(fc_renewable / F.col("fc_total"), 4).alias("renewable_share_fc"),
        F.round(fc_renewable, 1).alias("fc_renewable_mwh"),
        F.col("fc_total").alias("fc_total_mwh"),
        F.round(F.col("solar") + F.col("wind_onshore") + F.col("wind_offshore"), 1)
        .alias("actual_renewable_mwh"),
        F.col("consumption").alias("actual_consumption_mwh"),
    )
)

# Rank hours within each day: 1 = cheapest / greenest. Best = lowest sum of both ranks.
day = Window.partitionBy("date_berlin")
hourly = (
    hourly.withColumn("price_rank", F.rank().over(day.orderBy("price_eur_mwh")))
    .withColumn(
        "green_rank",
        F.when(
            F.col("renewable_share_fc").isNotNull(),
            F.rank().over(day.orderBy(F.col("renewable_share_fc").desc_nulls_last())),
        ),
    )
    .withColumn("best_score", F.col("price_rank") + F.col("green_rank"))
)

(hourly.write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable("workspace.energy.gold_hourly"))

# COMMAND ----------

daily = hourly.groupBy("date_berlin").agg(
    F.count("*").alias("hours"),
    F.round(F.avg("price_eur_mwh"), 2).alias("avg_price_eur_mwh"),
    F.min("price_eur_mwh").alias("min_price_eur_mwh"),
    F.min_by("hour_berlin", "price_eur_mwh").alias("cheapest_hour"),
    F.round(F.avg("renewable_share_fc"), 4).alias("avg_renewable_share_fc"),
    F.max_by("hour_berlin", "renewable_share_fc").alias("greenest_hour"),
    # ties on best_score: the cheaper hour wins
    # (null until the forecast for that day is published)
    F.min_by(
        "hour_berlin",
        F.when(F.col("best_score").isNotNull(), F.struct("best_score", "price_eur_mwh")),
    ).alias("best_hour"),
)

(daily.write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable("workspace.energy.gold_daily"))

display(daily.orderBy(F.col("date_berlin").desc()).limit(10))
