# GOLD layer: business-ready KPIs and an hourly trend table per city
from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(comment="Weather KPIs per city, last 24 hours")
def gold_city_weather_kpi():
    w = spark.read.table("silver_weather").where(
        "observation_ts BETWEEN current_timestamp() - INTERVAL 24 HOURS AND current_timestamp()")
    kpi = w.groupBy("city_id").agg(
        F.round(F.avg("temperature_c"), 1).alias("avg_temp_c"),
        F.min("temperature_c").alias("min_temp_c"),
        F.max("temperature_c").alias("max_temp_c"),
        F.round(F.avg("pressure_hpa"), 1).alias("avg_pressure_hpa"),
        F.round(F.avg("humidity_pct")).alias("avg_humidity_pct"),
        F.max("wind_speed_kmh").alias("max_wind_kmh"),
        F.max("fetched_at").alias("last_refreshed"))
    return spark.read.table("silver_city").join(kpi, "city_id")


@dp.materialized_view(comment="Hourly weather trend per city (observed hours only), grows with every run")
def gold_city_weather_trend():
    return (spark.read.table("silver_weather").where("NOT is_forecast")
            .join(spark.read.table("silver_city").select("city_id", "city_name"), "city_id")
            .select("city_name", "latitude", "longitude", "observation_ts", "temperature_c",
                    "humidity_pct", "pressure_hpa", "wind_speed_kmh", "fetched_at"))
