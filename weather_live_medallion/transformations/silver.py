# SILVER layer: clean, rename and type the raw data + data quality expectations
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

@dp.materialized_view(comment="City table: renamed, clean columns")
@dp.expect_or_drop("valid_latitude", "latitude BETWEEN -90 AND 90")
@dp.expect_or_drop("valid_longitude", "longitude BETWEEN -180 AND 180")
@dp.expect("has_city_name", "city_name IS NOT NULL")
def silver_city():
    return spark.read.table("bronze_city").select(
        F.col("id").alias("city_id"),
        F.col("nm").alias("city_name"),
        F.col("cntry").alias("country_code"),
        F.col("lat").alias("latitude"),
        F.col("lon").alias("longitude"))

SCHEMA = """latitude DOUBLE, longitude DOUBLE, hourly STRUCT<time ARRAY<STRING>,
  temperature_2m ARRAY<DOUBLE>, relative_humidity_2m ARRAY<DOUBLE>,
  surface_pressure ARRAY<DOUBLE>, wind_speed_10m ARRAY<DOUBLE>>"""

@dp.materialized_view(comment="Hourly weather per city: parsed, renamed, typed, one row per city and hour")
@dp.expect_or_drop("has_timestamp", "observation_ts IS NOT NULL")
@dp.expect("realistic_temperature", "temperature_c BETWEEN -90 AND 60")
@dp.expect("realistic_pressure", "pressure_hpa BETWEEN 500 AND 1100")
def silver_weather():
    r = spark.read.table("bronze_weather").withColumn("r", F.from_json("raw_json", SCHEMA))
    h = "r.hourly"
    z = r.select("city_ref", "fetched_at", "r.latitude", "r.longitude", F.explode(F.arrays_zip(
        f"{h}.time", f"{h}.temperature_2m", f"{h}.relative_humidity_2m",
        f"{h}.surface_pressure", f"{h}.wind_speed_10m")).alias("z"))
    return z.select(
        F.col("city_ref").alias("city_id"),
        F.to_timestamp("z.time", "yyyy-MM-dd'T'HH:mm").alias("observation_ts"),
        "latitude", "longitude",
        F.col("z.temperature_2m").alias("temperature_c"),
        F.col("z.relative_humidity_2m").alias("humidity_pct"),
        F.col("z.surface_pressure").alias("pressure_hpa"),
        F.col("z.wind_speed_10m").alias("wind_speed_kmh"),
        "fetched_at").withColumn(          # bronze keeps every snapshot: keep the newest value per city and hour
        "rn", F.row_number().over(Window.partitionBy("city_id", "observation_ts").orderBy(F.desc("fetched_at")))
    ).where("rn = 1").drop("rn").withColumn("is_forecast", F.col("observation_ts") > F.col("fetched_at"))
