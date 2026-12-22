# BRONZE layer: land raw data exactly as the source sends it (appended on every run)
import json, time, requests
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.datasource import DataSource, DataSourceStreamReader, InputPartition

CITIES = [  # id, name, country, lat, lon
    (1, "New Delhi", "IN", 28.6139, 77.2090),
    (2, "Mumbai", "IN", 19.0760, 72.8777),
    (3, "Bengaluru", "IN", 12.9716, 77.5946),
    (4, "London", "GB", 51.5072, -0.1276),
    (5, "New York", "US", 40.7128, -74.0060),
    (6, "Tokyo", "JP", 35.6762, 139.6503),
]

class OpenMeteoStream(DataSource):
    """Streaming source: every pipeline update reads one fresh snapshot from Open-Meteo."""
    @classmethod
    def name(cls): return "open_meteo"
    def schema(self): return "city_ref INT, raw_json STRING, fetched_at TIMESTAMP"
    def streamReader(self, schema): return OpenMeteoReader()

class OpenMeteoReader(DataSourceStreamReader):
    def initialOffset(self): return {"ts": 0}
    def latestOffset(self): return {"ts": int(time.time())}      # a new offset every run
    def partitions(self, start, end): return [InputPartition(end["ts"])]
    def commit(self, end): pass
    def read(self, partition):
        import json, requests, datetime
        resp = requests.get("https://api.open-meteo.com/v1/forecast", params={
            "latitude": ",".join(str(c[3]) for c in CITIES),
            "longitude": ",".join(str(c[4]) for c in CITIES),
            "hourly": "temperature_2m,relative_humidity_2m,surface_pressure,wind_speed_10m",
            "past_days": 1, "forecast_days": 1, "timezone": "UTC"}, timeout=30)
        resp.raise_for_status()
        now = datetime.datetime.now(datetime.timezone.utc)
        for c, r in zip(CITIES, resp.json()):
            yield (c[0], json.dumps(r), now)

spark.dataSource.register(OpenMeteoStream)

@dp.materialized_view(comment="Raw city list from the source system")
def bronze_city():
    return spark.createDataFrame(
        CITIES, "id INT, nm STRING, cntry STRING, lat DOUBLE, lon DOUBLE")

@dp.table(comment="Raw JSON from the free Open-Meteo API, appended on every run")
def bronze_weather():
    return spark.readStream.format("open_meteo").load()
