import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init("refine-budapest-bike-data", {})

BUCKET = "budapest-bike-pipeline-david-2026"

# 1. Read Raw JSON datasets from S3 (recursive across date partitions)
bubi_raw = spark.read.option("recursiveFileLookup", "true").json(f"s3://{BUCKET}/raw/mol_bubi/")
weather_raw = spark.read.option("recursiveFileLookup", "true").json(f"s3://{BUCKET}/raw/weather/")
holidays_raw = spark.read.option("recursiveFileLookup", "true").json(f"s3://{BUCKET}/raw/holidays/")

# 2. Flatten MOL Bubi station_information & station_status
info_df = bubi_raw.select(
    F.col("ingested_at_utc"),
    F.explode("station_information.data.stations").alias("info")
).select(
    F.col("ingested_at_utc"),
    F.col("info.station_id").cast("string").alias("station_id"),
    F.col("info.name").alias("station_name"),
    F.col("info.lat").cast("double").alias("lat"),
    F.col("info.lon").cast("double").alias("lon"),
    F.col("info.capacity").cast("int").alias("capacity")
)

status_df = bubi_raw.select(
    F.col("ingested_at_utc"),
    F.explode("station_status.data.stations").alias("st")
).select(
    F.col("ingested_at_utc"),
    F.col("st.station_id").cast("string").alias("station_id"),
    F.col("st.num_bikes_available").cast("int").alias("num_bikes_available"),
    F.col("st.num_docks_available").cast("int").alias("num_docks_available"),
    F.col("st.is_renting").cast("boolean").alias("is_renting")
)

# Join station metadata with live status
stations_df = status_df.join(info_df, on=["ingested_at_utc", "station_id"], how="inner")

# Schema validation & quarantine
valid_stations = stations_df.filter(
    F.col("station_id").isNotNull() & 
    F.col("num_bikes_available").isNotNull() & 
    (F.col("capacity") > 0)
)
invalid_stations = stations_df.filter(
    F.col("station_id").isNull() | 
    F.col("num_bikes_available").isNull() | 
    (F.col("capacity") <= 0)
)

if invalid_stations.count() > 0:
    invalid_stations.write.mode("append").json(f"s3://{BUCKET}/errors/glue_quarantine/")

# Derive time keys & utilization metrics
stations_enriched = valid_stations.withColumn(
    "event_ts", F.to_timestamp("ingested_at_utc")
).withColumn(
    "event_date", F.to_date("event_ts").cast("string")
).withColumn(
    "event_hour", F.date_trunc("hour", "event_ts")
).withColumn(
    "year", F.year("event_ts")
).withColumn(
    "month", F.month("event_ts")
).withColumn(
    "day", F.dayofmonth("event_ts")
).withColumn(
    "utilization_rate", F.round(F.col("num_bikes_available") / F.col("capacity"), 3)
).withColumn(
    "is_empty_dock", F.when(F.col("num_bikes_available") == 0, True).otherwise(False)
).withColumn(
    "is_full_dock", F.when(F.col("num_docks_available") == 0, True).otherwise(False)
)

# 3. Flatten Open-Meteo Weather & align to hourly timestamp
weather_df = weather_raw.select(
    F.date_trunc("hour", F.to_timestamp("current.time")).alias("event_hour"),
    F.col("current.temperature_2m").cast("double").alias("temperature_c"),
    F.col("current.apparent_temperature").cast("double").alias("apparent_temp_c"),
    F.col("current.relative_humidity_2m").cast("int").alias("humidity_pct"),
    F.col("current.precipitation").cast("double").alias("precipitation_mm"),
    F.col("current.rain").cast("double").alias("rain_mm"),
    F.col("current.wind_speed_10m").cast("double").alias("wind_speed_kmh"),
    F.col("current.weather_code").cast("int").alias("weather_code")
).dropDuplicates(["event_hour"])

# 4. Prepare Hungary Public Holidays lookup (distinct dates)
holidays_df = holidays_raw.select(
    F.col("date").cast("string").alias("event_date"),
    F.col("localName").alias("holiday_local_name"),
    F.col("name").alias("holiday_name")
).dropDuplicates(["event_date"])

# 5. Integrate all 3 sources (Bikes + Weather + Holidays)
curated_df = stations_enriched.join(
    weather_df, on="event_hour", how="left"
).join(
    holidays_df, on="event_date", how="left"
).withColumn(
    "is_public_holiday", F.when(F.col("holiday_name").isNotNull(), True).otherwise(False)
).withColumn(
    "day_type",
    F.when(F.col("is_public_holiday"), "Public Holiday")
     .when(F.dayofweek("event_ts").isin([1, 7]), "Weekend")
     .otherwise("Workday")
)

# 6. Write Snappy-compressed, date-partitioned Parquet to Curated Zone
curated_df.write.mode("overwrite").partitionBy("year", "month", "day").parquet(
    f"s3://{BUCKET}/curated/budapest_bike_weather/"
)

job.commit()
