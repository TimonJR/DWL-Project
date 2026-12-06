"""
Open-Meteo bronze -> silver (plain Parquet)

Input:  bronze/open-meteo/airport=<ICAO>/date=<YYYY-MM-DD>/hour=<HH>/*.json.gz
        live = interval 900, backfill = interval 3600
Output: silver/open_meteo_weather/airport_icao=<ICAO>/observation_date=<YYYY-MM-DD>/
        table wx_silver.silver_open_meteo_weather

Rules:  one row per airport + observation_ts (newest file wins)
        live wins over backfill in the same hour
        missing weather_code / temperature / clouds in live rows -> from backfill

Params: --FULL_REFRESH true  rebuild everything (after a backfill), default false
        --LOOKBACK_DAYS      days rebuilt in normal runs, default 3
"""

import sys
from datetime import datetime, timedelta, timezone

from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import (ArrayType, DoubleType, LongType, StringType,
                               StructField, StructType)

SCHEMA_VERSION = 1
MAX_POSITION_AGE_S = 60  # positions older than this at poll time are dropped

# ---------------------------------------------------------------------------
# Job setup
# ---------------------------------------------------------------------------
args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET"])
if "--PROCESS_DATE" in sys.argv:
    process_date = getResolvedOptions(sys.argv, ["PROCESS_DATE"])["PROCESS_DATE"]
else:
    process_date = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")

bucket = args["BUCKET"]
bronze_path = f"s3://{bucket}/bronze/adsb_lol/airport=*/date={process_date}/hour=*/*.json.gz"
silver_path = f"s3://{bucket}/silver/adsb_positions/"

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)
logger = glueContext.get_logger()
logger.info(f"Processing date {process_date} from {bronze_path}")

# ---------------------------------------------------------------------------
# 1. Read bronze
# ---------------------------------------------------------------------------
# Only the fields we need. alt_baro is a number in the air and "ground" on
# the ground, so it is read as string.
aircraft_schema = StructType([
    StructField("hex", StringType()),
    StructField("type", StringType()),
    StructField("flight", StringType()),
    StructField("r", StringType()),
    StructField("t", StringType()),
    StructField("category", StringType()),
    StructField("dbFlags", LongType()),
    StructField("alt_baro", StringType()),
    StructField("gs", DoubleType()),
    StructField("baro_rate", DoubleType()),
    StructField("track", DoubleType()),
    StructField("lat", DoubleType()),
    StructField("lon", DoubleType()),
    StructField("seen_pos", DoubleType()),
    StructField("dst", DoubleType()),
    StructField("dir", DoubleType()),
])
response_schema = StructType([
    StructField("now", LongType()),  # poll time in milliseconds since 1970
    StructField("ac", ArrayType(aircraft_schema)),
])

raw = (
    spark.read
    .schema(response_schema)
    .option("multiLine", True)  # one JSON object per file, spread over lines
    .json(bronze_path)
    .withColumn("source_file", F.input_file_name())
)

# ---------------------------------------------------------------------------
# 2. One row per aircraft and poll
# ---------------------------------------------------------------------------
positions = (
    raw
    .withColumn("aircraft", F.explode("ac"))
    .select("now", "source_file", "aircraft.*")
)

# ---------------------------------------------------------------------------
# 3. Clean and rename
# ---------------------------------------------------------------------------
positions = (
    positions
    # Airport and ingestion time come from the bronze file path
    .withColumn("airport_icao", F.regexp_extract("source_file", r"airport=([A-Z0-9]{4})", 1))
    .withColumn("ingestion_ts", F.to_timestamp(
        F.regexp_extract("source_file", r"_(\d{8}T\d{6}Z)\.json\.gz", 1),
        "yyyyMMdd'T'HHmmss'Z'"))
    # Times in UTC
    .withColumn("poll_ts", F.timestamp_seconds(F.col("now") / 1000))
    .withColumn("obs_ts", F.timestamp_seconds(F.col("now") / 1000 - F.col("seen_pos")))
    # Ground status and altitude
    .withColumn("on_ground", F.col("alt_baro") == "ground")
    .withColumn("alt_baro_ft",
                F.when(F.col("on_ground"), None).otherwise(F.col("alt_baro").cast("int")))
    # Callsign without trailing spaces, empty -> null
    .withColumn("callsign", F.nullif(F.trim("flight"), F.lit("")))
    # Filters
    .filter(F.col("lat").isNotNull() & F.col("lon").isNotNull())
    .filter(F.col("category").isNull() | ~F.col("category").startswith("C"))  # no ground vehicles
    .filter(F.col("seen_pos") <= MAX_POSITION_AGE_S)
    # Final columns
    .select(
        "obs_ts", "poll_ts", "hex", "callsign",
        F.col("r").alias("registration"),
        F.col("t").alias("aircraft_type"),
        "category",
        F.col("type").alias("message_type"),
        "on_ground", "alt_baro_ft",
        F.col("gs").alias("ground_speed_kt"),
        F.col("baro_rate").alias("baro_rate_fpm"),
        F.col("track").alias("track_deg"),
        "lat", "lon",
        F.col("dst").alias("dist_nm"),
        F.col("dir").alias("dir_deg"),
        F.col("dbFlags").cast("int").alias("db_flags"),
        "source_file", "ingestion_ts",
        F.lit(SCHEMA_VERSION).alias("schema_version"),
        F.lit(process_date).alias("date"),
        "airport_icao",
    )
    # The same aircraft can appear in two polls with the same position time
    .dropDuplicates(["hex", "obs_ts"])
)

# ---------------------------------------------------------------------------
# 4. Simple data quality log
# ---------------------------------------------------------------------------
# Polls are counted on the raw files, so polls without any aircraft count too
poll_counts = (
    raw.withColumn("airport_icao",
                   F.regexp_extract("source_file", r"airport=([A-Z0-9]{4})", 1))
    .groupBy("airport_icao")
    .agg(F.countDistinct("source_file").alias("polls"))
)
summary = (
    positions.groupBy("airport_icao")
    .agg(F.count("*").alias("rows"), F.countDistinct("hex").alias("aircraft"))
    .join(poll_counts, "airport_icao", "right")
    .collect()
)
for row in summary:
    # 720 polls per day expected (every 2 minutes)
    logger.info(f"{row['airport_icao']}: {row['polls']} polls, "
                f"{row['rows']} positions, {row['aircraft']} aircraft")

# ---------------------------------------------------------------------------
# 5. Write silver (replace this day's data, then append)
# ---------------------------------------------------------------------------
glueContext.purge_s3_path(f"{silver_path}date={process_date}/", {"retentionPeriod": 0})

sink = glueContext.getSink(
    connection_type="s3",
    path=silver_path,
    enableUpdateCatalog=True,
    updateBehavior="UPDATE_IN_DATABASE",
    partitionKeys=["date", "airport_icao"],
)
sink.setFormat("glueparquet")
sink.setCatalogInfo(catalogDatabase="wx_silver", catalogTableName="adsb_positions")
sink.writeFrame(DynamicFrame.fromDF(positions, glueContext, "adsb_positions"))

logger.info(f"Done: silver.adsb_positions for {process_date}")
job.commit()