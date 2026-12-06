import re
import sys
from datetime import datetime, timedelta, timezone

import boto3
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql import Window
from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.utils import getResolvedOptions

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)

spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.ansi.enabled", "false")
spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")

SCHEMA_VERSION = 1
DEFAULTS = {
    "JOB_RUN_ID": "notebook",
    "JOB_NAME": "open-meteo-bronze-to-silver",
    "BUCKET": "hslu-dwdl-weather-flights-team3",
    "GLUE_DATABASE": "wx_silver",
    "LOOKBACK_DAYS": "3",
    "FULL_REFRESH": "false",
}
RESERVED = {"JOB_ID", "JOB_RUN_ID"}
optional = [k for k in DEFAULTS if k not in RESERVED and f"--{k}" in sys.argv]
resolved = getResolvedOptions(sys.argv, optional) if optional else {}
args = dict(DEFAULTS, **{k: v for k, v in resolved.items()
                         if v is not None and (k in DEFAULTS or k in RESERVED)})

BUCKET = args["BUCKET"]
DATABASE = args["GLUE_DATABASE"].strip()
LOOKBACK_DAYS = int(args["LOOKBACK_DAYS"])
FULL_REFRESH = args["FULL_REFRESH"].lower() == "true"
JOB_RUN_ID = args["JOB_RUN_ID"]

BRONZE_PREFIX = "bronze/open-meteo/"
SILVER_PATH = "silver/open_meteo_weather"
TABLE = "silver_open_meteo_weather"
PARTITIONS = ["airport_icao", "observation_date"]

job.init(args["JOB_NAME"], args)
s3 = boto3.client("s3")
print(args)


def uri(path):
    return f"s3://{BUCKET}/{path}"


# Weather variables (Open-Meteo names). Missing in a file -> NULL.
VARS = [
    "weather_code", "temperature_2m", "cloud_cover",
    "rain", "showers", "snowfall", "precipitation", "visibility",
    "wind_speed_10m", "wind_speed_80m", "wind_speed_120m", "wind_speed_180m",
    "wind_direction_10m", "wind_direction_80m", "wind_direction_120m", "wind_direction_180m",
    "wind_gusts_10m",
]
HEADER = [T.StructField("latitude", T.DoubleType()),
          T.StructField("longitude", T.DoubleType()),
          T.StructField("elevation", T.DoubleType()),
          T.StructField("utc_offset_seconds", T.LongType())]
SCHEMA = T.StructType(HEADER + [T.StructField("current", T.StructType(
    [T.StructField("time", T.StringType()), T.StructField("interval", T.LongType())]
    + [T.StructField(v, T.DoubleType()) for v in VARS]))])
OUTPUT_COLUMNS = (["observation_ts", "interval_s"] + VARS
                  + ["grid_latitude", "grid_longitude", "grid_elevation_m",
                     "data_source", "filled_from_backfill", "ingestion_ts", "source_file",
                     "processed_at", "job_run_id", "schema_version"]
                  + PARTITIONS)


# ---------------------------------------------------------------------------
# Which bronze files
# ---------------------------------------------------------------------------
today = datetime.now(timezone.utc).date()
start_date = None if FULL_REFRESH else today - timedelta(days=LOOKBACK_DAYS)
print("Mode:", "FULL_REFRESH" if FULL_REFRESH else f"incremental from {start_date}")


def list_keys(prefix):
    keys = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
        keys += [o["Key"] for o in page.get("Contents", [])
                 if o["Key"].endswith((".json", ".json.gz"))]
    return keys


def bronze_date(key):
    m = re.search(r"date=(\d{4}-\d{2}-\d{2})", key)
    return datetime.strptime(m.group(1), "%Y-%m-%d").date() if m else None


bronze_keys = list_keys(BRONZE_PREFIX)
if start_date:
    # one day earlier, so observations right after midnight are complete
    bronze_keys = [k for k in bronze_keys
                   if bronze_date(k) and bronze_date(k) >= start_date - timedelta(days=1)]
print(f"Bronze files: {len(bronze_keys)}")


# ---------------------------------------------------------------------------
# Read and flatten
# ---------------------------------------------------------------------------
file_col = F.input_file_name()


def to_utc(time_col):
    # Open-Meteo returns GMT unless a timezone is requested; utc_offset_seconds
    # makes it correct in both cases.
    return F.timestamp_seconds(F.unix_timestamp(time_col, "yyyy-MM-dd'T'HH:mm")
                               - F.coalesce("utc_offset_seconds", F.lit(0)))


def read_bronze(keys):
    df = (spark.read.schema(SCHEMA).option("multiLine", True)
          .json([uri(k) for k in keys]))
    interval = F.col("current.interval").cast("int")
    return df.select(
        F.regexp_extract(file_col, r"airport=([A-Z0-9]{4})", 1).alias("airport_icao"),
        to_utc(F.col("current.time")).alias("observation_ts"),
        interval.alias("interval_s"),
        *[F.col(f"current.{v}").alias(v) for v in VARS],
        F.col("latitude").alias("grid_latitude"),
        F.col("longitude").alias("grid_longitude"),
        F.col("elevation").alias("grid_elevation_m"),
        F.when((interval >= 3600) | file_col.contains("backfill"), "backfill")
         .otherwise("live").alias("data_source"),
        F.to_timestamp(F.regexp_extract(file_col, r"_(\d{8}T\d{6}Z)\.json", 1),
                       "yyyyMMdd'T'HHmmss'Z'").alias("ingestion_ts"),
        file_col.alias("source_file"),
        F.lit(False).alias("filled_from_backfill"),
    ).where("airport_icao != '' AND observation_ts IS NOT NULL")


def newest_per_observation(df):
    w = (Window.partitionBy("airport_icao", "observation_ts")
               .orderBy(F.col("ingestion_ts").desc_nulls_last(), F.col("source_file").desc()))
    return df.withColumn("_r", F.row_number().over(w)).where("_r = 1").drop("_r")


# filled into live rows from the backfill if missing there
FILL_FROM_BACKFILL = ["weather_code", "temperature_2m", "cloud_cover"]


def combine(df):
    df = newest_per_observation(df).withColumn("_h", F.date_trunc("hour", "observation_ts"))
    live = df.where("data_source = 'live'")
    backfill = df.where("data_source = 'backfill'")

    # 1. Missing values in live rows -> from the backfill of the same hour
    fill = (newest_per_observation(backfill.drop("_h").withColumn("observation_ts", F.date_trunc("hour", "observation_ts")))
            .select("airport_icao", F.col("observation_ts").alias("_h"),
                    *[F.col(c).alias(f"_bf_{c}") for c in FILL_FROM_BACKFILL]))
    live = live.drop("filled_from_backfill").join(fill, ["airport_icao", "_h"], "left")
    live = live.withColumn("filled_from_backfill", F.coalesce(F.greatest(
        *[(F.col(c).isNull() & F.col(f"_bf_{c}").isNotNull()) for c in FILL_FROM_BACKFILL]), F.lit(False)))
    for c in FILL_FROM_BACKFILL:
        live = live.withColumn(c, F.coalesce(c, f"_bf_{c}")).drop(f"_bf_{c}")

    live_hours = live.select("airport_icao", "_h").distinct()
    backfill = backfill.join(live_hours, ["airport_icao", "_h"], "left_anti")

    return live.unionByName(backfill).drop("_h")


def build():
    if not bronze_keys:
        return None
    df = combine(read_bronze(bronze_keys))
    df = (df.withColumn("weather_code", F.col("weather_code").cast("int"))
            .withColumn("observation_date", F.date_format("observation_ts", "yyyy-MM-dd"))
            .withColumn("processed_at", F.current_timestamp())
            .withColumn("job_run_id", F.lit(JOB_RUN_ID))
            .withColumn("schema_version", F.lit(SCHEMA_VERSION)))
    if start_date:
        df = df.where(F.col("observation_date") >= str(start_date))
    # few files per partition instead of one per shuffle task
    return df.select(*OUTPUT_COLUMNS).repartition(*PARTITIONS)


# ---------------------------------------------------------------------------
# Write: replace exactly the partitions that were rebuilt
# ---------------------------------------------------------------------------
def catalog_available():
    if not DATABASE:
        return False
    try:
        boto3.client("glue").get_database(Name=DATABASE)
        return True
    except Exception as exc:
        print(f"Glue database '{DATABASE}' not usable ({type(exc).__name__}) -> Parquet only")
        return False


def write(df):
    if FULL_REFRESH:
        glueContext.purge_s3_path(uri(SILVER_PATH) + "/", {"retentionPeriod": 0})
    else:
        for r in df.select(*PARTITIONS).distinct().collect():
            glueContext.purge_s3_path(
                uri(f"{SILVER_PATH}/airport_icao={r['airport_icao']}"
                    f"/observation_date={r['observation_date']}") + "/",
                {"retentionPeriod": 0})

    if catalog_available():
        sink = glueContext.getSink(connection_type="s3", path=uri(SILVER_PATH) + "/",
                                   enableUpdateCatalog=True, updateBehavior="UPDATE_IN_DATABASE",
                                   partitionKeys=PARTITIONS)
        sink.setFormat("glueparquet", compression="snappy")
        sink.setCatalogInfo(catalogDatabase=DATABASE, catalogTableName=TABLE)
        sink.writeFrame(DynamicFrame.fromDF(df, glueContext, TABLE))
        print(f"Written to {uri(SILVER_PATH)} and table {DATABASE}.{TABLE}")
    else:
        df.write.mode("append").partitionBy(*PARTITIONS).parquet(uri(SILVER_PATH))
        print(f"Written to {uri(SILVER_PATH)} (no catalog)")


silver = build()
if silver is None:
    print("No Open-Meteo bronze data found -> nothing to do")
else:
    silver = silver.cache()
    print("\n### Rows per airport and source")
    silver.groupBy("airport_icao", "data_source").agg(
        F.count("*").alias("rows"),
        F.min("observation_ts").alias("first"), F.max("observation_ts").alias("last"),
        F.count("weather_code").alias("with_weather_code"),
        F.count("temperature_2m").alias("with_temperature"),
        F.sum(F.col("filled_from_backfill").cast("int")).alias("filled_from_backfill"),
    ).orderBy("airport_icao", "data_source").show(50, truncate=False)
    write(silver)
    print(f"{silver.count()} rows written")

job.commit()