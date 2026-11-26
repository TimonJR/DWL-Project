"""
Glue job (Glue 5.0, Spark): Open-Meteo "current" data, bronze -> silver.
 
Bronze layout (written by the ingestion Lambda):
  s3://<BRONZE_BUCKET>/bronze/open-meteo/airport=<ICAO>/date=YYYY-MM-DD/hour=HH/open-meteo_<ICAO>_<ts>.json.gz
 
Silver: Iceberg table, one row per airport and observation time (UTC).
The job is idempotent (MERGE), so a day can be processed any number of times.
 
Job parameters:
  --BRONZE_BUCKET       required
  --SILVER_WAREHOUSE    required, e.g. s3://hslu-dwdl-weather-flights-team3/silver/
                        (table data goes to <SILVER_WAREHOUSE>/open_meteo/)
  --process_date        optional, YYYY-MM-DD (default: today UTC)
  --lookback_days       optional, default 1 (= today + yesterday, catches the midnight run)
  --datalake-formats    iceberg   (Glue setting, enables Iceberg)
"""
import sys
from datetime import datetime, timedelta, timezone
 
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.conf import SparkConf
from pyspark.context import SparkContext
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql import types as T
 
# --------------------------------------------------------------------------- params
required = ["JOB_NAME", "BRONZE_BUCKET", "SILVER_WAREHOUSE"]
optional = [o for o in ["process_date", "lookback_days"] if f"--{o}" in sys.argv]
args = getResolvedOptions(sys.argv, required + optional)
 
process_date = (
    datetime.strptime(args["process_date"], "%Y-%m-%d").date()
    if "process_date" in args
    else datetime.now(timezone.utc).date()
)
lookback_days = int(args.get("lookback_days", 1))
dates = [(process_date - timedelta(days=i)).isoformat() for i in range(lookback_days + 1)]
 
BRONZE_BASE = f"s3://{args['BRONZE_BUCKET']}/bronze/open-meteo/"
CATALOG = "glue_catalog"
DATABASE = "wx_silver"
TABLE = f"{CATALOG}.{DATABASE}.open_meteo_current"
TABLE_LOCATION = args["SILVER_WAREHOUSE"].rstrip("/") + "/open_meteo"
 
# Units the silver columns are based on (Open-Meteo defaults).
EXPECTED_UNITS = {
    "rain": "mm", "showers": "mm", "snowfall": "cm", "precipitation": "mm",
    "visibility": "m",
    "wind_speed_10m": "km/h", "wind_speed_80m": "km/h",
    "wind_speed_120m": "km/h", "wind_speed_180m": "km/h",
    "wind_gusts_10m": "km/h",
}
MEASURES = [
    "rain", "showers", "snowfall", "precipitation", "visibility",
    "wind_speed_10m", "wind_speed_80m", "wind_speed_120m", "wind_speed_180m",
    "wind_direction_10m", "wind_direction_80m", "wind_direction_120m", "wind_direction_180m",
    "wind_gusts_10m",
]
 
# --------------------------------------------------------------------------- spark / iceberg
conf = (
    SparkConf()
    .set("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .set(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
    .set(f"spark.sql.catalog.{CATALOG}.warehouse", args["SILVER_WAREHOUSE"])
    .set(f"spark.sql.catalog.{CATALOG}.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
    .set(f"spark.sql.catalog.{CATALOG}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
    # keep partition values (airport, date, hour) as strings
    .set("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
    # parse/display timestamps in UTC, independent of cluster defaults
    .set("spark.sql.session.timeZone", "UTC")
)
sc = SparkContext.getOrCreate(conf=conf)
glue_context = GlueContext(sc)
spark = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)
log = glue_context.get_logger()
 
# --------------------------------------------------------------------------- schema
# Explicit schema: no costly inference, and stable types even if a value is null.
current_schema = T.StructType(
    [T.StructField("time", T.StringType()), T.StructField("interval", T.IntegerType())]
    + [T.StructField(m, T.DoubleType()) for m in MEASURES]
)
units_schema = T.StructType(
    [T.StructField("time", T.StringType()), T.StructField("interval", T.StringType())]
    + [T.StructField(m, T.StringType()) for m in MEASURES]
)
bronze_schema = T.StructType([
    T.StructField("latitude", T.DoubleType()),
    T.StructField("longitude", T.DoubleType()),
    T.StructField("elevation", T.DoubleType()),
    T.StructField("utc_offset_seconds", T.IntegerType()),
    T.StructField("current_units", units_schema),
    T.StructField("current", current_schema),
    T.StructField("_corrupt_record", T.StringType()),
    # partition columns from the S3 path
    T.StructField("airport", T.StringType()),
    T.StructField("date", T.StringType()),
    T.StructField("hour", T.StringType()),
])
 
# --------------------------------------------------------------------------- read bronze
def existing_paths(candidates):
    """Return only the glob paths that match at least one object in S3.
    Spark fails with 'Path does not exist' if a glob matches nothing
    (e.g. no data yet for yesterday on the very first day)."""
    hadoop_conf = sc._jsc.hadoopConfiguration()
    found = []
    for p in candidates:
        jpath = sc._jvm.org.apache.hadoop.fs.Path(p)
        matches = jpath.getFileSystem(hadoop_conf).globStatus(jpath)
        if matches is not None and len(matches) > 0:
            found.append(p)
    return found
 
 
def read_bronze(paths):
    return (
        spark.read
        .option("basePath", BRONZE_BASE)        # -> airport/date/hour become columns
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(bronze_schema)
        .json(paths)                            # .json.gz is decompressed automatically
        # _metadata.file_path is deterministic (unlike input_file_name()), required for MERGE
        .withColumn("source_file", F.col("_metadata.file_path"))
        .cache()
    )
 
 
def process(raw):
    # --------------------------------------------------------------------------- invalid records
    # Corrupt files or responses without a "current" block are skipped and counted.
    # The raw files stay in bronze, so they can be inspected later.
    bad_count = raw.filter(F.col("_corrupt_record").isNotNull() | F.col("current.time").isNull()).count()
    if bad_count:
        log.warn(f"{bad_count} invalid bronze records skipped")
 
    good = raw.filter(F.col("_corrupt_record").isNull() & F.col("current.time").isNotNull())
 
    # Unit check: fail fast if Open-Meteo ever returns other units than expected.
    for col, unit in EXPECTED_UNITS.items():
        wrong = good.filter(F.col(f"current_units.{col}") != unit).limit(1).count()
        if wrong:
            raise ValueError(f"Unexpected unit for {col}, expected '{unit}'")
 
    # --------------------------------------------------------------------------- transform
    # Without a timezone parameter Open-Meteo returns times in GMT -> treat as UTC.
    ingestion_ts = F.to_timestamp(
        F.regexp_extract("source_file", r"_(\d{8}T\d{6})Z\.json\.gz$", 1), "yyyyMMdd'T'HHmmss"
    )
 
    silver = good.select(
        F.upper("airport").alias("airport_icao"),
        F.to_timestamp("current.time", "yyyy-MM-dd'T'HH:mm").alias("observation_ts"),
        F.col("current.interval").alias("interval_s"),
        *[F.col(f"current.{m}").alias(m) for m in MEASURES],
        F.col("latitude").alias("grid_latitude"),      # coordinates of the model grid cell
        F.col("longitude").alias("grid_longitude"),
        F.col("elevation").alias("grid_elevation_m"),
        ingestion_ts.alias("ingestion_ts"),
        F.col("source_file"),
    ).withColumn("processed_at", F.current_timestamp())
 
    # Dedup: same airport + observation time can be fetched several times
    # (Lambda retries, manual reruns). Keep the most recent ingestion.
    w = Window.partitionBy("airport_icao", "observation_ts").orderBy(F.col("ingestion_ts").desc_nulls_last())
    silver = silver.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
 
    # Materialize the result once before the MERGE (deterministic source,
    # and the Bronze files are not read a second time during the MERGE).
    silver = silver.localCheckpoint(eager=True)
 
    # --------------------------------------------------------------------------- write silver
    # Database wx_silver already exists in the Glue Data Catalog.
    measure_ddl = ",\n    ".join(f"{m} DOUBLE" for m in MEASURES)
    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE} (
        airport_icao      STRING,
        observation_ts    TIMESTAMP,
        interval_s        INT,
        {measure_ddl},
        grid_latitude     DOUBLE,
        grid_longitude    DOUBLE,
        grid_elevation_m  DOUBLE,
        ingestion_ts      TIMESTAMP,
        source_file       STRING,
        processed_at      TIMESTAMP
    )
    USING iceberg
    PARTITIONED BY (days(observation_ts))
    LOCATION '{TABLE_LOCATION}'
    TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd')
    """)
 
    silver.createOrReplaceTempView("updates")
    spark.sql(f"""
    MERGE INTO {TABLE} t
    USING updates s
    ON  t.airport_icao = s.airport_icao
    AND t.observation_ts = s.observation_ts
    WHEN MATCHED AND s.ingestion_ts > t.ingestion_ts THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
    """)
 
    log.info(f"Merged {silver.count()} rows into {TABLE} for dates {dates}")
 
# --------------------------------------------------------------------------- main
candidates = [f"{BRONZE_BASE}airport=*/date={d}/" for d in dates]
paths = existing_paths(candidates)
log.info(f"Bronze paths with data: {paths} (checked: {candidates})")
 
if not paths:
    log.warn(f"No bronze data for {dates}, nothing to do.")
else:
    raw = read_bronze(paths)
    if raw.rdd.isEmpty():
        log.warn(f"Bronze files for {dates} are empty, nothing to do.")
    else:
        process(raw)
    raw.unpersist()
 
job.commit()
 