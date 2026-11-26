
# ============================================================================
# AirLabs Bronze -> Silver (Glue / PySpark) - everything in one cell
#
# Reads every Bronze run of the last LOOKBACK_DAYS that is not processed yet,
# cleans it and writes:
#   silver/airlabs_flight_schedules/airport_id=.../operation_date=.../
#   silver/airlabs_ingestion_quality/snapshot_date=.../
# Processed runs are marked in silver/_processed/airlabs/<run_id>.json.
#
# Job parameters (optional, defaults below): --S3_BUCKET  --GLUE_DATABASE  --LOOKBACK_DAYS
# ============================================================================
import sys
import json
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
spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")

# Parameters: job arguments if present, else notebook defaults.
DEFAULTS = {
    "JOB_NAME": "airlabs-bronze-to-silver",
    "S3_BUCKET": "hslu-dwdl-weather-flights-team3",
    "GLUE_DATABASE": "wx_silver",
    "LOOKBACK_DAYS": "3",
}
optional = [k for k in DEFAULTS if f"--{k}" in sys.argv]
args = dict(DEFAULTS, **getResolvedOptions(sys.argv, optional)) if optional else dict(DEFAULTS)

BUCKET = args["S3_BUCKET"]
DATABASE = args["GLUE_DATABASE"]
LOOKBACK_DAYS = int(args["LOOKBACK_DAYS"])

BRONZE = "bronze/airlabs"
SILVER_FLIGHTS = "silver/airlabs_flight_schedules"
SILVER_QUALITY = "silver/airlabs_ingestion_quality"
PROCESSED = "silver/_processed/airlabs"
TABLE_FLIGHTS = "silver_airlabs_flight_schedules"
TABLE_QUALITY = "silver_airlabs_ingestion_quality"

job.init(args["JOB_NAME"], args)
s3 = boto3.client("s3")
print(args)
# Constants and schema
OPERATION_TYPE = {"departures": "departure", "arrivals": "arrival"}
MAX_DELAY_MIN = 24 * 60   # > 24 h late  -> implausible
MIN_DELAY_MIN = -120      # > 2 h early  -> implausible

# AirLabs status values: scheduled, active / en-route, landed, cancelled, ...
STATUS_MAP = {"en-route": "active", "enroute": "active", "airborne": "active",
              "canceled": "cancelled"}

SOURCE_FIELDS = [
    "flight_iata", "flight_icao", "flight_number",
    "airline_iata", "airline_icao", "cs_airline_iata", "cs_flight_iata",
    "dep_iata", "dep_icao", "dep_terminal", "dep_gate",
    "arr_iata", "arr_icao", "arr_terminal", "arr_gate", "arr_baggage",
    "aircraft_icao", "status", "duration",
    "dep_time_utc", "dep_estimated_utc", "dep_actual_utc",
    "arr_time_utc", "arr_estimated_utc", "arr_actual_utc",
    "dep_delayed", "arr_delayed",
]
TIME_FIELDS = [f for f in SOURCE_FIELDS if f.endswith("_utc")]

# Everything is read as string first and typed explicitly afterwards:
# no schema-inference surprises when a page has only NULLs in a field.
BRONZE_SCHEMA = T.StructType([
    T.StructField("response", T.ArrayType(T.StructType(
        [T.StructField(f, T.StringType()) for f in SOURCE_FIELDS]
    )))
])

# S3 helpers
def list_keys(prefix):
    keys = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
        keys += [o["Key"] for o in page.get("Contents", [])]
    return keys


def read_json(key):
    return json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())


def find_manifests():
    """Bronze runs of the last LOOKBACK_DAYS that have no processed-marker yet."""
    done = {k.rsplit("/", 1)[-1][:-5] for k in list_keys(PROCESSED + "/")}
    today = datetime.now(timezone.utc).date()
    keys = []
    for d in range(LOOKBACK_DAYS):
        day = today - timedelta(days=d)
        keys += list_keys(f"{BRONZE}/_manifests/date={day:%Y-%m-%d}/")
    todo = [k for k in sorted(keys) if k.endswith(".json")
            and k.rsplit("_", 1)[-1][:-5] not in done]
    return todo


def bronze_paths(manifest):
    """s3:// paths of all data pages (not .meta.json) of one Bronze run."""
    snap = datetime.fromisoformat(manifest["snapshot_time"])
    run_id = manifest["run_id"]
    airports = {q["query"].split(":")[0] for q in manifest.get("queries", [])}
    airports |= {f.split(":")[0] for f in manifest.get("failures", [])}
    paths = []
    for direction in OPERATION_TYPE:
        for airport in sorted(airports):
            prefix = f"{BRONZE}/{direction}/airport={airport}/date={snap:%Y-%m-%d}/hour={snap:%H}/"
            paths += [f"s3://{BUCKET}/{k}" for k in list_keys(prefix)
                      if f"_{run_id}_" in k and k.endswith(".json") and not k.endswith(".meta.json")]
    return paths

# Steps 1, 2, 5, 6, 7 — flatten pages, add airport / direction / snapshot
def flatten(df_pages, run_id, snapshot_time):
    path_re = r"bronze/airlabs/(departures|arrivals)/airport=([A-Z0-9]{3})/"
    df = (
        df_pages
        .withColumn("bronze_key", F.input_file_name())
        .select("bronze_key", F.explode_outer("response").alias("r"))
        .where(F.col("r").isNotNull())
        .select("bronze_key", "r.*")
        .withColumn("direction", F.regexp_extract("bronze_key", path_re, 1))
        .withColumn("airport_id", F.regexp_extract("bronze_key", path_re, 2))
        .withColumn("operation_type",
                    F.when(F.col("direction") == "arrivals", "arrival").otherwise("departure"))
        .drop("direction")
        .withColumn("run_id", F.lit(run_id))
        .withColumn("snapshot_timestamp_utc",
                    F.to_timestamp(F.lit(snapshot_time[:19]), "yyyy-MM-dd'T'HH:mm:ss"))
    )
    return df

# Steps 3, 4, 8, 9, 10 + derived columns
def to_minutes(c):
    """Unknown or non-numeric stays NULL — never 0."""
    return F.round(F.col(c).cast("double")).cast("int")


def normalize_status(c):
    """lower-case, trimmed, synonyms mapped (en-route -> active). Empty -> NULL."""
    s_ = F.lower(F.trim(F.col(c)))
    out = F.when(s_ == "", F.lit(None))
    for raw, norm in STATUS_MAP.items():
        out = out.when(s_ == raw, F.lit(norm))
    return out.otherwise(s_)


def transform(df):
    # 9. Duplicates within ONE snapshot.
    #    a) exact repeats
    df = df.dropDuplicates([c for c in df.columns if c != "bronze_key"])
    #    b) same flight fetched twice in the same run (airport query + airline query,
    #       a few seconds apart, delay/status may differ) -> keep the LATER fetch.
    #    Different snapshots are never merged (step 10: history is preserved).
    df = (df
        .withColumn("_flight_key", F.coalesce("flight_iata", "flight_icao",
                    F.concat(F.lit("_noid_"), F.monotonically_increasing_id().cast("string"))))
        .withColumn("_airline_query",
                    (F.regexp_extract("bronze_key", r"_([A-Z0-9]+)_p\d{3}\.json$", 1) != "ALL").cast("int")))
    w = Window.partitionBy("run_id", "snapshot_timestamp_utc", "airport_id", "operation_type",
                           "_flight_key", "dep_time_utc") \
              .orderBy(F.col("_airline_query").desc(), F.col("bronze_key").desc())
    df = (df.withColumn("_rank", F.row_number().over(w))
            .where("_rank = 1")
            .drop("_rank", "_airline_query", "_flight_key"))

    # 3./4. Types - AirLabs *_utc strings are UTC (session time zone is UTC).
    #       Remember which non-empty values could NOT be parsed (step 11).
    unparsable = F.lit(False)
    for c in TIME_FIELDS:
        raw = F.trim(F.col(c))
        parsed = F.to_timestamp(c, "yyyy-MM-dd HH:mm")
        unparsable = unparsable | (raw.isNotNull() & (raw != "") & parsed.isNull())
    df = df.withColumn("_unparsable_time", unparsable)
    for c in TIME_FIELDS:
        df = df.withColumn(c, F.to_timestamp(c, "yyyy-MM-dd HH:mm"))

    # 7./8. Delays as whole minutes, unknown stays NULL; status normalized
    df = (
        df.withColumn("dep_delay_minutes", to_minutes("dep_delayed"))
          .withColumn("arr_delay_minutes", to_minutes("arr_delayed"))
          .withColumn("duration_minutes", to_minutes("duration"))
          .drop("dep_delayed", "arr_delayed", "duration")
          .withColumnRenamed("status", "flight_status_raw")
          .withColumn("flight_status", normalize_status("flight_status_raw"))
    )

    # 6. Derived airport-operation columns
    is_arr = F.col("operation_type") == "arrival"
    sched = F.when(is_arr, F.col("arr_time_utc")).otherwise(F.col("dep_time_utc"))
    delay = F.when(is_arr, F.col("arr_delay_minutes")).otherwise(F.col("dep_delay_minutes"))

    df = (
        df.withColumn("scheduled_time_utc", sched)
          .withColumn("operation_date",
                      F.coalesce(F.date_format("scheduled_time_utc", "yyyy-MM-dd"), F.lit("unknown")))
          .withColumn("operation_hour_utc", F.hour("scheduled_time_utc"))
          .withColumn("delay_minutes", delay)
          .withColumn("is_delayed_15min", F.col("delay_minutes") >= 15)  # NULL stays NULL
          .withColumn("is_codeshare", F.col("cs_flight_iata").isNotNull())
          .withColumn("operating_flight_iata", F.coalesce("cs_flight_iata", "flight_iata"))
          .withColumn("source_system", F.lit("airlabs"))
    )

    # 11. Validation -> valid / incomplete / invalid (record level only:
    #     pagination completeness lives in the ingestion-quality table)
    own_airport = F.when(is_arr, F.col("arr_iata")).otherwise(F.col("dep_iata"))
    other_time = F.when(is_arr, F.col("dep_time_utc")).otherwise(F.col("arr_time_utc"))

    def bad_delay(c):
        return F.col(c).isNotNull() & ((F.col(c) > MAX_DELAY_MIN) | (F.col(c) < MIN_DELAY_MIN))

    invalid = {   # record can't be used
        "missing_flight_id": F.col("flight_iata").isNull() & F.col("flight_icao").isNull(),
        "missing_scheduled_time": F.col("scheduled_time_utc").isNull(),
        "unparsable_timestamp": F.col("_unparsable_time"),
        "invalid_airport_code": ~F.coalesce(F.col("airport_id"), F.lit("")).rlike("^[A-Z0-9]{3}$"),
        "airport_mismatch": own_airport.isNotNull() & (own_airport != F.col("airport_id")),
        "arrival_before_departure": F.col("arr_time_utc") < F.col("dep_time_utc"),
        "implausible_dep_delay_minutes": bad_delay("dep_delay_minutes"),
        "implausible_arr_delay_minutes": bad_delay("arr_delay_minutes"),
    }
    incomplete = {   # usable, but some expected information is missing
        "missing_dep_iata": F.col("dep_iata").isNull(),
        "missing_arr_iata": F.col("arr_iata").isNull(),
        "missing_other_scheduled_time": other_time.isNull(),
        "missing_flight_status": F.col("flight_status").isNull(),
    }

    def any_of(conds):
        out = F.lit(False)
        for c in conds.values():
            out = out | F.coalesce(c, F.lit(False))
        return out

    names = F.concat_ws(",", *[F.when(F.coalesce(c, F.lit(False)), F.lit(n))
                               for n, c in {**invalid, **incomplete}.items()])
    df = (
        df.withColumn("data_quality_status",
                      F.when(any_of(invalid), "invalid")
                       .when(any_of(incomplete), "incomplete")
                       .otherwise("valid"))
          .withColumn("data_quality_issues", F.when(names != "", names))
          .drop("_unparsable_time")
    )
    return df

# Ingestion-quality rows (one per airport + direction of a run)
QUALITY_SCHEMA = T.StructType([
    T.StructField("run_id", T.StringType()),
    T.StructField("snapshot_timestamp_utc", T.TimestampType()),
    T.StructField("airport_id", T.StringType()),
    T.StructField("operation_type", T.StringType()),
    T.StructField("retrieved_records", T.LongType()),
    T.StructField("retrieved_operating_flights", T.LongType()),
    T.StructField("reported_total_items", T.LongType()),
    T.StructField("requests_used", T.LongType()),
    T.StructField("split_by_airline", T.BooleanType()),
    T.StructField("capped_airlines", T.StringType()),
    T.StructField("budget_exhausted", T.BooleanType()),
    T.StructField("is_potentially_incomplete", T.BooleanType()),
    T.StructField("invalid_records", T.LongType()),
    T.StructField("incomplete_records", T.LongType()),
    T.StructField("snapshot_date", T.StringType()),
])


def quality(manifest, silver_df):
    counts = {
        (r["airport_id"], r["operation_type"]): r
        for r in silver_df.groupBy("airport_id", "operation_type").agg(
            F.count("*").alias("n"),
            F.countDistinct("operating_flight_iata").alias("ops"),
            F.sum(F.when(F.col("data_quality_status") == "invalid", 1).otherwise(0)).alias("inv"),
            F.sum(F.when(F.col("data_quality_status") == "incomplete", 1).otherwise(0)).alias("warn"),
        ).collect()
    }
    snap = datetime.fromisoformat(manifest["snapshot_time"]).replace(tzinfo=None, microsecond=0)
    rows, seen = [], set()

    def add(airport, op, q):
        c = counts.get((airport, op))
        seen.add((airport, op))
        rows.append((
            manifest["run_id"], snap, airport, op,
            int(c["n"]) if c else 0, int(c["ops"]) if c else 0,
            q.get("total_items"), q.get("requests_used"),
            bool(q.get("split_by_airline")),
            ",".join(q.get("airlines_still_capped") or []) or None,
            bool(q.get("budget_exhausted")),
            not q.get("complete", False),
            int(c["inv"]) if c else 0, int(c["warn"]) if c else 0,
            snap.strftime("%Y-%m-%d"),
        ))

    for q in manifest.get("queries", []):
        airport, direction = q["query"].split(":")
        add(airport, OPERATION_TYPE[direction], q)
    for f in manifest.get("failures", []):   # queries that never finished
        airport, rest = f.split(":", 1)
        direction = rest.split()[0]
        if direction in OPERATION_TYPE and (airport, OPERATION_TYPE[direction]) not in seen:
            add(airport, OPERATION_TYPE[direction], {"budget_exhausted": True, "complete": False})
    return spark.createDataFrame(rows, QUALITY_SCHEMA)

# Step 11 — write Parquet + update Glue Data Catalog
FLIGHT_COLUMNS = [
    "flight_iata", "flight_icao", "flight_number", "airline_iata", "airline_icao",
    "cs_airline_iata", "cs_flight_iata", "operating_flight_iata", "is_codeshare",
    "dep_iata", "dep_icao", "dep_terminal", "dep_gate",
    "arr_iata", "arr_icao", "arr_terminal", "arr_gate", "arr_baggage",
    "aircraft_icao", "flight_status", "flight_status_raw",
    "dep_time_utc", "dep_estimated_utc", "dep_actual_utc",
    "arr_time_utc", "arr_estimated_utc", "arr_actual_utc",
    "dep_delay_minutes", "arr_delay_minutes", "duration_minutes",
    "operation_type", "scheduled_time_utc", "operation_hour_utc",
    "delay_minutes", "is_delayed_15min",
    "snapshot_timestamp_utc", "run_id", "source_system",
    "data_quality_status", "data_quality_issues", "bronze_key",
    "airport_id", "operation_date",          # partition columns last
]


def catalog_available():
    """True if GLUE_DATABASE is set and exists. Otherwise write plain Parquet."""
    if not DATABASE:
        return False
    try:
        boto3.client("glue").get_database(Name=DATABASE)
        return True
    except Exception as exc:
        print(f"Glue database '{DATABASE}' not usable ({type(exc).__name__}) "
              f"-> writing Parquet without catalog")
        return False


USE_CATALOG = catalog_available()
print("Register tables in Glue catalog:", USE_CATALOG)


def write(df, path, table, partition_keys):
    if not USE_CATALOG:
        (df.write.mode("append").partitionBy(*partition_keys)
           .parquet(f"s3://{BUCKET}/{path}/"))
        return
    sink = glueContext.getSink(
        connection_type="s3",
        path=f"s3://{BUCKET}/{path}/",
        enableUpdateCatalog=True,
        updateBehavior="UPDATE_IN_DATABASE",
        partitionKeys=partition_keys,
    )
    sink.setFormat("glueparquet", compression="snappy")
    sink.setCatalogInfo(catalogDatabase=DATABASE, catalogTableName=table)
    sink.writeFrame(DynamicFrame.fromDF(df, glueContext, table))


def mark_processed(manifest, summary):
    s3.put_object(Bucket=BUCKET, Key=f"{PROCESSED}/{manifest['run_id']}.json",
                  Body=json.dumps(summary).encode("utf-8"), ContentType="application/json")

# Run
manifest_keys = find_manifests()
print(f"{len(manifest_keys)} Bronze run(s) to process")

for key in manifest_keys:
    manifest = read_json(key)
    run_id = manifest["run_id"]
    paths = bronze_paths(manifest)
    if not paths:
        print(f"{run_id}: no Bronze pages, skipped")
        mark_processed(manifest, {"run_id": run_id, "bronze_files": 0})
        continue

    pages = spark.read.schema(BRONZE_SCHEMA).option("multiLine", True).json(paths)
    raw = flatten(pages, run_id, manifest["snapshot_time"]).cache()
    silver = transform(raw).select(*FLIGHT_COLUMNS).cache()
    qual = quality(manifest, silver)

    summary = {
        "run_id": run_id,
        "bronze_files": len(paths),
        "bronze_rows": raw.count(),
        "silver_rows": silver.count(),
        "status_counts": {r["data_quality_status"]: r["count"]
                          for r in silver.groupBy("data_quality_status").count().collect()},
        "processed_at": datetime.now(timezone.utc).isoformat(),
    }
    summary["duplicates_removed"] = summary["bronze_rows"] - summary["silver_rows"]

    write(silver, SILVER_FLIGHTS, TABLE_FLIGHTS, ["airport_id", "operation_date"])
    write(qual, SILVER_QUALITY, TABLE_QUALITY, ["snapshot_date"])
    mark_processed(manifest, summary)
    print(json.dumps(summary))

    raw.unpersist()
    silver.unpersist()

job.commit()

# Optional check in the notebook (don't keep it in the job)
# spark.read.parquet(f"s3://{BUCKET}/{SILVER_FLIGHTS}/") \
#     .groupBy("airport_id", "operation_type", "data_quality_status").count().show()
job.commit()