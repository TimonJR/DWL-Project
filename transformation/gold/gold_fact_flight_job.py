"""
Gold: wx_gold.fact_flight (full rebuild)

Grain:   one departure or arrival at a monitored airport, latest snapshot
Sources: silver airlabs_flight_schedules, adsb_positions, open_meteo_weather; gold dim_airport
Rules:   invalid rows dropped, codeshares merged, missing delay = NULL
Keys:    weather_key = weather in the scheduled hour (-1 = none)
         aircraft_key = ADS-B callsign match within +-2 h ("-1" = none)
Params:  --DRY_RUN true = check only, nothing written
"""

import sys
from datetime import datetime, timezone

import boto3
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql import Window
from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.utils import getResolvedOptions

SCHEMA_VERSION = 1

# ---------------------------------------------------------------------------
# Job setup
# ---------------------------------------------------------------------------
DEFAULTS = {
    "JOB_NAME": "gold-fact-flight",
    "JOB_RUN_ID": "notebook",
    "BUCKET": "hslu-dwdl-weather-flights-team3",
    "GOLD_DATABASE": "wx_gold",
    "WEATHER_PATH": "silver/open_meteo_weather",
    "DRY_RUN": "false",
}
# Glue passes --JOB_ID / --JOB_RUN_ID itself and getResolvedOptions registers them;
# requesting them again fails with "conflicting option string". Read them from the result.
RESERVED = {"JOB_ID", "JOB_RUN_ID"}
optional = [k for k in DEFAULTS if k not in RESERVED and f"--{k}" in sys.argv]
resolved = getResolvedOptions(sys.argv, optional) if optional else {}
args = dict(DEFAULTS, **{k: v for k, v in resolved.items() if v is not None and (k in DEFAULTS or k in RESERVED)})

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)
spark.conf.set("spark.sql.session.timeZone", "UTC")
# Glue 6 / Spark 4 switch ANSI mode on: invalid casts would fail instead of giving NULL
spark.conf.set("spark.sql.ansi.enabled", "false")

BUCKET = args["BUCKET"]
DATABASE = args["GOLD_DATABASE"]
JOB_RUN_ID = args["JOB_RUN_ID"]
DRY_RUN = args["DRY_RUN"].lower() == "true"   # true = check mode: show results, write nothing
print(args)

IATA_TO_ICAO = {"ZRH": "LSZH", "GVA": "LSGG", "BRN": "LSZB",
                "BSL": "LFSB", "LUG": "LSZA", "FRA": "EDDF"}


def uri(path):
    return f"s3://{BUCKET}/{path}"


def path_exists(path):
    s3 = boto3.client("s3")
    return s3.list_objects_v2(Bucket=BUCKET, Prefix=path.rstrip("/") + "/", MaxKeys=1).get("KeyCount", 0) > 0


def ensure_database(name):
    if not name:
        return False
    glue = boto3.client("glue")
    try:
        glue.get_database(Name=name)
        return True
    except Exception as exc:
        if type(exc).__name__ != "EntityNotFoundException":
            print(f"Glue database '{name}' not usable ({type(exc).__name__}) -> no catalog")
            return False
    try:
        glue.create_database(DatabaseInput={"Name": name, "Description": "Gold layer: star schema"})
        return True
    except Exception as exc:
        print(f"Could not create Glue database '{name}' ({type(exc).__name__}) -> no catalog")
        return False


USE_CATALOG = ensure_database(DATABASE)
print("Register tables in Glue catalog:", USE_CATALOG)


DESIGN = {"fact_flight": [
    ("flight_key", "bigint"), ("airport_key", "string"), ("time_key", "bigint"),
    ("aircraft_key", "string"), ("weather_key", "int"),
    ("flight_iata", "string"), ("flight_icao", "string"), ("airline_iata", "string"),
    ("airline_icao", "string"), ("flight_number", "string"), ("direction", "string"),
    ("origin_icao", "string"), ("destination_icao", "string"),
    ("scheduled_time_utc", "timestamp"), ("estimated_time_utc", "timestamp"),
    ("actual_time_utc", "timestamp"), ("delay_minutes", "int"), ("duration_minutes", "int"),
    ("status", "string"), ("snapshot_time", "timestamp")]}


def show_step(df, title, cols=None, n=5):
    if not DRY_RUN:
        return
    print(f"\n=== {title}: {df.count()} rows")
    (df.select(*cols) if cols else df).show(n, truncate=False)


def check_against_design(df, table):
    actual = dict(df.dtypes)
    print(f"\n##### {table}: {df.count()} rows, {len(df.columns)} columns")
    ok = True
    for col, typ in DESIGN.get(table, []):
        if col not in actual:
            print(f"  MISSING  {col} ({typ})"); ok = False
        elif actual[col] != typ:
            print(f"  TYPE     {col}: {actual[col]}, design says {typ}"); ok = False
    extra = [c for c in df.columns if c not in dict(DESIGN.get(table, []))]
    print("  design columns:", "all present with the right types" if ok else "see above")
    print("  additional columns:", extra or "none")
    return ok

def write_table(df, table, partition_keys=()):
    """Full rebuild: remove the old files, then write and register the table.
    In check mode (DRY_RUN) the table is only compared with the design and shown."""
    if DRY_RUN:
        check_against_design(df, table)
        df.printSchema()
        df.show(10, truncate=False)
        return
    path = uri(f"gold/{table}") + "/"
    glueContext.purge_s3_path(path, {"retentionPeriod": 0})
    if not USE_CATALOG:
        df.write.mode("overwrite").partitionBy(*partition_keys).parquet(path)
        return
    sink = glueContext.getSink(
        connection_type="s3", path=path,
        enableUpdateCatalog=True, updateBehavior="UPDATE_IN_DATABASE",
        partitionKeys=list(partition_keys),
    )
    sink.setFormat("glueparquet", compression="snappy")
    sink.setCatalogInfo(catalogDatabase=DATABASE, catalogTableName=table)
    sink.writeFrame(DynamicFrame.fromDF(df, glueContext, table))


def read_weather():
    """
    Hourly weather per airport from silver/open_meteo_weather/ (plain Parquet,
    written by the Open-Meteo silver job), or None if there is none.
    Column names are mapped to the gold names
    (rain -> rain_mm, snowfall -> snowfall_cm, visibility -> visibility_m, ...).
    """
    base = args["WEATHER_PATH"].strip("/")
    if not path_exists(base):
        print(f"No weather data at {base} -> weather_key = -1")
        return None
    w = spark.read.parquet(uri(base))
    print(f"Weather: {uri(base)}")

    rename = {"observation_ts": "weather_ts", "weather_hour_utc": "weather_ts",
              "rain": "rain_mm", "showers": "showers_mm", "snowfall": "snowfall_cm",
              "precipitation": "precipitation_mm", "visibility": "visibility_m",
              "wind_speed_10m": "wind_speed_10m_kmh", "wind_gusts_10m": "wind_gusts_10m_kmh",
              "wind_direction_10m": "wind_direction_10m_deg"}
    for old, new in rename.items():
        if old in w.columns and new not in w.columns:
            w = w.withColumnRenamed(old, new)

    # one row per airport and observation time (safety net against duplicates)
    if "processed_at" in w.columns:
        latest = Window.partitionBy("airport_icao", "weather_ts").orderBy(F.col("processed_at").desc())
        w = w.withColumn("_rank", F.row_number().over(latest)).where("_rank = 1").drop("_rank")
    else:
        w = w.dropDuplicates(["airport_icao", "weather_ts"])

    num = ["weather_code", "precipitation_mm", "rain_mm", "showers_mm", "snowfall_cm",
           "visibility_m", "wind_speed_10m_kmh", "wind_gusts_10m_kmh", "wind_direction_10m_deg",
           "temperature_2m"]
    for c in num:
        if c not in w.columns:
            w = w.withColumn(c, F.lit(None).cast("double"))

    # One row per airport and UTC hour: precipitation summed, gusts and weather code
    # maximum, the other values from the newest observation of the hour.
    w = (w.withColumn("weather_hour_utc", F.date_trunc("hour", "weather_ts"))
          .groupBy("airport_icao", "weather_hour_utc")
          .agg(F.max("weather_code").cast("int").alias("weather_code"),
               *[F.sum(c).alias(c) for c in ["precipitation_mm", "rain_mm", "showers_mm", "snowfall_cm"]],
               *[F.max_by(c, "weather_ts").alias(c) for c in
                 ["visibility_m", "wind_speed_10m_kmh", "wind_direction_10m_deg", "temperature_2m"]],
               F.max("wind_gusts_10m_kmh").alias("wind_gusts_10m_kmh"),
               F.count("*").alias("weather_observations")))
    precip = F.coalesce("precipitation_mm", "rain_mm", "showers_mm")
    any_measure = F.coalesce(precip, "snowfall_cm", "visibility_m").isNotNull()
    derived = (F.when(F.col("snowfall_cm") > 0, 1004)
                .when((F.coalesce("rain_mm", F.lit(0)) > 0) | (F.coalesce("showers_mm", F.lit(0)) > 0)
                      | (F.coalesce("precipitation_mm", F.lit(0)) > 0), 1003)
                .when(F.col("visibility_m") < 1000, 1002)
                .when(any_measure, 1001))
    return w.withColumn("weather_key", F.coalesce("weather_code", derived, F.lit(-1)).cast("int"))


# ---------------------------------------------------------------------------
# 1. Read silver + dimensions
# ---------------------------------------------------------------------------
silver = spark.read.parquet(uri("silver/airlabs_flight_schedules"))
for c, t in [("airport_icao", "string"), ("flight_number", "string"), ("airline_icao", "string"),
             ("dep_icao", "string"), ("arr_icao", "string"), ("duration_minutes", "int")]:
    if c not in silver.columns:
        silver = silver.withColumn(c, F.lit(None).cast(t))
icao_map = F.create_map(*[F.lit(x) for kv in IATA_TO_ICAO.items() for x in kv])
silver = (silver
    .withColumn("airport_icao", F.coalesce("airport_icao", icao_map[F.col("airport_id")]))
    .where(F.col("data_quality_status") != "invalid"))
show_step(silver.groupBy("airport_id", "operation_type", "data_quality_status").count()
                .orderBy("airport_id", "operation_type"), "Silver input (invalid rows removed)", n=20)

dim_airport = spark.read.parquet(uri("gold/dim_airport")).select("airport_key", "icao_code", "iata_code")

# ---------------------------------------------------------------------------
# 2. Latest snapshot per flight number
# ---------------------------------------------------------------------------
# Window functions instead of group-by + join: they also group NULL keys correctly.
silver = silver.withColumn("_fno", F.coalesce("flight_iata", "flight_icao"))
w_flight = Window.partitionBy("airport_id", "operation_type", "_fno", "dep_time_utc")
latest = (silver
    .withColumn("_rank", F.row_number().over(w_flight.orderBy(F.col("snapshot_timestamp_utc").desc())))
    .where("_rank = 1").drop("_rank"))
show_step(latest, "Latest snapshot per flight number",
          ["_fno", "operation_type", "dep_time_utc", "snapshot_timestamp_utc", "delay_minutes", "flight_status"])

# ---------------------------------------------------------------------------
# 3. Codeshares -> one row per operating flight
# ---------------------------------------------------------------------------
op_key = ["airport_id", "operation_type", "operating_flight_iata", "dep_time_utc", "dep_iata"]
latest = latest.withColumn("operating_flight_iata", F.coalesce("operating_flight_iata", "_fno"))
w_op = Window.partitionBy(*op_key)
flights = (latest
    .withColumn("_numbers", F.array_sort(F.collect_set("_fno").over(w_op)))
    .withColumn("_rank", F.row_number().over(w_op.orderBy(
        F.col("is_codeshare").asc(),                 # operating carrier's own record first
        F.col("snapshot_timestamp_utc").desc(),      # then the newest information
        F.col("_fno").asc())))
    .where("_rank = 1").drop("_rank"))
show_step(flights.where(F.size("_numbers") > 1), "Merged codeshares (examples)",
          ["operating_flight_iata", "_numbers", "is_codeshare", "dep_time_utc"])

# ---------------------------------------------------------------------------
# 4. Keys: airport, time, weather, aircraft
# ---------------------------------------------------------------------------
is_dep = F.col("operation_type") == "departure"
iata_to_icao = dim_airport.where("iata_code IS NOT NULL").select("iata_code", "icao_code")

flights = (flights
    .join(F.broadcast(dim_airport.select(F.col("iata_code").alias("airport_id"), "airport_key")),
          "airport_id", "left")
    .join(F.broadcast(iata_to_icao.select(F.col("iata_code").alias("dep_iata"), F.col("icao_code").alias("_dep_icao"))),
          "dep_iata", "left")
    .join(F.broadcast(iata_to_icao.select(F.col("iata_code").alias("arr_iata"), F.col("icao_code").alias("_arr_icao"))),
          "arr_iata", "left")
    .withColumn("airport_key", F.coalesce(F.col("airport_key").cast("string"), F.lit("-1")))
    .withColumn("origin_icao", F.coalesce("dep_icao", "_dep_icao"))
    .withColumn("destination_icao", F.coalesce("arr_icao", "_arr_icao"))
    .withColumn("_sched_hour", F.date_trunc("hour", "scheduled_time_utc")))

weather = read_weather()
if weather is not None:
    flights = flights.join(
        weather.select("airport_icao", F.col("weather_hour_utc").alias("_sched_hour"), "weather_key"),
        ["airport_icao", "_sched_hour"], "left")
else:
    flights = flights.withColumn("weather_key", F.lit(None).cast("int"))

# Operating flight identity (the codeshare row of a merged flight only knows the IATA number)
op_flight_icao = F.when(~F.col("is_codeshare"), F.upper(F.trim("flight_icao")))
flights = flights.withColumn(
    "flight_key", F.xxhash64("airport_icao", "operation_type", "operating_flight_iata", "dep_time_utc", "dep_iata")
).withColumn("_callsign", op_flight_icao)

# aircraft_key: ADS-B callsign = ICAO flight number, same airport, within +-2 h
if path_exists("silver/adsb_positions"):
    adsb = (spark.read.parquet(uri("silver/adsb_positions"))
            .select("airport_icao", F.upper(F.trim("callsign")).alias("_callsign"),
                    F.lower(F.trim("hex")).alias("_hex"), "obs_ts")
            .where("_callsign IS NOT NULL AND _hex IS NOT NULL"))
    cand = (flights.select("flight_key", "airport_icao", "_callsign", "scheduled_time_utc")
            .where("_callsign IS NOT NULL")
            .join(adsb, ["airport_icao", "_callsign"])
            .where((F.col("obs_ts") >= F.col("scheduled_time_utc") - F.expr("interval 2 hours")) &
                   (F.col("obs_ts") <= F.col("scheduled_time_utc") + F.expr("interval 2 hours")))
            .groupBy("flight_key", "_hex").agg(F.count("*").alias("_n")))
    best = (cand.withColumn("_r", F.row_number().over(Window.partitionBy("flight_key").orderBy(F.desc("_n"), "_hex")))
                .where("_r = 1").select("flight_key", F.col("_hex").alias("aircraft_key")))
    flights = flights.join(best, "flight_key", "left")
else:
    print("No silver/adsb_positions -> aircraft_key = -1")
    flights = flights.withColumn("aircraft_key", F.lit(None).cast("string"))

show_step(flights, "Keys", ["operating_flight_iata", "_callsign", "airport_key", "aircraft_key",
                            "weather_key", "origin_icao", "destination_icao"])

# ---------------------------------------------------------------------------
# 5. Final table
# ---------------------------------------------------------------------------
fact_flight = flights.select(
    "flight_key",
    "airport_key",
    F.date_format("scheduled_time_utc", "yyyyMMddHH").cast("bigint").alias("time_key"),
    F.coalesce("aircraft_key", F.lit("-1")).alias("aircraft_key"),
    F.coalesce("weather_key", F.lit(-1)).cast("int").alias("weather_key"),
    F.col("operating_flight_iata").alias("flight_iata"),
    F.col("_callsign").alias("flight_icao"),
    F.when(F.col("is_codeshare"), F.col("cs_airline_iata")).otherwise(F.col("airline_iata")).alias("airline_iata"),
    F.when(~F.col("is_codeshare"), F.col("airline_icao")).alias("airline_icao"),
    F.coalesce(F.when(~F.col("is_codeshare"), F.col("flight_number")),
               F.regexp_extract("operating_flight_iata", r"(\d+[A-Z]?)$", 1)).alias("flight_number"),
    F.col("operation_type").alias("direction"),
    "origin_icao", "destination_icao",
    "scheduled_time_utc",
    F.when(is_dep, F.col("dep_estimated_utc")).otherwise(F.col("arr_estimated_utc")).alias("estimated_time_utc"),
    F.when(is_dep, F.col("dep_actual_utc")).otherwise(F.col("arr_actual_utc")).alias("actual_time_utc"),
    F.col("delay_minutes").cast("int").alias("delay_minutes"),
    F.col("duration_minutes").cast("int").alias("duration_minutes"),
    F.col("flight_status").alias("status"),
    F.col("snapshot_timestamp_utc").alias("snapshot_time"),
    F.lit(SCHEMA_VERSION).alias("schema_version"),
    F.lit(JOB_RUN_ID).alias("job_run_id"),
)

# ---------------------------------------------------------------------------
# 6. Checks + write (check mode: compare with the design and show)
# ---------------------------------------------------------------------------
total = fact_flight.count()
dup_keys = fact_flight.groupBy("flight_key").count().where("count > 1").count()
stats = fact_flight.agg(
    F.sum(F.col("delay_minutes").isNotNull().cast("int")).alias("known_delay"),
    F.sum((F.col("weather_key") == -1).cast("int")).alias("no_weather"),
    F.sum((F.col("aircraft_key") != "-1").cast("int")).alias("with_aircraft"),
    F.sum((F.col("airport_key") == "-1").cast("int")).alias("unknown_airport")).first()
print(f"fact_flight: {total} flights | duplicate keys: {dup_keys} | known delay: {stats['known_delay']} "
      f"| without weather: {stats['no_weather']} | linked to an ADS-B aircraft: {stats['with_aircraft']} "
      f"| unknown airport: {stats['unknown_airport']}")
fact_flight.groupBy("airport_key", "direction").count().orderBy("airport_key", "direction").show()
if dup_keys:
    raise RuntimeError("fact_flight has duplicate flight_key values")

write_table(fact_flight, "fact_flight")
print("Check mode: nothing written" if DRY_RUN else "Done: wx_gold.fact_flight")

job.commit()
