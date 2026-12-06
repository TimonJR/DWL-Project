"""
Gold: wx_gold.fact_airport_hour (full rebuild)

Grain:    one active monitored airport per UTC hour
Sources:  gold dim_airport, dim_weather, fact_flight
          silver adsb_positions, airlabs_ingestion_quality, open_meteo_weather
Measures: unique_aircraft / low_altitude_aircraft (ADS-B, ground or < 5 NM and < 3,000 ft)
          arrivals, departures, delayed_flights (>= 15 min), avg_delay_minutes (AirLabs)
          baseline_aircraft = median under clear weather, same weekday + hour
          activity_change_pct = change vs. baseline
          weather: temperature, precipitation, visibility, wind
Rules:    NULL = source had no data for that hour (not 0)
Params:   --DRY_RUN true = check only, nothing written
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
LOW_LEVEL_RADIUS_NM = 5      # = movement_radius_nm in config/airports.yaml
LOW_LEVEL_AGL_FT = 3000      # feet above field elevation
AIRLABS_WINDOW_H = 10        # AirLabs schedules cover about 10 hours ahead
DELAY_THRESHOLD_MIN = 15

# ---------------------------------------------------------------------------
# Job setup
# ---------------------------------------------------------------------------
DEFAULTS = {
    "JOB_NAME": "gold-fact-airport-hour",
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


DESIGN = {"fact_airport_hour": [
    ("airport_hour_key", "bigint"), ("airport_key", "string"), ("time_key", "bigint"),
    ("weather_key", "int"), ("unique_aircraft", "int"), ("low_altitude_aircraft", "int"),
    ("arrivals", "int"), ("departures", "int"), ("total_flights", "int"), ("delayed_flights", "int"),
    ("avg_delay_minutes", "double"), ("delayed_flight_pct", "double"), ("baseline_aircraft", "double"),
    ("activity_change_pct", "double"), ("temperature_2m", "double"), ("precipitation", "double"),
    ("visibility", "double"), ("wind_speed_10m", "double"), ("wind_gusts_10m", "double"),
    ("wind_direction_10m", "double")]}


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
# 1. Inputs
# ---------------------------------------------------------------------------
airports = (spark.read.parquet(uri("gold/dim_airport"))
            .where("is_monitored AND is_active")
            .select(F.col("airport_key").cast("string").alias("airport_key"),
                    F.col("icao_code").alias("airport_icao"), "elevation_ft"))
dim_weather = spark.read.parquet(uri("gold/dim_weather")).select("weather_key", "weather_class")
fact_flight = spark.read.parquet(uri("gold/fact_flight"))

has_adsb = path_exists("silver/adsb_positions")
adsb = spark.read.parquet(uri("silver/adsb_positions")) if has_adsb else None
has_quality = path_exists("silver/airlabs_ingestion_quality")
quality = spark.read.parquet(uri("silver/airlabs_ingestion_quality")) if has_quality else None
weather = read_weather()
print(f"Inputs: airports={airports.count()} flights={fact_flight.count()} "
      f"adsb={'yes' if has_adsb else 'MISSING'} quality={'yes' if has_quality else 'MISSING'} "
      f"weather={'yes' if weather is not None else 'MISSING'}")
show_step(airports, "Monitored, active airports")

# ---------------------------------------------------------------------------
# 2. Hour spine: every active airport x every completed hour of the covered period
# ---------------------------------------------------------------------------
bounds = [fact_flight.select(F.date_trunc("hour", "scheduled_time_utc").alias("h"))]
if adsb is not None:
    bounds.append(adsb.select(F.date_trunc("hour", "obs_ts").alias("h")))
if weather is not None:
    bounds.append(weather.select(F.col("weather_hour_utc").alias("h")))
all_hours = bounds[0]
for b in bounds[1:]:
    all_hours = all_hours.unionByName(b)
now_hour = F.date_trunc("hour", F.current_timestamp())
period = all_hours.where(F.col("h") < now_hour).agg(F.min("h").alias("lo"), F.max("h").alias("hi"))
rng = period.select(F.date_format("lo", "yyyy-MM-dd HH:mm").alias("lo"),
                    F.date_format("hi", "yyyy-MM-dd HH:mm").alias("hi")).first()
if rng["lo"] is None:
    raise RuntimeError("No completed hours with data found in any source")
print(f"Period: {rng['lo']} .. {rng['hi']} (UTC)")

# Built inside Spark (no Python datetime), so it is independent of the driver's time zone
spine = (period.select(F.explode(F.expr("sequence(lo, hi, interval 1 hour)")).alias("hour_utc"))
         .crossJoin(F.broadcast(airports)))
show_step(spine.groupBy("airport_icao").count(), "Hour spine (hours per airport)")

# ---------------------------------------------------------------------------
# 3. ADS-B: observed aircraft per airport-hour
# ---------------------------------------------------------------------------
if adsb is not None:
    a = (adsb.withColumn("hour_utc", F.date_trunc("hour", "obs_ts"))
             .join(F.broadcast(airports.select("airport_icao", "elevation_ft")), "airport_icao"))
    low = (F.col("on_ground") |
           ((F.col("dist_nm") <= LOW_LEVEL_RADIUS_NM) &
            (F.col("alt_baro_ft") <= F.coalesce("elevation_ft", F.lit(0)) + LOW_LEVEL_AGL_FT)))
    adsb_hour = a.groupBy("airport_icao", "hour_utc").agg(
        F.countDistinct("poll_ts").alias("_adsb_polls"),
        F.countDistinct("hex").cast("int").alias("unique_aircraft"),
        F.countDistinct(F.when(low, F.col("hex"))).cast("int").alias("low_altitude_aircraft"))
    spine = spine.join(adsb_hour, ["airport_icao", "hour_utc"], "left")
else:
    spine = (spine.withColumn("_adsb_polls", F.lit(None).cast("long"))
                  .withColumn("unique_aircraft", F.lit(None).cast("int"))
                  .withColumn("low_altitude_aircraft", F.lit(None).cast("int")))
show_step(spine.where("_adsb_polls > 0"), "ADS-B per airport-hour",
          ["airport_icao", "hour_utc", "_adsb_polls", "unique_aircraft", "low_altitude_aircraft"])

# ---------------------------------------------------------------------------
# 4. AirLabs: scheduled operations and delays per airport-hour
# ---------------------------------------------------------------------------
known = F.col("delay_minutes").isNotNull()
delayed = known & (F.col("delay_minutes") >= DELAY_THRESHOLD_MIN)
flight_hour = (fact_flight
    .withColumn("hour_utc", F.date_trunc("hour", "scheduled_time_utc"))
    .withColumn("airport_key", F.col("airport_key").cast("string"))
    .groupBy("airport_key", "hour_utc").agg(
        F.sum((F.col("direction") == "arrival").cast("int")).alias("_arr"),
        F.sum((F.col("direction") == "departure").cast("int")).alias("_dep"),
        F.sum(delayed.cast("int")).alias("_delayed"),
        F.sum(known.cast("int")).alias("_known"),
        F.avg("delay_minutes").alias("_avg_delay")))
spine = spine.join(flight_hour, ["airport_key", "hour_utc"], "left")

# Which hours did at least one AirLabs ingestion run cover? (10 h window ahead)
if quality is not None:
    icao_map = F.create_map(*[F.lit(x) for kv in IATA_TO_ICAO.items() for x in kv])
    if "airport_icao" not in quality.columns:
        quality = quality.withColumn("airport_icao", F.lit(None).cast("string"))
    q = (quality.withColumn("airport_icao", F.coalesce("airport_icao", icao_map[F.col("airport_id")]))
                .select(F.col("airport_icao").alias("q_icao"), "run_id",
                        F.col("snapshot_timestamp_utc").alias("q_snap")))
    cover = (spine.select("airport_icao", "hour_utc")
        .join(F.broadcast(q),
              (F.col("airport_icao") == F.col("q_icao")) &
              (F.col("q_snap") <= F.col("hour_utc") + F.expr("interval 1 hour")) &
              (F.col("q_snap") >= F.col("hour_utc") - F.expr(f"interval {AIRLABS_WINDOW_H} hours")))
        .groupBy("airport_icao", "hour_utc").agg(F.countDistinct("run_id").alias("_runs")))
    spine = spine.join(cover, ["airport_icao", "hour_utc"], "left")
else:
    spine = spine.withColumn("_runs", F.lit(None).cast("long"))

covered = (F.coalesce("_runs", F.lit(0)) > 0) | F.col("_arr").isNotNull()
def flights_col(c):
    """0 when AirLabs covered the hour but had no flight, NULL when it was not covered."""
    return F.when(covered, F.coalesce(c, F.lit(0))).cast("int")

spine = (spine
    .withColumn("arrivals", flights_col("_arr"))
    .withColumn("departures", flights_col("_dep"))
    .withColumn("total_flights", flights_col(F.col("_arr") + F.col("_dep")))
    .withColumn("delayed_flights", flights_col("_delayed"))
    .withColumn("avg_delay_minutes", F.round("_avg_delay", 1).cast("double"))
    .withColumn("delayed_flight_pct",
                F.when(F.col("_known") > 0, F.round(100.0 * F.col("_delayed") / F.col("_known"), 1))
                 .cast("double")))
show_step(spine.where("_arr IS NOT NULL"), "AirLabs per airport-hour",
          ["airport_icao", "hour_utc", "arrivals", "departures", "total_flights",
           "delayed_flights", "avg_delay_minutes", "delayed_flight_pct", "_runs"])

# ---------------------------------------------------------------------------
# 5. Weather
# ---------------------------------------------------------------------------
w_cols = {"temperature_2m": "temperature_2m", "precipitation_mm": "precipitation",
          "visibility_m": "visibility", "wind_speed_10m_kmh": "wind_speed_10m",
          "wind_gusts_10m_kmh": "wind_gusts_10m", "wind_direction_10m_deg": "wind_direction_10m"}
if weather is not None:
    spine = spine.join(
        weather.select("airport_icao", F.col("weather_hour_utc").alias("hour_utc"), "weather_key",
                       *[F.col(src).cast("double").alias(dst) for src, dst in w_cols.items()]),
        ["airport_icao", "hour_utc"], "left")
else:
    spine = spine.withColumn("weather_key", F.lit(None).cast("int"))
    for dst in w_cols.values():
        spine = spine.withColumn(dst, F.lit(None).cast("double"))
spine = (spine.withColumn("weather_key", F.coalesce("weather_key", F.lit(-1)).cast("int"))
              .join(F.broadcast(dim_weather), "weather_key", "left"))
show_step(spine.where("weather_key <> -1"), "Weather per airport-hour",
          ["airport_icao", "hour_utc", "weather_key", "weather_class", *w_cols.values()])

# ---------------------------------------------------------------------------
# 6. Clear-sky baseline (RQ1)
# ---------------------------------------------------------------------------
local = F.from_utc_timestamp("hour_utc", "Europe/Zurich")
spine = (spine.withColumn("_local_weekday", F.dayofweek(local))
              .withColumn("_local_hour", F.hour(local)))
baseline = (spine.where((F.col("weather_class") == "clear") & (F.col("_adsb_polls") > 0))
    .groupBy("airport_icao", "_local_weekday", "_local_hour").agg(
        F.percentile_approx("low_altitude_aircraft", 0.5).cast("double").alias("baseline_aircraft")))
spine = spine.join(baseline, ["airport_icao", "_local_weekday", "_local_hour"], "left")
spine = spine.withColumn(
    "activity_change_pct",
    F.when((F.col("baseline_aircraft") > 0) & (F.col("_adsb_polls") > 0),
           F.round(100.0 * (F.col("low_altitude_aircraft") - F.col("baseline_aircraft"))
                   / F.col("baseline_aircraft"), 1)).cast("double"))
show_step(spine.where("baseline_aircraft IS NOT NULL"), "Baseline",
          ["airport_icao", "hour_utc", "weather_class", "low_altitude_aircraft",
           "baseline_aircraft", "activity_change_pct"])

# ---------------------------------------------------------------------------
# 7. Final table
# ---------------------------------------------------------------------------
time_key = F.date_format("hour_utc", "yyyyMMddHH").cast("bigint")
fact_airport_hour = spine.select(
    F.xxhash64("airport_key", time_key).alias("airport_hour_key"),
    "airport_key",
    time_key.alias("time_key"),
    "weather_key",
    "unique_aircraft", "low_altitude_aircraft",
    "arrivals", "departures", "total_flights", "delayed_flights",
    "avg_delay_minutes", "delayed_flight_pct",
    "baseline_aircraft", "activity_change_pct",
    *w_cols.values(),
    F.lit(SCHEMA_VERSION).alias("schema_version"),
    F.lit(JOB_RUN_ID).alias("job_run_id"),
)

# ---------------------------------------------------------------------------
# 8. Checks + write (check mode: compare with the design and show)
# ---------------------------------------------------------------------------
dups = fact_airport_hour.groupBy("airport_key", "time_key").count().where("count > 1").count()
fact_airport_hour.groupBy("airport_key").agg(
    F.count("*").alias("hours"),
    F.count("unique_aircraft").alias("hours_with_adsb"),
    F.count("total_flights").alias("hours_with_airlabs"),
    F.sum((F.col("weather_key") != -1).cast("int")).alias("hours_with_weather"),
    F.sum("departures").alias("departures"),
    F.sum("arrivals").alias("arrivals"),
).orderBy("airport_key").show()
print(f"fact_airport_hour: {fact_airport_hour.count()} rows | duplicate keys: {dups}")
if dups:
    raise RuntimeError("fact_airport_hour has duplicate (airport_key, time_key) rows")

write_table(fact_airport_hour, "fact_airport_hour")
print("Check mode: nothing written" if DRY_RUN else "Done: wx_gold.fact_airport_hour")

job.commit()
