"""
Glue Spark job: gold dimensions -> wx_gold.dim_airport, dim_time, dim_weather, dim_aircraft

Builds the three shared dimensions of the star schema (Documentation,
chapter 4, "Gold layer: star schema"). Full rebuild on every run: the
dimensions are small and change rarely.

  dim_airport  every airport with an IATA code from OurAirports (so that
               departure AND arrival airports of AirLabs flights can be
               referenced): names, country name, coordinates, elevation,
               runway count (paved, >= 3,000 ft), longest runway, plus
               airport_tier / monitoring_radius_nm / is_monitored for the
               airports in config/airports.yaml.
               airport_key = crc32(icao_code) as string: stable, independent
               of load order; "-1" = unknown airport.
  dim_time     one row per UTC hour, time_key = yyyyMMddHH (bigint), with quarter,
               month, week, day, weekday, hour and season.
  dim_weather  WMO weather codes (as returned by Open-Meteo) with weather class
               and severity, plus rows for classes derived from measurements
               when no weather code is available (keys 1001-1004), and -1 unknown.
  dim_aircraft one row per aircraft seen by ADS-B (silver adsb_positions):
               aircraft_key = hex (ICAO 24-bit address), latest registration,
               type and category; "-1" = unknown aircraft.

Sources
  s3://<BUCKET>/bronze/ourairports/airports/ingest_date=YYYY-MM-DD/airports.csv  (latest)
  s3://<BUCKET>/bronze/ourairports/runways/ingest_date=YYYY-MM-DD/runways.csv    (latest)
  s3://<BUCKET>/bronze/ourairports/countries/ingest_date=YYYY-MM-DD/countries.csv (latest)
  OurAirports is static master data and is read directly from its raw CSV.

Output
  s3://<BUCKET>/gold/dim_airport/, dim_time/, dim_weather/, dim_aircraft/  (Parquet)

Job parameters (all optional)
  --BUCKET          S3 bucket of the data lake
  --GOLD_DATABASE   Glue database for the gold tables, default wx_gold
  --TIME_START      first day of dim_time, default 2026-01-01
  --TIME_END        last day of dim_time,  default 2027-12-31
  --DRY_RUN true    check mode: shows every step and the result tables, writes nothing
"""

import sys
from datetime import datetime, timezone

import boto3
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql import types as T
from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.utils import getResolvedOptions

SCHEMA_VERSION = 1

# ---------------------------------------------------------------------------
# Job setup
# ---------------------------------------------------------------------------
DEFAULTS = {
    "JOB_NAME": "gold-dimensions",
    "JOB_RUN_ID": "notebook",
    "BUCKET": "hslu-dwdl-weather-flights-team3",
    "GOLD_DATABASE": "wx_gold",
    "TIME_START": "2026-01-01",
    "TIME_END": "2027-12-31",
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
DRY_RUN = args["DRY_RUN"].lower() == "true"   # true = check mode: show results, write nothing
JOB_RUN_ID = args["JOB_RUN_ID"]
s3 = boto3.client("s3")
print(args)

# Monitored airports: same values as config/airports.yaml
# poll_radius_nm (config default 15) = radius of the adsb.lol requests -> monitoring_radius_nm
POLL_RADIUS_NM = 15.0
MONITORED = [
    # icao,  iata,  tier,       active, timezone
    ("LSZH", "ZRH", "hub",      True,  "Europe/Zurich"),
    ("LSGG", "GVA", "large",    True,  "Europe/Zurich"),
    ("LSZB", "BRN", "regional", True,  "Europe/Zurich"),
    ("LFSB", "BSL", "large",    False, "Europe/Zurich"),
    ("LSZA", "LUG", "regional", False, "Europe/Zurich"),
    ("EDDF", "FRA", "hub",      False, "Europe/Berlin"),
]

# WMO weather interpretation codes used by Open-Meteo.
# Classes follow the research questions: 95-99 thunderstorm, 71-77 snow,
# 61-65 rain, 0-3 clear (Documentation, chapter 1).
# severity: 0 none, 1 light, 2 moderate, 3 severe
WMO_CODES = [
    (0,  "Clear sky",                      "clear",        0),
    (1,  "Mainly clear",                   "clear",        0),
    (2,  "Partly cloudy",                  "clear",        0),
    (3,  "Overcast",                       "clear",        0),
    (45, "Fog",                            "fog",          2),
    (48, "Depositing rime fog",            "fog",          3),
    (51, "Drizzle: light",                 "rain",         1),
    (53, "Drizzle: moderate",              "rain",         1),
    (55, "Drizzle: dense",                 "rain",         2),
    (56, "Freezing drizzle: light",        "rain",         2),
    (57, "Freezing drizzle: dense",        "rain",         3),
    (61, "Rain: slight",                   "rain",         1),
    (63, "Rain: moderate",                 "rain",         2),
    (65, "Rain: heavy",                    "rain",         3),
    (66, "Freezing rain: light",           "rain",         2),
    (67, "Freezing rain: heavy",           "rain",         3),
    (71, "Snow fall: slight",              "snow",         1),
    (73, "Snow fall: moderate",            "snow",         2),
    (75, "Snow fall: heavy",               "snow",         3),
    (77, "Snow grains",                    "snow",         1),
    (80, "Rain showers: slight",           "rain",         1),
    (81, "Rain showers: moderate",         "rain",         2),
    (82, "Rain showers: violent",          "rain",         3),
    (85, "Snow showers: slight",           "snow",         1),
    (86, "Snow showers: heavy",            "snow",         3),
    (95, "Thunderstorm",                   "thunderstorm", 2),
    (96, "Thunderstorm with slight hail",  "thunderstorm", 3),
    (99, "Thunderstorm with heavy hail",   "thunderstorm", 3),
]
# Used by the fact jobs when the weather source has no weather code:
DERIVED_WEATHER = [
    (1001, "Derived from measurements: no precipitation", "clear", 0),
    (1002, "Derived from measurements: visibility < 1 km", "fog",   2),
    (1003, "Derived from measurements: rain",              "rain",  1),
    (1004, "Derived from measurements: snow",              "snow",  2),
]


def uri(path):
    return f"s3://{BUCKET}/{path}"


def list_keys(prefix):
    keys = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
        keys += [o["Key"] for o in page.get("Contents", [])]
    return keys


def ensure_database(name):
    """Create the gold database if it does not exist. False -> write Parquet without catalog."""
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
        print(f"Glue database '{name}' created")
        return True
    except Exception as exc:
        print(f"Could not create Glue database '{name}' ({type(exc).__name__}) -> no catalog")
        return False


USE_CATALOG = ensure_database(DATABASE)
print("Register tables in Glue catalog:", USE_CATALOG)


# Columns and types of the star schema design (lineage columns are added on top)
DESIGN = {
    "dim_airport": [("airport_key", "string"), ("icao_code", "string"), ("iata_code", "string"),
                    ("airport_name", "string"), ("airport_type", "string"), ("airport_tier", "string"),
                    ("country_code", "string"), ("country_name", "string"), ("municipality", "string"),
                    ("latitude", "double"), ("longitude", "double"), ("elevation_ft", "double"),
                    ("runway_count", "int"), ("longest_runway_ft", "int"), ("monitoring_radius_nm", "double")],
    "dim_time": [("time_key", "bigint"), ("timestamp_hour_utc", "timestamp"), ("date", "date"),
                 ("year", "int"), ("quarter", "int"), ("month", "int"), ("month_name", "string"),
                 ("week_of_year", "int"), ("day_of_month", "int"), ("day_of_week", "int"),
                 ("weekday_name", "string"), ("hour", "int"), ("is_weekend", "boolean"), ("season", "string")],
    "dim_weather": [("weather_key", "int"), ("weather_code", "int"), ("weather_class", "string"),
                    ("severity_level", "string"), ("is_adverse_weather", "boolean"),
                    ("weather_description", "string")],
    "dim_aircraft": [("aircraft_key", "string"), ("hex", "string"), ("registration", "string"),
                     ("aircraft_type", "string"), ("category", "string")],
}


def show_step(df, title, cols=None, n=5):
    """Check mode only: row count and a few rows after a transformation step."""
    if not DRY_RUN:
        return
    print(f"\n=== {title}: {df.count()} rows")
    (df.select(*cols) if cols else df).show(n, truncate=False)


def check_against_design(df, table):
    """Compare the columns and types of a result table with the design."""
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


def latest_csv(dataset):
    """Path of the newest OurAirports CSV (bronze/ourairports/<dataset>/ingest_date=.../)."""
    keys = sorted(k for k in list_keys(f"bronze/ourairports/{dataset}/") if k.endswith(f"{dataset}.csv"))
    return uri(keys[-1]) if keys else None


def blank_to_null(c):
    """Trimmed value, empty string -> NULL (instead of F.nullif, which fails on Glue's Spark 3.5.4)."""
    v = F.trim(F.col(c))
    return F.when(v != "", v)

def read_csv(path):
    return (spark.read.option("header", True).option("multiLine", True)
            .option("quote", '"').option("escape", '"').csv(path))


lineage = [F.lit(SCHEMA_VERSION).alias("schema_version"),
           F.lit(JOB_RUN_ID).alias("job_run_id"),
           F.lit(datetime.now(timezone.utc).replace(tzinfo=None)).cast("timestamp").alias("loaded_at_utc")]

# ---------------------------------------------------------------------------
# 1. dim_time - one row per UTC hour
# ---------------------------------------------------------------------------
hours = spark.sql(
    f"SELECT explode(sequence(to_timestamp('{args['TIME_START']} 00:00:00'), "
    f"to_timestamp('{args['TIME_END']} 23:00:00'), interval 1 hour)) AS timestamp_hour_utc")
ts = F.col("timestamp_hour_utc")
month = F.month(ts)
dim_time = hours.select(
    F.date_format(ts, "yyyyMMddHH").cast("bigint").alias("time_key"),
    ts,
    F.to_date(ts).alias("date"),
    F.year(ts).alias("year"),
    F.quarter(ts).alias("quarter"),
    month.alias("month"),
    F.date_format(ts, "MMMM").alias("month_name"),
    F.weekofyear(ts).alias("week_of_year"),
    F.dayofmonth(ts).alias("day_of_month"),
    ((F.dayofweek(ts) + 5) % 7 + 1).alias("day_of_week"),     # 1 = Monday ... 7 = Sunday
    F.date_format(ts, "EEEE").alias("weekday_name"),
    F.hour(ts).alias("hour"),                                 # UTC hour
    F.dayofweek(ts).isin(1, 7).alias("is_weekend"),
    F.when(month.isin(12, 1, 2), "winter").when(month.isin(3, 4, 5), "spring")
     .when(month.isin(6, 7, 8), "summer").otherwise("autumn").alias("season"),
    *lineage,
)
show_step(dim_time.where("time_key IN (2026112800, 2026112812, 2026063012)"), "dim_time (3 sample hours)")

# ---------------------------------------------------------------------------
# 2. dim_weather - WMO codes + derived classes + unknown
# ---------------------------------------------------------------------------
SEVERITY = {0: "none", 1: "light", 2: "moderate", 3: "severe"}
weather_rows = ([(c, c, cl, SEVERITY[sv], d) for c, d, cl, sv in WMO_CODES]
                + [(k, None, cl, SEVERITY[sv], d) for k, d, cl, sv in DERIVED_WEATHER]
                + [(-1, None, "unknown", None, "Unknown / no weather data")])
dim_weather = spark.createDataFrame(weather_rows, T.StructType([
    T.StructField("weather_key", T.IntegerType()),
    T.StructField("weather_code", T.IntegerType()),
    T.StructField("weather_class", T.StringType()),
    T.StructField("severity_level", T.StringType()),
    T.StructField("weather_description", T.StringType()),
])).select("weather_key", "weather_code", "weather_class", "severity_level",
           F.col("weather_class").isin("rain", "snow", "thunderstorm", "fog").alias("is_adverse_weather"),
           "weather_description", *lineage)
show_step(dim_weather.groupBy("weather_class", "severity_level").count().orderBy("weather_class"),
          "dim_weather by class and severity", n=40)

# ---------------------------------------------------------------------------
# 3. dim_airport - OurAirports + project configuration
# ---------------------------------------------------------------------------
monitored = (spark.createDataFrame(MONITORED, "m_icao string, m_iata string, airport_tier string, "
                                              "is_active boolean, timezone string")
             .withColumn("is_monitored", F.lit(True))
             .withColumn("monitoring_radius_nm", F.lit(POLL_RADIUS_NM)))

airports_path, runways_path = latest_csv("airports"), latest_csv("runways")
countries_path = latest_csv("countries")
print("OurAirports airports:", airports_path, "| runways:", runways_path, "| countries:", countries_path)

DIM_AIRPORT_COLUMNS = [
    "airport_key", "icao_code", "iata_code", "airport_name", "airport_type", "airport_tier",
    "country_code", "country_name", "municipality", "latitude", "longitude", "elevation_ft",
    "runway_count", "longest_runway_ft", "monitoring_radius_nm",
    # additional columns (not in the design, useful for filters and reporting)
    "runway_count_all", "is_monitored", "is_active", "timezone",
]

if airports_path:
    ap = read_csv(airports_path)
    if "icao_code" not in ap.columns:
        ap = ap.withColumn("icao_code", F.lit(None).cast("string"))
    ap = (ap
        .withColumn("icao", F.upper(F.coalesce(
            blank_to_null("icao_code"), blank_to_null("gps_code"), F.trim(F.col("ident")))))
        .withColumn("iata", F.upper(blank_to_null("iata_code")))
        .where(F.col("iata").isNotNull() | F.col("icao").isin([m[0] for m in MONITORED]))
        .where(F.col("type") != "closed")
        .select("ident", "icao", "iata",
                F.col("name").alias("airport_name"), "municipality",
                F.col("iso_country").alias("country_code"),
                F.col("latitude_deg").cast("double").alias("latitude"),
                F.col("longitude_deg").cast("double").alias("longitude"),
                F.col("elevation_ft").cast("double").alias("elevation_ft"),
                F.col("type").alias("airport_type"))
        .dropDuplicates(["icao"]))

    if runways_path:
        # runway_count: open, paved runways of at least 3,000 ft (OurAirports also
        # lists grass strips and helicopter strips, e.g. 01H at Zurich).
        # longest_runway_ft: longest open runway of any surface.
        # runway_count_all: every open runway record.
        surface = F.upper(F.coalesce(F.col("surface"), F.lit("")))
        unpaved = surface.rlike("GR|TURF|DIRT|GRAVEL|SAND|SNOW|ICE|WATER|SOIL")
        length = F.col("length_ft").cast("int")
        paved_main = ((length >= 3000) & ~unpaved
                      & ~F.coalesce(F.col("le_ident"), F.lit("")).rlike("H$"))
        rw = (read_csv(runways_path)
              .where(F.coalesce(F.col("closed"), F.lit("0")) != "1")
              .groupBy(F.upper(F.col("airport_ident")).alias("ident"))
              .agg(F.sum(paved_main.cast("int")).cast("int").alias("runway_count"),
                   F.max(length).cast("int").alias("longest_runway_ft"),
                   F.count("*").cast("int").alias("runway_count_all")))
        ap = ap.join(rw, "ident", "left")
        show_step(ap.where(F.col("ident").isin([m[0] for m in MONITORED])),
                  "dim_airport: runways of the monitored airports",
                  ["ident", "iata", "runway_count", "longest_runway_ft", "runway_count_all"], n=10)
    else:
        for c in ["runway_count", "longest_runway_ft", "runway_count_all"]:
            ap = ap.withColumn(c, F.lit(None).cast("int"))

    if countries_path:
        countries = (read_csv(countries_path)
                     .select(F.upper(F.trim("code")).alias("country_code"),
                             F.col("name").alias("country_name"))
                     .dropDuplicates(["country_code"]))
        ap = ap.join(F.broadcast(countries), "country_code", "left")
        if DRY_RUN:
            print("Airports without country name:", ap.where("country_name IS NULL").count())
    else:
        ap = ap.withColumn("country_name", F.lit(None).cast("string"))

    dim_airport = (ap.join(monitored, ap.icao == monitored.m_icao, "left")
        .select(F.crc32("icao").cast("string").alias("airport_key"),
                F.col("icao").alias("icao_code"), F.col("iata").alias("iata_code"),
                "airport_name", "airport_type", "airport_tier", "country_code", "country_name",
                "municipality", "latitude", "longitude", "elevation_ft",
                "runway_count", "longest_runway_ft", "monitoring_radius_nm", "runway_count_all",
                F.coalesce("is_monitored", F.lit(False)).alias("is_monitored"),
                F.coalesce("is_active", F.lit(False)).alias("is_active"),
                "timezone"))
else:
    print("WARNING: no OurAirports CSV in bronze/ourairports/ -> dim_airport only has the "
          "monitored airports, without names, coordinates and runways")
    dim_airport = monitored.select(
        F.crc32("m_icao").cast("string").alias("airport_key"),
        F.col("m_icao").alias("icao_code"), F.col("m_iata").alias("iata_code"),
        *[F.lit(None).cast(t).alias(c) for c, t in [
            ("airport_name", "string"), ("airport_type", "string"), ("country_code", "string"),
            ("country_name", "string"), ("municipality", "string"), ("latitude", "double"),
            ("longitude", "double"), ("elevation_ft", "double"), ("runway_count", "int"),
            ("longest_runway_ft", "int"), ("runway_count_all", "int")]],
        "airport_tier", "monitoring_radius_nm", "is_monitored", "is_active", "timezone")

unknown_airport = spark.createDataFrame(
    [("-1", None, None, "Unknown airport")],
    "airport_key string, icao_code string, iata_code string, airport_name string")
dim_airport = (dim_airport.unionByName(unknown_airport, allowMissingColumns=True)
    .withColumn("is_monitored", F.coalesce("is_monitored", F.lit(False)))
    .withColumn("is_active", F.coalesce("is_active", F.lit(False)))
    .select(*DIM_AIRPORT_COLUMNS, *lineage))

# Checks
dupes = dim_airport.groupBy("airport_key").count().where("count > 1").count()
missing = [m[0] for m in MONITORED
           if dim_airport.where(F.col("icao_code") == m[0]).count() == 0]
print(f"dim_airport: {dim_airport.count()} airports, {dupes} duplicate keys, "
      f"monitored missing: {missing or 'none'}")
print(f"dim_time: {dim_time.count()} hours | dim_weather: {dim_weather.count()} codes")
if dupes:
    raise RuntimeError("dim_airport has duplicate airport_key values")

# ---------------------------------------------------------------------------
# 4. dim_aircraft - one row per aircraft seen by ADS-B (silver adsb_positions)
# ---------------------------------------------------------------------------
# aircraft_key = ICAO 24-bit address (hex), the stable identity of an aircraft.
# Registration, type and category: the latest non-empty value seen.
aircraft_schema = "aircraft_key string, hex string, registration string, aircraft_type string, category string"
if list_keys("silver/adsb_positions/")[:1]:
    adsb = spark.read.parquet(uri("silver/adsb_positions"))
    hex_ = F.lower(F.trim("hex"))
    latest = lambda c: F.max_by(F.trim(F.col(c)), F.when(F.trim(F.col(c)) != "", F.col("obs_ts")))
    dim_aircraft = (adsb.where(hex_.isNotNull() & (hex_ != ""))
        .groupBy(hex_.alias("hex"))
        .agg(latest("registration").alias("registration"),
             latest("aircraft_type").alias("aircraft_type"),
             latest("category").alias("category"))
        .select(F.col("hex").alias("aircraft_key"), "hex", "registration", "aircraft_type", "category"))
else:
    print("WARNING: no silver/adsb_positions -> dim_aircraft only has the unknown row")
    dim_aircraft = spark.createDataFrame([], aircraft_schema)
dim_aircraft = (dim_aircraft
    .unionByName(spark.createDataFrame([("-1", None, None, None, None)], aircraft_schema))
    .select(*[c for c, _ in DESIGN["dim_aircraft"]], *lineage))
show_step(dim_aircraft.groupBy("category").count().orderBy(F.desc("count")), "dim_aircraft by category", n=20)

# Checks
for name, df, key in [("dim_time", dim_time, "time_key"), ("dim_weather", dim_weather, "weather_key"),
                      ("dim_airport", dim_airport, "airport_key"), ("dim_aircraft", dim_aircraft, "aircraft_key")]:
    d = df.groupBy(key).count().where("count > 1").count()
    print(f"{name}: {df.count()} rows, {d} duplicate keys")
    if d:
        raise RuntimeError(f"{name} has duplicate {key} values")

# ---------------------------------------------------------------------------
# 5. Write (check mode: compare with the design and show, nothing is written)
# ---------------------------------------------------------------------------
write_table(dim_time, "dim_time")
write_table(dim_weather, "dim_weather")
write_table(dim_airport, "dim_airport")
write_table(dim_aircraft, "dim_aircraft")
print("Check mode: nothing written" if DRY_RUN else "Done: wx_gold.dim_time, dim_weather, dim_airport, dim_aircraft")

job.commit()
