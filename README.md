# ✈️ When the Weather Turns: Measuring Its Impact on European Flight Operations

**A serverless data lake and data warehouse on AWS that measures, per airport and hour, how weather affects air traffic and flight delays.**

The platform combines four open data sources: live aircraft positions (adsb.lol), flight schedules and delays (AirLabs), weather observations (Open-Meteo) and airport master data (OurAirports). Scheduled AWS Lambda functions collect the data into a layered data lake on Amazon S3 (bronze → silver → gold). AWS Glue transforms it into a star schema, which is queried with Amazon Athena and visualised in Tableau.

The pilot phase monitors three Swiss airports, one per tier: **Zurich** (LSZH, hub), **Geneva** (LSGG, large) and **Bern** (LSZB, regional). More airports can be added in `config/airports.yaml` without code changes.

> **Status:** Ingestion, silver and gold layers are implemented. The Tableau dashboards and the final report chapters (visualisation, conclusions) are in progress.

---

## Research Questions

| | Question | Key result |
|---|---|---|
| **RQ1** | How do extreme weather events affect traffic density at European airports? | % change of low-level aircraft per hour versus a clear-sky baseline (`activity_change_pct`), per weather class and airport |
| **RQ2** | How does an airport's tier affect its resilience to adverse weather? | Mean and variance of the activity change per tier (hub, large, regional) and weather class |
| **RQ3** | How are adverse weather conditions associated with flight delays? | **Weather Delay Difference:** mean departure delay under a weather class minus mean delay under clear sky, plus the share of flights delayed by ≥ 15 min |

Weather is grouped into five classes derived from the WMO weather code: **clear, fog, rain, snow, thunderstorm**.

### Business Intelligence Questions

Each BI question belongs to one persona and one Tableau view:

| Persona | Question | View |
|---|---|---|
| **Airline operations control** (hub airline, Zurich) | How much activity will our hub lose per hour when a thunderstorm or snow is forecast, and how many reserve aircraft and crews should we plan? | Hub impact: hourly activity versus baseline |
| **Regional airport capacity planning** | Do regional airports lose more traffic in adverse weather than hubs? Is an investment in winter and low-visibility operations justified? | Tier resilience |
| **Aviation authority** | Under which weather conditions do delays increase most, and how does this differ across airports? | Weather delay matrix |

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        A[adsb.lol<br/>aircraft positions]
        B[AirLabs<br/>flight schedules]
        C[Open-Meteo<br/>weather]
        D[OurAirports<br/>airport master data]
    end
    subgraph Ingestion["Ingestion (EventBridge + Lambda)"]
        LA[every 2 min]
        LB[every 4 h]
        LC[hourly]
        LD[CSV import]
    end
    A --> LA
    B --> LB
    C --> LC
    D --> LD
    LA & LB & LC & LD --> BR[(S3 bronze<br/>raw JSON / CSV)]
    BR -->|Glue Spark jobs| SI[(S3 silver<br/>cleaned Parquet<br/>wx_silver)]
    SI -->|Glue workflow<br/>gold-star-schema| GO[(S3 gold<br/>star schema<br/>wx_gold)]
    GO --> AT[Amazon Athena]
    AT --> TB[Tableau]
```

| Source | Content used | Frequency | Bronze path |
|---|---|---|---|
| [adsb.lol](https://api.adsb.lol) | Aircraft within 15 NM of each airport: position, barometric altitude or ground status, speed, callsign | every 2 min | `bronze/adsb_lol/airport=<ICAO>/date=…/hour=…/` |
| [AirLabs](https://airlabs.co) | Departures and arrivals: scheduled, estimated and actual times, delay, status | every 4 h | `bronze/airlabs/…` |
| [Open-Meteo](https://open-meteo.com) | WMO weather code, temperature, precipitation, snowfall, visibility, wind, gusts | hourly | `bronze/open-meteo/airport=<ICAO>/date=…/hour=…/` |
| [OurAirports](https://github.com/davidmegginson/ourairports-data) | `airports.csv`, `countries.csv`, `runways.csv` | monthly | `bronze/ourairports/` |

**Design choices:**
- **Serverless lakehouse:** There is no database server. All layers are Parquet or JSON files in S3, registered in the Glue Data Catalog and queried with Athena, so the platform costs nothing while it is not queried.
- **UTC and ICAO everywhere:** All timestamps are UTC, and airports are identified by ICAO code in every layer.
- **Getting around AirLabs request limits:** The API returns at most 50 records per request. The Lambda therefore splits capped queries by airline, remembers the airlines it has seen in S3 and writes every page immediately.
- **Incremental silver, full-load gold:** Silver jobs process only new days or new ingestion runs. Gold tables are rebuilt on every run. They are small, the clear-sky baseline changes daily, and a full load is idempotent.

## Data Warehouse (Gold Layer)

Kimball-style star schema with two fact tables and four conformed dimensions, stored as Parquet in the Glue database `wx_gold`:

```mermaid
erDiagram
    fact_airport_hour }o--|| dim_airport : airport_key
    fact_airport_hour }o--|| dim_time : time_key
    fact_airport_hour }o--|| dim_weather : weather_key
    fact_flight }o--|| dim_airport : airport_key
    fact_flight }o--|| dim_time : time_key
    fact_flight }o--|| dim_weather : weather_key
    fact_flight }o--|| dim_aircraft : aircraft_key
```

| Table | Grain | Main content |
|---|---|---|
| `fact_airport_hour` | One monitored airport per UTC hour (periodic snapshot) | Unique and low-level aircraft (ADS-B: on the ground, or within 5 NM and below 3,000 ft), clear-sky baseline (median for the same weekday and hour), `activity_change_pct`, arrivals, departures, delayed flights, weather measures. `NULL` means that the source had no data for this hour. |
| `fact_flight` | One departure or arrival (transaction fact) | Delay in minutes, latest snapshot per flight with codeshares merged, weather in the scheduled hour, aircraft matched via ADS-B callsign within ±2 h |
| `dim_airport` | Airport | OurAirports attributes, runway count and length, tier, monitoring radius |
| `dim_time` | UTC hour | Quarter, month, week, weekday, hour, season |
| `dim_weather` | WMO weather code | Weather class and severity |
| `dim_aircraft` | ICAO 24-bit address | Registration, type, category |

Ratios such as the Weather Delay Difference are calculated at query time in Athena or Tableau, so that they stay correct for any filter.

## Repository Structure

```
├── config/
│   └── airports.yaml               # monitored airports (shared by all pipelines)
├── ingestion/                      # AWS Lambda functions (source → S3 bronze)
│   ├── lambda_function.py          # adsb.lol positions
│   ├── airlabs_lambda.py           # AirLabs schedules (with airline split)
│   ├── om_api_lambda.py            # Open-Meteo weather
│   └── csv_import.py               # OurAirports CSV files
├── transformation/                 # AWS Glue (PySpark) jobs
│   ├── silver/                     # bronze → silver: parse, clean, deduplicate
│   └── gold/                       # silver → gold: dimensions and fact tables
├── infrastructure/                 # IAM policies, EventBridge schedules, Glue workflow (JSON)
├── test-codes/                     # early Lambda prototypes
├── Documentation/                  # project report (LaTeX)
└── requirement.txt                 # Python dependencies of the Lambda functions
```

## Deployment

The platform runs on AWS. The resources are configured partly in the console and partly from the JSON files in `infrastructure/`.

1. **S3:** Create a bucket for the data lake (prefixes `bronze/`, `silver/`, `gold/`).
2. **Lambda:** Deploy the ingestion functions together with `config/airports.yaml` and the dependencies (`PyYAML`; `boto3` is included in the Lambda runtime). Set the environment variables:

   | Function | Variables |
   |---|---|
   | `lambda_function.py` (adsb.lol) | `BRONZE_BUCKET`, optional `AIRPORTS_CONFIG` |
   | `om_api_lambda.py` (Open-Meteo) | `BRONZE_BUCKET`, optional `AIRPORTS_CONFIG` |
   | `airlabs_lambda.py` (AirLabs) | `AIRLABS_API_KEY` (required, key from [AirLabs](https://airlabs.co)), `BRONZE_BUCKET`, optional limits such as `MAX_REQUESTS_PER_RUN` |
   | `csv_import.py` (OurAirports) | `TARGET_BUCKET`, optional `TARGET_PREFIX`, `DATASETS` |

3. **Schedules and permissions:** Create the EventBridge schedules and IAM roles from `infrastructure/<source>/`. Replace the account ID and role names with your own.
4. **Glue:** Create the databases `wx_silver` and `wx_gold`. Then create the silver jobs from `transformation/silver/` and the workflow `gold-star-schema` from `infrastructure/gold/glue_workflow.json` with the jobs in `transformation/gold/`. The gold jobs support `--DRY_RUN true`, which runs the checks without writing anything.
5. **Athena and Tableau:** Query `wx_gold` in Athena and connect Tableau through the Athena connector.

The API key is read only from the environment, and no credentials are stored in this repository.

## Limitations

- **Live data only:** The analysis period starts with the team's own data collection in November 2026 and covers a few months, so the results are indicative.
- **ADS-B coverage:** Reception depends on volunteer feeders. Aircraft close to the ground can be missed, especially at smaller airports. The low-level count is therefore an estimate of airport activity, not an exact movement count.
- **AirLabs:** The API returns at most 50 records per request, and the plan has a monthly request quota. A budget of 150 requests per run limits the cost, and incomplete runs are recorded. Some flights lack actual times, so their delay is stored as `NULL`.

## Tech Stack

AWS Lambda · Amazon EventBridge Scheduler · Amazon S3 · AWS Glue (PySpark, Data Catalog, Workflows) · Amazon Athena · IAM · Python · Parquet · Tableau

## Team

Timon Reichmuth · Sithursan Sivasubramaniam · Pascal Ingold

*Group project in Data Warehouse and Data Lake (DWL), MSc Applied Data Science & AI, Lucerne University of Applied Sciences and Arts (HSLU), autumn semester 2026.*
