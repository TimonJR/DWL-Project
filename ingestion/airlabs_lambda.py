"""
AirLabs schedules -> S3 bronze ingestion, with airline split.

Designed to run every 4 hours (EventBridge: rate(4 hours)).
The AirLabs schedules endpoint returns a rolling window of ~10 h ahead,
so with a 4 h trigger every flight is captured in at least two snapshots.
Deduplicate in the silver layer on (flight_iata, dep_time_utc).

How the split works
-------------------
1. Query by airport (e.g. dep_iata=FRA).
2. If the API caps the result (unique flights < total_items), query again
   per airline (dep_iata=FRA&airline_iata=LH, ...). Each airline query has
   its own cap, so together they cover far more.
3. Airlines seen in any run are remembered in S3
   (bronze/airlabs/_state/airlines/...), so later runs also query airlines
   that didn't show up in the capped first pages.
4. Airlines are queried most-frequent first, so if the request budget runs
   out, the biggest gaps were filled first.
5. Every page is written to S3 immediately, so nothing fetched is lost.

Environment variables
---------------------
S3_BUCKET              (required)
AIRLABS_API_KEY        (required)
PAGE_LIMIT             records per request. Free key max 50, paid max 1000. Default 50
MAX_PAGES              safety cap on pages per query.                       Default 50
MAX_REQUESTS_PER_RUN   hard quota guard for one invocation.                 Default 150
SPLIT_BY_AIRLINE       "true" -> split capped queries by airline.           Default true
MAX_AIRLINES_PER_QUERY max airline sub-queries per airport+direction.       Default 80
MAX_REQUESTS_PER_QUERY max requests for one airport+direction, so one big
                       airport (FRA) can't starve the others.               Default 60
FAIL_ON_INCOMPLETE     "true" -> raise if any query is still incomplete.    Default false
"""

import os
import json
import uuid
import time
import boto3
import urllib.request
import urllib.parse
import urllib.error
from collections import Counter
from datetime import datetime, timezone

s3 = boto3.client("s3")

API_URL = "https://airlabs.co/api/v9/schedules"
BUCKET = os.environ["S3_BUCKET"]

AIRPORTS = [
    {"icao": "LSZH", "iata": "ZRH", "tier": "hub", "active": True},
    {"icao": "LSGG", "iata": "GVA", "tier": "large", "active": True},
    {"icao": "LSZB", "iata": "BRN", "tier": "regional", "active": True},  # 0 flights in test
    {"icao": "LFSB", "iata": "BSL", "tier": "large", "active": False},
    {"icao": "LSZA", "iata": "LUG", "tier": "regional", "active": False},  # 0 flights in test
    {"icao": "EDDF", "iata": "FRA", "tier": "hub", "active": False},
]

DIRECTIONS = {"departures": "dep_iata", "arrivals": "arr_iata"}

PAGE_LIMIT = int(os.environ.get("PAGE_LIMIT", "50"))
MAX_PAGES = int(os.environ.get("MAX_PAGES", "50"))
MAX_REQUESTS_PER_RUN = int(os.environ.get("MAX_REQUESTS_PER_RUN", "150"))
SPLIT_BY_AIRLINE = os.environ.get("SPLIT_BY_AIRLINE", "true").lower() == "true"
MAX_AIRLINES_PER_QUERY = int(os.environ.get("MAX_AIRLINES_PER_QUERY", "80"))
MAX_REQUESTS_PER_QUERY = int(os.environ.get("MAX_REQUESTS_PER_QUERY", "60"))
FAIL_ON_INCOMPLETE = os.environ.get("FAIL_ON_INCOMPLETE", "false").lower() == "true"

RETRYABLE_HTTP = {429, 500, 502, 503, 504}


class BudgetExceeded(Exception):
    def __init__(self, msg, scope):
        super().__init__(msg)
        self.scope = scope  # "run" or "query"


class RequestBudget:
    """Stops the run before it burns through the monthly API quota.
    A child budget (per airport+direction) also counts against its parent."""

    def __init__(self, max_requests, parent=None, scope="run"):
        self.max_requests = max_requests
        self.parent = parent
        self.scope = scope
        self.used = 0

    def take(self):
        if self.used >= self.max_requests:
            raise BudgetExceeded(
                f"{self.scope} budget of {self.max_requests} requests reached",
                self.scope,
            )
        if self.parent:
            self.parent.take()
        self.used += 1

    def child(self, max_requests):
        return RequestBudget(max_requests, parent=self, scope="query")


# --------------------------------------------------------------------------
# HTTP
# --------------------------------------------------------------------------

def api_get(api_key, params, budget, retries=3):
    """One AirLabs call with retry on transient errors. Never logs the URL."""
    query = dict(params, api_key=api_key)
    url = API_URL + "?" + urllib.parse.urlencode(query)
    request = urllib.request.Request(
        url, headers={"User-Agent": "HSLU-Flight-Weather/1.0"}
    )

    for attempt in range(retries + 1):
        budget.take()
        try:
            with urllib.request.urlopen(request, timeout=20) as response:
                payload = json.load(response)
            break
        except urllib.error.HTTPError as exc:
            if exc.code in RETRYABLE_HTTP and attempt < retries:
                time.sleep(2 ** attempt)
                continue
            raise RuntimeError(f"AirLabs HTTP {exc.code}") from None
        except urllib.error.URLError as exc:
            if attempt < retries:
                time.sleep(2 ** attempt)
                continue
            raise RuntimeError(f"AirLabs network error: {exc.reason}") from None

    if not isinstance(payload, dict):
        raise ValueError("Unexpected AirLabs response format")
    if payload.get("error"):
        err = payload["error"]
        raise RuntimeError(
            f"AirLabs error: {err.get('code', 'unknown')} - {err.get('message', '')}"
        )
    if not isinstance(payload.get("response"), list):
        raise ValueError("Missing AirLabs response list")
    return payload


# --------------------------------------------------------------------------
# S3 helpers
# --------------------------------------------------------------------------

def put_json(key, obj):
    s3.put_object(
        Bucket=BUCKET,
        Key=key,
        Body=json.dumps(obj).encode("utf-8"),
        ContentType="application/json",
    )


def get_json(key, default):
    try:
        obj = s3.get_object(Bucket=BUCKET, Key=key)
        return json.loads(obj["Body"].read())
    except s3.exceptions.NoSuchKey:
        return default
    except Exception as exc:  # missing permission etc. -> don't fail the run
        print(json.dumps({"event": "state_read_failed", "key": key,
                          "error": type(exc).__name__}))
        return default


def airline_state_key(airport, direction):
    return (
        f"bronze/airlabs/_state/airlines/"
        f"airport={airport['iata']}/direction={direction}.json"
    )


class BronzeWriter:
    """Writes each raw page + sidecar metadata as soon as it is fetched."""

    def __init__(self, airport, direction, snapshot, run_id):
        self.airport = airport
        self.direction = direction
        self.snapshot = snapshot
        self.run_id = run_id
        self.files = 0
        self.records = 0

    def __call__(self, payload, filters, page_no, offset):
        s = self.snapshot
        prefix = (
            f"bronze/airlabs/{self.direction}/"
            f"airport={self.airport['iata']}/"
            f"date={s:%Y-%m-%d}/hour={s:%H}/"
        )
        tag = filters.get("airline_iata", "ALL")
        name = f"{s:%Y%m%dT%H%M%SZ}_{self.run_id}_{tag}_p{page_no:03d}"
        key = prefix + name + ".json"

        put_json(key, payload)  # raw API payload, untouched
        put_json(prefix + name + ".meta.json", {
            "source": "airlabs",
            "run_id": self.run_id,
            "airport_iata": self.airport["iata"],
            "airport_icao": self.airport["icao"],
            "direction": self.direction,
            "filters": filters,
            "snapshot_time": s.isoformat(),
            "page": page_no,
            "offset": offset,
            "page_limit": PAGE_LIMIT,
            "record_count": len(payload["response"]),
            "data_key": key,
        })
        self.files += 1
        self.records += len(payload["response"])


# --------------------------------------------------------------------------
# Core
# --------------------------------------------------------------------------

def operating_airline(r):
    """Airline that actually flies the plane. Codeshare rows name it in cs_airline_iata."""
    if r.get("cs_flight_iata") or r.get("cs_airline_iata"):
        return r.get("cs_airline_iata")
    return r.get("airline_iata")


def flight_key(r):
    """Key of the *operating* flight, so codeshare rows count once.
    In AirLabs, a codeshare row carries the operating flight in cs_flight_iata."""
    operating = r.get("cs_flight_iata") or r.get("flight_iata") or r.get("flight_icao")
    return (operating, r.get("dep_time_utc"))


def fetch_all(api_key, filters, budget, save):
    """
    Paginate one AirLabs query until has_more is false.
    Each non-empty page is passed to save() immediately.
    Returns (records, info).
    """
    records = []
    total_items = None
    stop_reason = "max_pages"

    for page_no in range(MAX_PAGES):
        offset = page_no * PAGE_LIMIT
        payload = api_get(
            api_key, dict(filters, limit=PAGE_LIMIT, offset=offset), budget
        )

        req = payload.get("request") or {}
        batch = payload["response"]
        total_items = req.get("total_items", total_items)
        has_more = bool(req.get("has_more", False))

        if batch:
            save(payload, filters, page_no, offset)
            records.extend(batch)

        print(json.dumps({
            "event": "page", "filters": filters, "offset": offset,
            "returned": len(batch), "has_more": has_more,
            "total_items": total_items,
        }))

        if not has_more or not batch:
            stop_reason = "has_more_false" if not has_more else "empty_page"
            break

        time.sleep(0.3)

    return records, {
        "total_items": total_items,
        "fetched": len(records),
        "complete": total_items is None or len(records) >= total_items,
        "stop_reason": stop_reason,
    }


def collect(api_key, airport, direction, budget, save):
    """
    Get as many schedules as possible for one airport + direction.
    Returns an info dict for the run manifest.
    """
    base_filter = {DIRECTIONS[direction]: airport["iata"]}
    records, info = fetch_all(api_key, base_filter, budget, save)

    # Only airlines that OPERATE flights here are worth a query. Codeshare-only
    # airlines (e.g. QF, JL at GVA) return copies of flights we already get.
    seen = Counter(a for a in map(operating_airline, records) if a)
    info.update(split_by_airline=False, airlines_queried=[],
                airlines_still_capped=[], budget_exhausted=False,
                airlines_skipped=0)

    if SPLIT_BY_AIRLINE and not info["complete"]:
        info["split_by_airline"] = True

        # Merge airlines remembered from earlier runs (count them low so
        # airlines seen in *this* run go first).
        state_key = airline_state_key(airport, direction)
        known = get_json(state_key, {}).get("operating_airlines", {})
        priority = Counter({a: 0 for a in known})
        priority.update(seen)
        ordered = [a for a, _ in priority.most_common()][:MAX_AIRLINES_PER_QUERY]

        try:
            for airline in ordered:
                f = dict(base_filter, airline_iata=airline)
                a_records, a_info = fetch_all(api_key, f, budget, save)
                records.extend(a_records)
                info["airlines_queried"].append(airline)
                if not a_info["complete"]:
                    info["airlines_still_capped"].append(
                        f"{airline} {a_info['fetched']}/{a_info['total_items']}"
                    )
                for r in a_records:
                    a = operating_airline(r)
                    if a:
                        seen[a] += 1
        except BudgetExceeded as exc:
            info["budget_exhausted"] = exc.scope
            info["airlines_skipped"] = len(ordered) - len(info["airlines_queried"])
            if exc.scope == "run":
                put_json(state_key, {"operating_airlines": dict(known, **seen),
                                     "updated": datetime.now(timezone.utc).isoformat()})
                raise

        # Remember every airline ever seen here, with last-seen counts.
        known.update({a: n for a, n in seen.items()})
        put_json(state_key, {"operating_airlines": known,
                             "updated": datetime.now(timezone.utc).isoformat()})

    info["unique_rows"] = len({(r.get("flight_iata"), r.get("dep_time_utc")) for r in records})
    info["unique_operating_flights"] = len({flight_key(r) for r in records})

    # Complete = nothing was cut off. total_items counts codeshare rows
    # differently per filter, so comparing counts against it is unreliable.
    if info["split_by_airline"]:
        info["complete"] = (
            not info["airlines_still_capped"] and not info["budget_exhausted"]
        )
    return info


# --------------------------------------------------------------------------
# Handler
# --------------------------------------------------------------------------

def lambda_handler(event, context):
    event = event or {}
    api_key = os.environ["AIRLABS_API_KEY"]
    snapshot = datetime.now(timezone.utc)
    run_id = uuid.uuid4().hex[:8]
    budget = RequestBudget(int(event.get("max_requests", MAX_REQUESTS_PER_RUN)))

    # Optional manual test: {"airport": "FRA", "direction": "departures"}
    want_airport = event.get("airport")
    want_direction = event.get("direction")

    airports = [
        a for a in AIRPORTS
        if a["active"] and (not want_airport or a["iata"] == want_airport)
    ]
    directions = [d for d in DIRECTIONS if not want_direction or d == want_direction]
    if not airports or not directions:
        raise ValueError("No matching active airport/direction")

    queries, failures = [], []
    files = records = 0
    stop = False

    for airport in airports:
        for direction in directions:
            label = f"{airport['iata']}:{direction}"
            writer = BronzeWriter(airport, direction, snapshot, run_id)
            q_budget = budget.child(MAX_REQUESTS_PER_QUERY)
            try:
                info = collect(api_key, airport, direction, q_budget, writer)
                info["requests_used"] = q_budget.used
                queries.append(dict(info, query=label))
                print(json.dumps({"event": "query_done", "query": label, **info}))
            except BudgetExceeded as exc:
                failures.append(f"{label}: {exc}")
                stop = exc.scope == "run"  # query budget -> go on with next query
            except Exception as exc:
                failures.append(f"{label}: {type(exc).__name__}: {exc}")
            finally:
                files += writer.files
                records += writer.records
            if stop:
                break
        if stop:
            break

    incomplete = [
        f"{q['query']} capped={q['airlines_still_capped']} "
        f"skipped_airlines={q['airlines_skipped']}"
        for q in queries if not q["complete"]
    ]
    summary = {
        "run_id": run_id,
        "snapshot_time": snapshot.isoformat(),
        "page_limit": PAGE_LIMIT,
        "requests_used": budget.used,
        "files": files,
        "records": records,
        "queries": queries,
        "incomplete": incomplete,
        "failures": failures,
    }
    summary["manifest_key"] = (
        f"bronze/airlabs/_manifests/date={snapshot:%Y-%m-%d}/"
        f"{snapshot:%Y%m%dT%H%M%SZ}_{run_id}.json"
    )
    put_json(summary["manifest_key"], summary)
    print(json.dumps({"event": "run_done",
                      **{k: v for k, v in summary.items() if k != "queries"}}))

    if failures or (FAIL_ON_INCOMPLETE and incomplete):
        raise RuntimeError(
            f"AirLabs ingestion incomplete. failures={failures}; incomplete={incomplete}"
        )

    return {
        "status": "success" if not incomplete else "partial",
        "run_id": run_id,
        "requests": budget.used,
        "records": records,
        "files": files,
        "incomplete": incomplete,
    }