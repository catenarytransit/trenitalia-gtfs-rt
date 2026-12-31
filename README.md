# Trenitalia GTFS Realtime

A Rust service that converts Viaggiatreno data into GTFS Realtime, following
Catenary's Darwin service architecture: a background schedule loader and
realtime poller, an in-memory dated trip cache, and a lightweight HTTP server.

## Run

Requires stable Rust (edition 2024), the Protocol Buffers compiler (protoc),
a working Viaggiatreno connection and
the Catenary Trenitalia static GTFS. The default static source is the same
NeTEx-derived schedule published by
[pfaedled-gtfs-actions](https://github.com/catenarytransit/pfaedled-gtfs-actions/releases/tag/latest).
Nested ZIP directories are supported.

    cargo run --release

Or:

    docker build -t trenitalia-gtfs-rt .
    docker run --rm -p 8080:8080 -v trenitalia-cache:/var/cache/trenitalia trenitalia-gtfs-rt

## HTTP endpoints

- GET /gtfs-rt — full-dataset GTFS-RT 2.0 protobuf (TripUpdates).
- GET /platforms — JSON snapshot keyed by GTFS service date (YYYYMMDD),
  then canonical GTFS trip ID, then an array of stop platform records.
  Returns all active dated instances by default; use
  ?start_date=YYYYMMDD to restrict the snapshot to one service date.
- GET /health — JSON readiness, static data availability, last upstream
  success and number of cached instances. Returns HTTP 503 until the service
  has static GTFS and a recent successful upstream response. The feed and
  platform endpoint likewise return 503 when unavailable.

    curl -o trip-updates.pb http://localhost:8080/gtfs-rt
    curl http://localhost:8080/platforms
    curl "http://localhost:8080/platforms?start_date=20261228"
    curl http://localhost:8080/health

### Platform snapshot format

```json
{
  "20261228": {
    "example_trip": [
      {"stop_id": "S08406", "sequence": 2, "scheduled_platform": "4", "effective_platform": null}
    ]
  },
  "20261229": {
    "example_trip": [
      {"stop_id": "S08406", "sequence": 2, "scheduled_platform": "4", "effective_platform": "9"}
    ]
  }
}
```

Each platform record includes:
- `scheduled_platform`: the programmed assignment reported by Viaggiatreno, or
  `null` if unavailable.
- `effective_platform`: the actual/effective assignment reported by Viaggiatreno,
  or `null` if unavailable.

Consumers should display the effective assignment when available, otherwise the
scheduled assignment. The legacy `platform` field is no longer returned.

A confirmed change is represented by two non-null, unequal assignments; a
missing effective value does not establish that the platform is unchanged.
For example, scheduled "4" and effective "9" communicate a change from
platform 4 to platform 9. Both values correspond to the same arrival or
departure event, never a comparison between different events. The detail
feed prefers effective departure, effective arrival, scheduled departure,
then scheduled arrival. A board uses the corresponding arrival or departure
pair. These are the upstream-reported assignments, not a history of successive
effective platforms. Blank or placeholder values are treated as unknown.

The service date is the originating scheduled GTFS service day in Europe/Rome
and matches GTFS-RT `TripDescriptor.start_date`; it is not the calendar date
of an individual stop or the date of the HTTP request. An overnight trip
calling at a stop after midnight retains its original service date. The same
canonical trip ID can be present on multiple dates simultaneously.

Consumers should look up `snapshot[start_date][trip_id]`, then select a record
by GTFS `stop_sequence` (published as `sequence`; `stop_id` is the canonical
GTFS stop ID). Platform-only observations are included even when there is no
corresponding GTFS-RT entity. Missing, expired, or canceled observations are
not included; a missing date/trip/stop does not imply a platform assignment.
The response is a full snapshot of currently cached observations, not a
historical archive or a complete static timetable.

Filtering with `?start_date=YYYYMMDD` retains the same nested format. A valid
date with no observations returns HTTP 200 and `{}`; an invalid date
returns HTTP 400. An unavailable feed returns HTTP 503 and `{}`.

**Breaking change:** `/platforms-v2` has been removed. Update consumers to
request `/platforms` and supply the trip's actual service date when looking up
platforms. No current-day preference or date fallback is applied.

## Configuration

| Environment variable | Default | Meaning |
|---|---|---|
| PORT | 8080 | HTTP listen port |
| GTFS_SOURCE | Catenary release trenitalia_gtfs.zip | URL or local ZIP path |
| VIAGGIATRENO_URL | https://www.viaggiatreno.it/infomobilita/resteasy/viaggiatreno/ | API base; may be overridden with the documented HTTP URL if HTTPS is unavailable |
| STATION_MAP | unset | Optional local CSV with stop_id,station_code columns; overrides inferred station mappings |
| STATIONS | automatic | Comma-separated Viaggiatreno station codes to poll for arrival/departure boards; direct scheduled train lookup still runs |
| BOARD_STATIONS_PER_CYCLE | 20 | Rotating budget; two requests per station |
| DETAIL_REQUESTS_PER_CYCLE | 100 | Max train-detail requests per cycle |
| POLL_SECONDS | 60 | Minimum time between cycle starts |
| REQUEST_SPACING_MS | 500 | Globally enforced minimum spacing between upstream request starts |
| REQUEST_CONCURRENCY | 8 | Maximum in-flight upstream requests (1–128) |
| CACHE_DIR | ./cache | Persistent cache directory (Docker: /var/cache/trenitalia) |
| CACHE_TTL_SECONDS | 900 | Stale observations and upstream health timeout |
| STATIC_REFRESH_SECONDS | 3600 | Static schedule refresh interval |

The client uses standard HTTP requests, validates TLS certificates, does not
require browser cookies and backs off on 403, 429 and 503. The request budgets
and spacing are conservative starting values, **not a guarantee of API
capacity**. Coordinate with the upstream provider before increasing volume.
National coverage and refresh latency depend on the number of active trains
and the permitted request rate. Concurrent requests overlap network latency;
they do not multiply the global request rate (2 starts/second by default).
All workers share backoff for 403, 429 and 503, and deferred requests do not
count as attempts in scheduling fairness.

### Polling and persistence

An hourly-bucket index of trip intervals and a sorted station-call index are
built on schedule replacement or Rome service-day rollover. Each cycle only
examines nearby buckets and a binary-searched station-call time window.
The index spans yesterday and earlier overnight services (up to 72-hour
GTFS times), today and tomorrow, respecting calendar exceptions. Trains are
selected within the existing -60/+30 minute trip window, stations within
±60 minutes of scheduled calls. Recently discovered board trains are included
in the detail queue even when outside the scheduled active window.

Station and train budgets favor the least recently attempted entries; the
worker pool refills as requests complete. The existing budgets and rate are
unchanged by default. The poll log includes candidate counts and cycle time.

The cache directory contains a validated static GTFS ZIP and a versioned
realtime checkpoint containing dated trip IDs, protobuf entities, platform
observations and original freshness timestamps. Writes use temporary files,
fsync and atomic rename. Startup can reuse the last schedule when upstream is
unavailable; realtime records are restored only if they match the schedule
and are still within the configured TTL. Expired records and timestamps are
never renewed by a restart. Cache failures are logged and do not prevent
normal in-memory operation. Static refresh runs in the background once a
usable schedule exists; an identical ZIP and station map do not clear the
realtime cache.

Use a persistent volume with a writable directory owned by UID 65534 for
Docker. Use a separate cache directory per service process. The cache is a
checkpoint, not a historical archive; one completed polling cycle may be lost
on an abrupt shutdown.

## Matching and data quality

- Station codes derive from explicit GTFS stop_code/stop_id, the known
  Trenitalia NeTEx railTRENITALIA:8300xxxxx and otherTRENITALIA:8300xxxxx
  identifier conventions (verified against station identifiers in the actual
  public GTFS release; only used for rail trips), parent station IDs, or the
  optional station map. Unknown mappings are not guessed by name.
- Train numbers derive from a single numeric token in trip_short_name.
  Trips on non-rail routes and ambiguous matches are excluded.
- The Viaggiatreno identity is (origin station, train number, Rome service
  date). Both normal and overnight dates are considered. Calendar exceptions
  override weekly schedules. GTFS times beyond 24:00 are preserved.
- Board requests (partenze and arrivi) discover trains and provide fallback
  updates; andamentoTreno requests are deduplicated and polled oldest-first.
  Matching uses origin, calendar and scheduled stop times (90-second tolerance);
  a unique canonical static trip ID is required. Entity IDs include the date.
- Actual times take precedence. A recent reported train delay is used for
  future stop predictions, never treated as an actual past arrival. Null delay
  is not zero. Full cancellations and skipped scheduled stops are explicit
  GTFS-RT relationships; unknown trips and unscheduled calls are omitted.
- Platforms preserve both scheduled and effective platform descriptions. Platform
  only data remains separate from trip updates. The service does not fabricate
  GPS positions, vehicle formations, or network-wide alerts.
- Cached observations expire; a changed static schedule invalidates old records
  so changed trip IDs or stop sequences are not served.

The upstream API is undocumented officially; see the community
[Viaggiatreno reference](https://github.com/MarcoBuster/railway-opendata/blob/master/docs/VIAGGIATRENO.md).
The NeTEx-to-GTFS converter's exact station mapping and train-number
coverage must be validated against the live release before production rollout.
The test fixture includes a reduced station-board example with an overnight ICN
and a negative/null delay; unit tests use a synthetic GTFS ZIP.

    cargo test --all-targets

To validate the currently published static release without sending any
Viaggiatreno requests and display station mapping coverage:

    cargo run --release -- --check-static
