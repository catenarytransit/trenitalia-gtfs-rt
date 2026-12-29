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
    docker run --rm -p 8080:8080 trenitalia-gtfs-rt

## HTTP endpoints

- GET /gtfs-rt — full-dataset GTFS-RT 2.0 protobuf (TripUpdates).
- GET /platforms-v2 — Darwin-compatible JSON map from canonical trip ID to
  an array of {stop_id, sequence, platform} records. Current Italian service
  date is preferred; otherwise an active overnight instance is returned.
  Use ?start_date=YYYYMMDD for a specific date.
- GET /health — JSON readiness, static data availability, last upstream
  success and number of cached instances. Returns HTTP 503 until the service
  has static GTFS and a recent successful upstream response. The feed and
  platform endpoint likewise return 503 when unavailable.

    curl -o trip-updates.pb http://localhost:8080/gtfs-rt
    curl http://localhost:8080/platforms-v2
    curl http://localhost:8080/health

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
| REQUEST_SPACING_MS | 500 | Minimum spacing between request starts |
| CACHE_TTL_SECONDS | 900 | Stale observations and upstream health timeout |
| STATIC_REFRESH_SECONDS | 3600 | Static schedule refresh interval |

The client uses standard HTTP requests, validates TLS certificates, does not
require browser cookies and backs off on 403, 429 and 503. The request budgets
and spacing are conservative starting values, **not a guarantee of API
capacity**. Coordinate with the upstream provider before increasing volume.
National coverage and refresh latency depend on the number of active trains
and the permitted request rate.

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
- Platforms prefer effective over scheduled platform descriptions. Platform
  only data remains separate from trip updates. The service does not fabricate
  GPS positions, vehicle formations, or network-wide alerts.
- Cached observations expire; static reload invalidates old records so
  changed trip IDs or stop sequences are not served.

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
