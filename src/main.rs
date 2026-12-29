mod schedule;
mod viaggia;

use anyhow::{Context, Result, ensure};
use chrono::{Duration as ChronoDuration, Utc};
use chrono_tz::Europe::Rome;
use gtfs_realtime::{FeedHeader, FeedMessage, trip_descriptor::ScheduleRelationship};
use prost::Message;
use schedule::{Schedule, epoch, midnight_ms};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    env,
    path::PathBuf,
    sync::{Arc, RwLock},
    time::Duration,
};
use tokio::time::{Instant, sleep, sleep_until};
use viaggia::{Platform, Record, Train, TrainKey, TripInstance};
use warp::{Filter, http::StatusCode};

const GTFS: &str = "https://github.com/catenarytransit/pfaedled-gtfs-actions/releases/download/latest/trenitalia_gtfs.zip";
const API: &str = "https://www.viaggiatreno.it/infomobilita/resteasy/viaggiatreno/";
#[derive(Clone)]
struct Config {
    source: String,
    api: reqwest::Url,
    mapping: Option<PathBuf>,
    stations: Vec<String>,
    board_budget: usize,
    detail_budget: usize,
    interval: u64,
    request_spacing: Duration,
    ttl: i64,
    refresh: u64,
    port: u16,
}
fn setting<T: std::str::FromStr>(name: &str, default: T) -> Result<T> {
    match env::var(name) {
        Ok(value) => value.parse().map_err(|_| anyhow::anyhow!("invalid {name}")),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(e) => Err(e.into()),
    }
}
impl Config {
    fn load() -> Result<Self> {
        let mut api = env::var("VIAGGIATRENO_URL").unwrap_or_else(|_| API.into());
        if !api.ends_with('/') {
            api.push('/');
        }
        let api = reqwest::Url::parse(&api)?;
        ensure!(
            matches!(api.scheme(), "http" | "https") && api.host_str().is_some(),
            "API must use HTTP(S)"
        );
        let stations = env::var("STATIONS")
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| {
                schedule::station_code(s)
                    .filter(|v| v == s)
                    .context("invalid STATIONS station code")
            })
            .collect::<Result<Vec<_>>>()?;
        let c = Self {
            source: env::var("GTFS_SOURCE").unwrap_or_else(|_| GTFS.into()),
            api,
            mapping: env::var_os("STATION_MAP").map(PathBuf::from),
            stations,
            board_budget: setting("BOARD_STATIONS_PER_CYCLE", 20)?,
            detail_budget: setting("DETAIL_REQUESTS_PER_CYCLE", 100)?,
            interval: setting("POLL_SECONDS", 60)?,
            request_spacing: Duration::from_millis(setting("REQUEST_SPACING_MS", 500)?),
            ttl: setting("CACHE_TTL_SECONDS", 900)?,
            refresh: setting("STATIC_REFRESH_SECONDS", 3600)?,
            port: setting("PORT", 8080)?,
        };
        ensure!(
            c.interval > 0
                && c.ttl > 0
                && c.refresh > 0
                && !c.request_spacing.is_zero()
                && c.detail_budget > 0,
            "invalid zero/negative interval or detail budget"
        );
        Ok(c)
    }
}
#[derive(Default)]
struct State {
    ready: bool,
    last_success: Option<i64>,
    records: BTreeMap<TripInstance, Record>,
}
type Shared = Arc<RwLock<State>>;
struct Api {
    http: reqwest::Client,
    base: reqwest::Url,
    spacing: Duration,
    next: Instant,
}
impl Api {
    async fn get<T: serde::de::DeserializeOwned>(&mut self, parts: &[&str]) -> Result<Option<T>> {
        sleep_until(self.next).await;
        self.next = Instant::now() + self.spacing;
        let mut url = self.base.clone();
        {
            let mut path = url
                .path_segments_mut()
                .map_err(|_| anyhow::anyhow!("invalid API base"))?;
            path.pop_if_empty();
            for p in parts {
                path.push(p);
            }
        }
        let response = self
            .http
            .get(url)
            .header("Accept", "application/json")
            .send()
            .await?;
        let status = response.status();
        if status == reqwest::StatusCode::NO_CONTENT {
            return Ok(None);
        }
        if matches!(status.as_u16(), 429 | 403 | 503) {
            let wait = response
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(60)
                .clamp(60, 3600);
            self.next = Instant::now() + Duration::from_secs(wait);
        }
        Ok(Some(response.error_for_status()?.json().await?))
    }
}
async fn load_static(c: &Config, http: &reqwest::Client) -> Result<Schedule> {
    let bytes = if c.source.starts_with("http://") || c.source.starts_with("https://") {
        http.get(&c.source)
            .timeout(Duration::from_secs(180))
            .send()
            .await?
            .error_for_status()?
            .bytes()
            .await?
            .to_vec()
    } else {
        tokio::fs::read(&c.source).await?
    };
    let mapping = c.mapping.clone();
    tokio::task::spawn_blocking(move || Schedule::load(bytes, mapping.as_deref())).await?
}
fn active_record(r: &Record, now: i64, ttl: i64) -> bool {
    r.fetched >= now - ttl && r.end >= now - 3600
}
fn install(shared: &Shared, key: TripInstance, mut record: Record, ttl: i64) {
    let mut state = shared.write().unwrap();
    // Keep a fresh, detailed update when a less precise board observation arrives,
    // except that an explicit cancellation must override.
    let cancel = record
        .entity
        .as_ref()
        .and_then(|e| e.trip_update.as_ref())
        .is_some_and(|u| {
            u.trip.schedule_relationship == Some(ScheduleRelationship::Canceled as i32)
        });
    if state.records.get(&key).is_some_and(|old| {
        active_record(old, record.fetched, ttl) && old.detailed && !record.detailed && !cancel
    }) {
        return;
    }
    // Complementary arrival/departure boards may describe different stops.
    // Never let a platform-only board erase a fresh timed update.
    if !record.detailed && !cancel {
        if let Some(old) = state
            .records
            .get(&key)
            .filter(|old| active_record(old, record.fetched, ttl))
        {
            let old_canceled = old
                .entity
                .as_ref()
                .and_then(|e| e.trip_update.as_ref())
                .is_some_and(|u| {
                    u.trip.schedule_relationship == Some(ScheduleRelationship::Canceled as i32)
                });
            if !old_canceled {
                // Only merge recent observations; otherwise replace rather than
                // keeping a time prediction alive indefinitely.
                if old.fetched >= record.fetched - 120 {
                    if let Some(old_entity) = &old.entity {
                        if let Some(new) =
                            record.entity.as_mut().and_then(|e| e.trip_update.as_mut())
                        {
                            if let Some(previous) = &old_entity.trip_update {
                                let mut merged: BTreeMap<_, _> = previous
                                    .stop_time_update
                                    .iter()
                                    .cloned()
                                    .map(|u| (u.stop_sequence, u))
                                    .collect();
                                for u in new.stop_time_update.drain(..) {
                                    if let Some(prev) = merged.get_mut(&u.stop_sequence) {
                                        if u.arrival.is_some() {
                                            prev.arrival = u.arrival;
                                        }
                                        if u.departure.is_some() {
                                            prev.departure = u.departure;
                                        }
                                    } else {
                                        merged.insert(u.stop_sequence, u);
                                    }
                                }
                                new.stop_time_update = merged.into_values().collect();
                            }
                        } else if record.entity.is_none() {
                            record.entity = Some(old_entity.clone());
                        }
                    }
                    let mut platforms: BTreeMap<_, _> = old
                        .platforms
                        .iter()
                        .cloned()
                        .map(|p| (p.sequence, p))
                        .collect();
                    for p in record.platforms.drain(..) {
                        platforms.insert(p.sequence, p);
                    }
                    record.platforms = platforms.into_values().collect();
                    // Do not extend the merged record's TTL on every board poll.
                    record.fetched = old.fetched;
                }
            }
        }
    }
    if record.entity.is_some() || !record.platforms.is_empty() {
        state.records.insert(key, record);
    } else {
        state.records.remove(&key);
    }
}
fn scheduled_keys(schedule: &Schedule, now: i64) -> BTreeSet<TrainKey> {
    let day = Utc::now().with_timezone(&Rome).date_naive();
    let mut out = BTreeSet::new();
    for d in [
        day - ChronoDuration::days(1),
        day,
        day + ChronoDuration::days(1),
    ] {
        for t in &schedule.trips {
            let (Some(first), Some(last)) = (t.stops.first(), t.stops.last()) else {
                continue;
            };
            let (Some(start), Some(end)) = (first.dep.or(first.arr), last.arr.or(last.dep)) else {
                continue;
            };
            if !first.station.is_empty()
                && epoch(d, start) <= now + 1800
                && epoch(d, end) >= now - 3600
                && schedule.active(t, d)
            {
                out.insert(TrainKey {
                    origin: first.station.clone(),
                    number: t.number,
                    day: d,
                });
            }
        }
    }
    out
}
async fn poll(c: Config, shared: Shared, http: reqwest::Client) {
    let mut api = Api {
        http: http.clone(),
        base: c.api.clone(),
        spacing: c.request_spacing,
        next: Instant::now(),
    };
    let mut schedule: Option<Schedule> = None;
    let mut refreshed = None;
    let mut board_cursor = 0usize;
    let mut seen = HashMap::<TrainKey, i64>::new();
    let mut polled = HashMap::<TrainKey, i64>::new();
    loop {
        let cycle = Instant::now();
        if refreshed.is_none_or(|t: Instant| t.elapsed() >= Duration::from_secs(c.refresh)) {
            refreshed = Some(Instant::now());
            match load_static(&c, &http).await {
                Ok(s) => {
                    eprintln!("loaded {} static train trips", s.trips.len());
                    let mut state = shared.write().unwrap();
                    // Old records may refer to changed canonical stop sequences.
                    state.records.clear();
                    state.ready = true;
                    state.last_success = None;
                    drop(state);
                    schedule = Some(s);
                    polled.clear();
                    seen.clear();
                }
                Err(e) => {
                    eprintln!("static GTFS load failed: {e:#}");
                    if schedule.is_none() {
                        refreshed = None;
                    }
                }
            }
        }
        if let Some(s) = &schedule {
            let now = Utc::now().timestamp();
            let day = Utc::now().with_timezone(&Rome).date_naive();
            let stations = if c.stations.is_empty() {
                s.active_origins(day, now, 3600)
            } else {
                c.stations.clone()
            };
            let mut successes = 0;
            let mut matches = 0;
            let stamp = Utc::now()
                .with_timezone(&Rome)
                .format("%a %b %d %Y %H:%M:%S GMT%z")
                .to_string();
            for _ in 0..c.board_budget.min(stations.len()) {
                let station = &stations[board_cursor % stations.len()];
                board_cursor = board_cursor.wrapping_add(1);
                for arrivals in [false, true] {
                    let endpoint = if arrivals { "arrivi" } else { "partenze" };
                    match api.get::<Vec<Train>>(&[endpoint, station, &stamp]).await {
                        Ok(Some(rows)) => {
                            successes += 1;
                            for row in rows {
                                let Some(key) = row.key() else { continue };
                                if (key.day - day).num_days().abs() > 1 {
                                    continue;
                                }
                                seen.insert(key.clone(), Utc::now().timestamp());
                                if let Some((trip, stop)) =
                                    viaggia::match_board(s, &key, station, &row, arrivals)
                                {
                                    matches += 1;
                                    let record = viaggia::from_board(
                                        trip,
                                        stop,
                                        &key,
                                        &row,
                                        arrivals,
                                        Utc::now().timestamp(),
                                    );
                                    install(&shared, viaggia::instance(trip, &key), record, c.ttl);
                                }
                            }
                        }
                        Ok(None) => {}
                        Err(e) => eprintln!("board {endpoint}/{station}: {e}"),
                    }
                    if api.next > Instant::now() + c.request_spacing {
                        break;
                    }
                }
                if api.next > Instant::now() + c.request_spacing {
                    break;
                }
            }
            // Directly query scheduled services as well as trains discovered on boards.
            // Oldest-attempt-first fairness prevents a large timetable starving trains
            // later in the sorted station/number order.
            let now = Utc::now().timestamp();
            seen.retain(|_, v| *v >= now - 3600);
            let mut keys = scheduled_keys(s, now);
            keys.extend(seen.keys().cloned());
            polled.retain(|k, _| keys.contains(k));
            let mut jobs: Vec<_> = keys.into_iter().collect();
            jobs.sort_by_key(|k| (polled.get(k).copied().unwrap_or(0), k.clone()));
            for key in jobs.into_iter().take(c.detail_budget) {
                if api.next > Instant::now() + c.request_spacing {
                    break;
                }
                polled.insert(key.clone(), Utc::now().timestamp());
                match api
                    .get::<Train>(&[
                        "andamentoTreno",
                        &key.origin,
                        &key.number.to_string(),
                        &midnight_ms(key.day).to_string(),
                    ])
                    .await
                {
                    Ok(Some(row)) => {
                        successes += 1;
                        if row.accepts_key(&key) {
                            if let Some(trip) = viaggia::match_detail(s, &key, &row) {
                                matches += 1;
                                let r =
                                    viaggia::from_detail(trip, &key, &row, Utc::now().timestamp());
                                install(&shared, viaggia::instance(trip, &key), r, c.ttl);
                            }
                        }
                    }
                    Ok(None) => {} // unavailable, preserve any board fallback until TTL
                    Err(e) => eprintln!("detail {key:?}: {e}"),
                }
            }
            let mut state = shared.write().unwrap();
            let now = Utc::now().timestamp();
            if successes > 0 {
                state.last_success = Some(now);
            }
            state.records.retain(|_, r| active_record(r, now, c.ttl));
            eprintln!(
                "poll: {successes} responses, {matches} matched, {} cached",
                state.records.len()
            );
        }
        sleep_until(cycle + Duration::from_secs(c.interval)).await;
        // Even when a cycle overruns its target, yield before starting another.
        sleep(Duration::from_millis(10)).await;
    }
}
fn healthy(s: &State, now: i64, ttl: i64) -> bool {
    s.ready && s.last_success.is_some_and(|t| t >= now - ttl)
}
/// A full snapshot grouped by GTFS service date, then canonical trip ID.
type PlatformSnapshot<'a> = BTreeMap<String, BTreeMap<&'a str, &'a [Platform]>>;

fn platform_snapshot(
    state: &State,
    now: i64,
    ttl: i64,
    start_date: Option<chrono::NaiveDate>,
) -> PlatformSnapshot<'_> {
    let mut data = PlatformSnapshot::new();
    for (instance, record) in &state.records {
        if !active_record(record, now, ttl)
            || record.platforms.is_empty()
            || start_date.is_some_and(|date| date != instance.start_date)
        {
            continue;
        }
        data.entry(instance.start_date.format("%Y%m%d").to_string())
            .or_default()
            .insert(instance.trip_id.as_str(), record.platforms.as_slice());
    }
    data
}

#[derive(serde::Deserialize)]
struct PlatformQuery {
    start_date: Option<String>,
}

fn platforms_route(
    shared: Shared,
    ttl: i64,
) -> impl Filter<Extract = (impl warp::Reply,), Error = warp::Rejection> + Clone {
    warp::path("platforms")
        .and(warp::path::end())
        .and(warp::get())
        .and(warp::query::<PlatformQuery>())
        .map(move |query: PlatformQuery| {
            let start_date = match query.start_date.as_deref() {
                None => None,
                Some(value) => {
                    let parsed = (value.len() == 8 && value.bytes().all(|b| b.is_ascii_digit()))
                        .then(|| schedule::date(value))
                        .flatten();
                    let Some(date) = parsed else {
                        return warp::reply::with_status(
                            warp::reply::json(&"invalid start_date (expected YYYYMMDD)"),
                            StatusCode::BAD_REQUEST,
                        );
                    };
                    Some(date)
                }
            };
            let state = shared.read().unwrap();
            let now = Utc::now().timestamp();
            if !healthy(&state, now, ttl) {
                return warp::reply::with_status(
                    warp::reply::json(&PlatformSnapshot::new()),
                    StatusCode::SERVICE_UNAVAILABLE,
                );
            }
            warp::reply::with_status(
                warp::reply::json(&platform_snapshot(&state, now, ttl, start_date)),
                StatusCode::OK,
            )
        })
}

#[tokio::main]
async fn main() -> Result<()> {
    let c = Config::load()?;
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .user_agent("Catenary-Trenitalia-GTFS-RT/0.1")
        .build()?;
    if env::args().nth(1).as_deref() == Some("--check-static") {
        let s = load_static(&c, &http).await?;
        let mapped = s
            .trips
            .iter()
            .filter(|t| t.stops.first().is_some_and(|stop| !stop.station.is_empty()))
            .count();
        let stops = s.trips.iter().flat_map(|t| t.stops.iter()).count();
        let mapped_stops = s
            .trips
            .iter()
            .flat_map(|t| t.stops.iter())
            .filter(|stop| !stop.station.is_empty())
            .count();
        println!(
            "{}",
            serde_json::json!({"rail_trips":s.trips.len(),"mapped_origins":mapped,"stop_times":stops,"mapped_stop_times":mapped_stops})
        );
        ensure!(mapped > 0, "no mapped train origins");
        return Ok(());
    }
    let state = Shared::default();
    tokio::spawn(poll(c.clone(), state.clone(), http));
    let ttl = c.ttl;
    let st = state.clone();
    let realtime = warp::path("gtfs-rt")
        .and(warp::path::end())
        .and(warp::get())
        .map(move || {
            let state = st.read().unwrap();
            let now = Utc::now().timestamp();
            if !healthy(&state, now, ttl) {
                return warp::reply::with_status(
                    warp::reply::with_header(
                        Vec::<u8>::new(),
                        "content-type",
                        "application/x-protobuf",
                    ),
                    StatusCode::SERVICE_UNAVAILABLE,
                );
            }
            let feed = FeedMessage {
                header: FeedHeader {
                    gtfs_realtime_version: "2.0".into(),
                    timestamp: Some(now as u64),
                    ..Default::default()
                },
                entity: state
                    .records
                    .values()
                    .filter(|r| active_record(r, now, ttl))
                    .filter_map(|r| r.entity.clone())
                    .collect(),
            };
            warp::reply::with_status(
                warp::reply::with_header(
                    feed.encode_to_vec(),
                    "content-type",
                    "application/x-protobuf",
                ),
                StatusCode::OK,
            )
        });
    let platforms = platforms_route(state.clone(), ttl);
    let st = state.clone();
    let health=warp::path("health").and(warp::path::end()).and(warp::get()).map(move||{
        let state=state.read().unwrap(); let now=Utc::now().timestamp(); let ok=healthy(&state,now,ttl);
        warp::reply::with_status(warp::reply::json(&serde_json::json!({"ready":ok,"static_loaded":state.ready,"last_success":state.last_success,"cached_instances":state.records.values().filter(|r|active_record(r,now,ttl)).count()})),if ok{StatusCode::OK}else{StatusCode::SERVICE_UNAVAILABLE})
    });
    eprintln!("listening on port {}", c.port);
    warp::serve(realtime.or(platforms).or(health))
        .run(([0, 0, 0, 0], c.port))
        .await;
    Ok(())
}

#[cfg(test)]
mod platform_tests {
    use super::*;
    use chrono::NaiveDate;
    use serde_json::{Value, json};

    const TTL: i64 = 900;

    fn day(value: &str) -> NaiveDate {
        schedule::date(value).unwrap()
    }

    fn observed(
        trip_id: &str,
        start_date: &str,
        platform: &str,
        now: i64,
    ) -> (TripInstance, Record) {
        (
            TripInstance {
                trip_id: trip_id.into(),
                start_date: day(start_date),
            },
            Record {
                entity: None, // Platform-only observations must survive.
                platforms: vec![Platform {
                    stop_id: "Roma".into(),
                    sequence: 2,
                    scheduled_platform: Some("1".into()),
                    effective_platform: Some(platform.into()),
                }],
                fetched: now,
                end: now + 3600,
                detailed: false,
            },
        )
    }

    #[test]
    fn overnight_trip_instances_are_distinct_and_use_origin_service_date() {
        let trip = schedule::Trip {
            id: "ICN@799".into(),
            service: "daily".into(),
            number: 799,
            stops: vec![
                schedule::Stop {
                    id: "Torino".into(),
                    station: "S00219".into(),
                    sequence: 1,
                    arr: None,
                    dep: Some(23 * 3600),
                },
                schedule::Stop {
                    id: "Roma".into(),
                    station: "S08406".into(),
                    sequence: 2,
                    arr: Some(29 * 3600),
                    dep: Some(29 * 3600 + 60),
                },
            ],
        };
        let previous = TrainKey {
            origin: "S00219".into(),
            number: 799,
            day: day("20261228"),
        };
        let current = TrainKey {
            day: day("20261229"),
            ..previous.clone()
        };
        let now = epoch(previous.day, 29 * 3600);
        let shared = Shared::default();
        for (key, platform) in [(&previous, "4"), (&current, "9")] {
            let row = Train {
                dep_platform: Some(platform.into()),
                scheduled_dep_platform: Some("1".into()),
                ..Default::default()
            };
            let record = viaggia::from_board(&trip, &trip.stops[1], key, &row, false, now);
            assert!(record.entity.is_none());
            install(&shared, viaggia::instance(&trip, key), record, TTL);
        }
        let state = shared.read().unwrap();
        let data = serde_json::to_value(platform_snapshot(&state, now, TTL, None)).unwrap();
        assert_eq!(
            data,
            json!({
                "20261228": {"ICN@799": [{"stop_id": "Roma", "sequence": 2, "scheduled_platform": "1", "effective_platform": "4"}]},
                "20261229": {"ICN@799": [{"stop_id": "Roma", "sequence": 2, "scheduled_platform": "1", "effective_platform": "9"}]}
            })
        );
        drop(state);

        // A cancellation for one service day must not remove the other day's platforms.
        let canceled = Train {
            measure: Some(1),
            ..Default::default()
        };
        let record = viaggia::from_detail(&trip, &previous, &canceled, now);
        install(&shared, viaggia::instance(&trip, &previous), record, TTL);
        let state = shared.read().unwrap();
        let data = serde_json::to_value(platform_snapshot(&state, now, TTL, None)).unwrap();
        assert_eq!(
            data,
            json!({"20261229": {"ICN@799": [{"stop_id": "Roma", "sequence": 2, "scheduled_platform": "1", "effective_platform": "9"}]}})
        );
    }

    #[tokio::test]
    async fn platform_http_contract() {
        let now = Utc::now().timestamp();
        let shared = Shared::default();
        {
            let mut state = shared.write().unwrap();
            state.ready = true;
            state.last_success = Some(now);
            for (id, date, platform) in [
                ("night", "20261228", "4"),
                ("night", "20261229", "9"),
                ("night", "20261230", "2"),
            ] {
                let (key, record) = observed(id, date, platform, now);
                state.records.insert(key, record);
            }
            let (key, mut stale) = observed("stale", "20261228", "7", now);
            stale.fetched = now - TTL - 1;
            state.records.insert(key, stale);
            let (key, mut ended) = observed("ended", "20261228", "8", now);
            ended.end = now - 3601;
            state.records.insert(key, ended);
            let (key, mut empty) = observed("empty", "20261228", "1", now);
            empty.platforms.clear();
            state.records.insert(key, empty);
        }
        let route = platforms_route(shared.clone(), TTL);
        let response = warp::test::request().path("/platforms").reply(&route).await;
        assert_eq!(response.status(), StatusCode::OK);
        let data: Value = serde_json::from_slice(response.body()).unwrap();
        assert_eq!(
            data,
            json!({
                "20261228": {"night": [{"stop_id":"Roma","sequence":2,"scheduled_platform": "1", "effective_platform": "4"}]},
                "20261229": {"night": [{"stop_id":"Roma","sequence":2,"scheduled_platform": "1", "effective_platform": "9"}]},
                "20261230": {"night": [{"stop_id":"Roma","sequence":2,"scheduled_platform": "1", "effective_platform": "2"}]}
            })
        );

        let response = warp::test::request()
            .path("/platforms?start_date=20261229")
            .reply(&route)
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            serde_json::from_slice::<Value>(response.body()).unwrap(),
            json!({"20261229": {"night": [{"stop_id":"Roma","sequence":2,"scheduled_platform": "1", "effective_platform": "9"}]}})
        );
        let response = warp::test::request()
            .path("/platforms?start_date=20270101")
            .reply(&route)
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            serde_json::from_slice::<Value>(response.body()).unwrap(),
            json!({})
        );

        for path in [
            "/platforms?start_date=20260230",
            "/platforms?start_date=2026-12-29",
            "/platforms?start_date=",
            "/platforms?start_date=2026129",
        ] {
            assert_eq!(
                warp::test::request()
                    .path(path)
                    .reply(&route)
                    .await
                    .status(),
                StatusCode::BAD_REQUEST
            );
        }
        assert_eq!(
            warp::test::request()
                .path("/platforms-v2")
                .reply(&route)
                .await
                .status(),
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            warp::test::request()
                .path("/platforms/extra")
                .reply(&route)
                .await
                .status(),
            StatusCode::NOT_FOUND
        );

        shared.write().unwrap().last_success = Some(now - TTL - 1);
        let response = warp::test::request().path("/platforms").reply(&route).await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            serde_json::from_slice::<Value>(response.body()).unwrap(),
            json!({})
        );
    }
}
