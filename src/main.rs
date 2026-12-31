mod cache;
mod schedule;
mod viaggia;

use anyhow::{Context, Result, ensure};
use chrono::Utc;
use chrono_tz::Europe::Rome;
use gtfs_realtime::{FeedHeader, FeedMessage, trip_descriptor::ScheduleRelationship};
use prost::Message;
use schedule::{ActiveIndex, Schedule, midnight_ms};
use std::{
    collections::{BTreeMap, HashMap},
    env,
    path::PathBuf,
    sync::{Arc, RwLock},
    time::Duration,
};
use tokio::{sync::Mutex, task::JoinSet, time::{Instant, sleep, sleep_until}};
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
    concurrency: usize,
    cache_dir: PathBuf,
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
            concurrency: setting("REQUEST_CONCURRENCY", 8)?,
            cache_dir: env::var_os("CACHE_DIR").map(PathBuf::from).unwrap_or_else(|| PathBuf::from("./cache")),
        };
        ensure!(
            c.interval > 0
                && c.ttl > 0
                && c.refresh > 0
                && !c.request_spacing.is_zero()
                && c.detail_budget > 0
                && (1..=128).contains(&c.concurrency),
            "invalid interval, detail budget or concurrency (must be 1..=128)"
        );
        Ok(c)
    }
}
#[derive(Clone, Default)]
struct State {
    ready: bool,
    last_success: Option<i64>,
    records: BTreeMap<TripInstance, Record>,
}
type Shared = Arc<RwLock<State>>;
#[derive(Clone)]
struct Api {
    http: reqwest::Client,
    base: reqwest::Url,
    spacing: Duration,
    gate: Arc<Mutex<RateGate>>,
}
struct RateGate {
    next: Instant,
    blocked_until: Instant,
}
impl Api {
    // None means the request was deferred by global backoff, not attempted.
    async fn get<T: serde::de::DeserializeOwned>(&self, parts: &[&str]) -> Option<Result<Option<T>>> {
        loop {
            let mut gate = self.gate.lock().await;
            let now = Instant::now();
            if now < gate.blocked_until {
                return None;
            }
            if now >= gate.next {
                gate.next = now + self.spacing;
                break;
            }
            let next = gate.next;
            drop(gate);
            sleep_until(next).await;
        }
        Some(self.request(parts).await)
    }

    async fn request<T: serde::de::DeserializeOwned>(&self, parts: &[&str]) -> Result<Option<T>> {
        let mut url = self.base.clone();
        {
            let mut path = url.path_segments_mut()
                .map_err(|_| anyhow::anyhow!("invalid API base"))?;
            path.pop_if_empty();
            for p in parts { path.push(p); }
        }
        let response = self.http.get(url).header("Accept", "application/json").send().await?;
        let status = response.status();
        if status == reqwest::StatusCode::NO_CONTENT { return Ok(None); }
        if matches!(status.as_u16(), 429 | 403 | 503) {
            let wait = response.headers().get("retry-after")
                .and_then(|v| v.to_str().ok()).and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(60).clamp(60, 3600);
            let mut gate = self.gate.lock().await;
            gate.blocked_until = gate.blocked_until.max(Instant::now() + Duration::from_secs(wait));
        }
        Ok(Some(response.error_for_status()?.json().await?))
    }
}

async fn fetch_static(c: &Config, http: &reqwest::Client) -> Result<Vec<u8>> {
    if c.source.starts_with("http://") || c.source.starts_with("https://") {
        Ok(http.get(&c.source).timeout(Duration::from_secs(180)).send().await?
            .error_for_status()?.bytes().await?.to_vec())
    } else {
        Ok(tokio::fs::read(&c.source).await?)
    }
}

async fn parse_static(c: &Config, bytes: Vec<u8>, current: Option<&str>)
    -> Result<(Option<Schedule>, String, Vec<u8>)> {
    let mapping = c.mapping.clone();
    let current = current.map(str::to_owned);
    tokio::task::spawn_blocking(move || {
        let mapping_bytes = mapping.as_deref().map(std::fs::read).transpose()?.unwrap_or_default();
        let identity = cache::fingerprint(&[&bytes, &mapping_bytes]);
        let schedule = if current.as_deref() == Some(&identity) {
            None
        } else {
            Some(Schedule::load(bytes.clone(), mapping.as_ref().map(|_| mapping_bytes.as_slice()))?)
        };
        Ok((schedule, identity, bytes))
    }).await?
}

async fn load_static(c: &Config, http: &reqwest::Client) -> Result<Schedule> {
    let (schedule, _, _) = parse_static(c, fetch_static(c, http).await?, None).await?;
    schedule.context("missing static schedule")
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
async fn poll(c: Config, shared: Shared, http: reqwest::Client) {
    let api = Api {
        http: http.clone(), base: c.api.clone(), spacing: c.request_spacing,
        gate: Arc::new(Mutex::new(RateGate { next: Instant::now(), blocked_until: Instant::now() })),
    };
    let disk = cache::Cache::new(&c.cache_dir, &c.source, c.mapping.as_deref(), c.api.as_str());
    let mut schedule: Option<Schedule> = None;
    let mut identity: Option<String> = None;
    let mut index: Option<ActiveIndex> = None;
    let mut refreshed = None;
    let mut board_polled = HashMap::<String, i64>::new();
    let mut seen = HashMap::<TrainKey, i64>::new();
    let mut polled = HashMap::<TrainKey, i64>::new();

    // Restore the last validated static ZIP and only matching, unexpired records.
    if let Ok(bytes) = tokio::fs::read(disk.static_path()).await {
        match parse_static(&c, bytes, None).await {
            Ok((Some(s), id, _)) => {
                let disk_copy = disk.clone();
                let id_copy = id.clone();
                let ttl = c.ttl;
                let restored = tokio::task::spawn_blocking(move ||
                    disk_copy.restore(&id_copy, Utc::now().timestamp(), ttl)).await;
                match restored {
                    Ok(Ok(state)) => *shared.write().unwrap() = state,
                    other => {
                        eprintln!("ignoring unavailable/incompatible realtime checkpoint: {}", match other {
                            Ok(Err(e)) => e.to_string(), Err(e) => e.to_string(), _ => unreachable!(),
                        });
                        shared.write().unwrap().ready = true;
                    }
                }
                eprintln!("restored {} static train trips from disk", s.trips.len());
                schedule = Some(s);
                identity = Some(id);
                // Poll immediately; refresh in the background if the cached ZIP is old.
                if let Ok(meta) = tokio::fs::metadata(disk.static_path()).await {
                    if let Ok(age) = meta.modified().and_then(|t| t.elapsed().map_err(std::io::Error::other)) {
                        if age < Duration::from_secs(c.refresh) {
                            refreshed = Instant::now().checked_sub(age);
                        }
                    }
                }
            }
            Ok(_) => {}
            Err(e) => eprintln!("ignoring invalid static disk cache: {e:#}"),
        }
    }
    let mut refresh_task: Option<tokio::task::JoinHandle<Result<(Option<Schedule>, String, Vec<u8>)>>> = None;
    loop {
        let cycle = Instant::now();
        // Refresh in the background when a usable schedule already exists, so
        // an upstream static download never stalls realtime polling.
        if refresh_task.is_none() && refreshed.is_none_or(|t: Instant| t.elapsed() >= Duration::from_secs(c.refresh)) {
            refreshed = Some(Instant::now());
            let (config, client, old) = (c.clone(), http.clone(), identity.clone());
            refresh_task = Some(tokio::spawn(async move {
                let bytes = fetch_static(&config, &client).await?;
                parse_static(&config, bytes, old.as_deref()).await
            }));
        }
        if refresh_task.as_ref().is_some_and(|task| task.is_finished()) || schedule.is_none() {
            if let Some(task) = refresh_task.take() {
                match task.await {
                    Ok(Ok((replacement, id, bytes))) => {
                        let changed = replacement.is_some();
                        if let Some(s) = replacement {
                            eprintln!("loaded {} static train trips", s.trips.len());
                            *shared.write().unwrap() = State { ready: true, ..Default::default() };
                            schedule = Some(s);
                            identity = Some(id);
                            index = None;
                            polled.clear();
                            seen.clear();
                            board_polled.clear();
                        }
                        // Only publish a ZIP after validating its schedule.
                        let path = disk.static_path();
                        match tokio::task::spawn_blocking(move || {
                            if !changed && std::fs::File::open(&path).and_then(|f| f.set_modified(std::time::SystemTime::now())).is_ok() {
                                Ok(())
                            } else { cache::atomic_write(&path, &bytes) }
                        }).await {
                            Ok(Ok(())) => {}
                            Ok(Err(e)) => eprintln!("static cache write failed: {e:#}"),
                            Err(e) => eprintln!("static cache task failed: {e}"),
                        }
                    }
                    Ok(Err(e)) => {
                        eprintln!("static GTFS load failed: {e:#}");
                        if schedule.is_none() { refreshed = None; }
                    }
                    Err(e) => {
                        eprintln!("static refresh task failed: {e}");
                        if schedule.is_none() { refreshed = None; }
                    }
                }
            }
        }
        if let Some(s) = &schedule {
            let now = Utc::now().timestamp();
            let day = Utc::now().with_timezone(&Rome).date_naive();
            if index.as_ref().is_none_or(|i| i.day != day) {
                index = Some(ActiveIndex::build(s, day));
            }
            let active = index.as_ref().unwrap();
            let mut stations: Vec<String> = if c.stations.is_empty() {
                active.stations(now).into_iter().collect()
            } else { c.stations.clone() };
            stations.sort_unstable();
            stations.dedup();
            board_polled.retain(|_, t| *t >= now - 86400);
            stations.sort_by_key(|s| (board_polled.get(s).copied().unwrap_or(0), s.clone()));
            let station_count = stations.len();
            let mut successes = 0;
            let mut matches = 0;
            let stamp = Utc::now().with_timezone(&Rome)
                .format("%a %b %d %Y %H:%M:%S GMT%z").to_string();
            let mut boards = stations.into_iter().take(c.board_budget)
                .flat_map(|s| [(s.clone(), false), (s, true)]);
            let mut tasks = JoinSet::new();
            // Refill a bounded worker pool as each request finishes; no batch
            // head-of-line blocking. Both phases share one global rate gate.
            loop {
                while tasks.len() < c.concurrency {
                    let Some((station, arrivals)) = boards.next() else { break };
                    let (api, stamp) = (api.clone(), stamp.clone());
                    tasks.spawn(async move {
                        let endpoint = if arrivals { "arrivi" } else { "partenze" };
                        let response = api.get::<Vec<Train>>(&[endpoint, &station, &stamp]).await;
                        (station, arrivals, response)
                    });
                }
                let Some(result) = tasks.join_next().await else { break };
                let Ok((station, arrivals, Some(response))) = result else { continue };
                board_polled.insert(station.clone(), Utc::now().timestamp());
                match response {
                    Ok(Some(rows)) => {
                        successes += 1;
                        shared.write().unwrap().last_success = Some(Utc::now().timestamp());
                        for row in rows {
                            let Some(key) = row.key() else { continue };
                            if !(-3..=1).contains(&(key.day - day).num_days()) { continue; }
                            seen.insert(key.clone(), Utc::now().timestamp());
                            if let Some((trip, stop)) = viaggia::match_board(s, &key, &station, &row, arrivals) {
                                matches += 1;
                                let record = viaggia::from_board(trip, stop, &key, &row, arrivals, Utc::now().timestamp());
                                install(&shared, viaggia::instance(trip, &key), record, c.ttl);
                            }
                        }
                    }
                    Ok(None) => {}
                    Err(e) => eprintln!("board {station} arrivals={arrivals}: {e}"),
                }
            }
            let now = Utc::now().timestamp();
            seen.retain(|_, v| *v >= now - 3600);
            let mut keys = active.train_keys(now);
            keys.extend(seen.keys().cloned());
            polled.retain(|k, _| keys.contains(k));
            let candidate_count = keys.len();
            let mut jobs: Vec<_> = keys.into_iter().collect();
            jobs.sort_by_key(|k| (polled.get(k).copied().unwrap_or(0), k.clone()));
            let mut jobs = jobs.into_iter().take(c.detail_budget);
            let mut tasks = JoinSet::new();
            loop {
                while tasks.len() < c.concurrency {
                    let Some(key) = jobs.next() else { break };
                    let api = api.clone();
                    tasks.spawn(async move {
                        let result = api.get::<Train>(&[
                            "andamentoTreno", &key.origin, &key.number.to_string(),
                            &midnight_ms(key.day).to_string(),
                        ]).await;
                        (key, result)
                    });
                }
                let Some(result) = tasks.join_next().await else { break };
                let Ok((key, Some(response))) = result else { continue };
                polled.insert(key.clone(), Utc::now().timestamp());
                match response {
                    Ok(Some(row)) => {
                        successes += 1;
                        shared.write().unwrap().last_success = Some(Utc::now().timestamp());
                        if row.accepts_key(&key) {
                            if let Some(trip) = viaggia::match_detail(s, &key, &row) {
                                matches += 1;
                                let record = viaggia::from_detail(trip, &key, &row, Utc::now().timestamp());
                                install(&shared, viaggia::instance(trip, &key), record, c.ttl);
                            }
                        }
                    }
                    Ok(None) => {}
                    Err(e) => eprintln!("detail {key:?}: {e}"),
                }
            }
            let now = Utc::now().timestamp();
            let snapshot = {
                let mut state = shared.write().unwrap();
                state.records.retain(|_, r| active_record(r, now, c.ttl));
                eprintln!("poll: {successes} responses, {matches} matched, {} cached, {candidate_count} eligible trains, {station_count} eligible stations, {:.1}s elapsed",
                    state.records.len(), cycle.elapsed().as_secs_f64());
                state.clone()
            };
            if let Some(id) = identity.clone() {
                let disk = disk.clone();
                let ttl = c.ttl;
                match tokio::task::spawn_blocking(move || disk.save(id, snapshot, now, ttl)).await {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => eprintln!("realtime checkpoint failed: {e:#}"),
                    Err(e) => eprintln!("realtime checkpoint task failed: {e}"),
                }
            }
        }
        sleep_until(cycle + Duration::from_secs(c.interval)).await;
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
mod polling_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn concurrent_requests_share_rate_gate_and_backoff() {
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let slow = {
            let (active, peak) = (active.clone(), peak.clone());
            warp::path("slow").and_then(move || {
                let (active, peak) = (active.clone(), peak.clone());
                async move {
                    let n = active.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(n, Ordering::SeqCst);
                    sleep(Duration::from_millis(150)).await;
                    active.fetch_sub(1, Ordering::SeqCst);
                    Ok::<_, std::convert::Infallible>(warp::reply::json(&true))
                }
            })
        };
        let limited = warp::path("limited").map(|| warp::reply::with_status(
            "limited", StatusCode::TOO_MANY_REQUESTS));
        let (addr, server) = warp::serve(slow.or(limited)).bind_ephemeral(([127, 0, 0, 1], 0));
        let server = tokio::spawn(server);
        let api = Api {
            http: reqwest::Client::new(), base: format!("http://{addr}/").parse().unwrap(),
            spacing: Duration::from_millis(20),
            gate: Arc::new(Mutex::new(RateGate {
                next: Instant::now(), blocked_until: Instant::now(),
            })),
        };
        let mut tasks = JoinSet::new();
        for _ in 0..3 {
            let api = api.clone();
            tasks.spawn(async move { api.get::<bool>(&["slow"]).await });
        }
        while let Some(result) = tasks.join_next().await {
            assert!(matches!(result.unwrap(), Some(Ok(Some(true)))));
        }
        assert!(peak.load(Ordering::SeqCst) > 1);
        assert!(matches!(api.get::<bool>(&["limited"]).await, Some(Err(_))));
        assert!(api.clone().get::<bool>(&["slow"]).await.is_none());
        server.abort();
    }
}

#[cfg(test)]
mod platform_tests {
    use super::*;
    use chrono::NaiveDate;
    use schedule::epoch;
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
