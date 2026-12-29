use anyhow::{Context, Result, ensure};
use chrono::{Datelike, Duration, NaiveDate, TimeZone};
use chrono_tz::Europe::Rome;
use serde::Deserialize;
use std::{
    collections::{HashMap, HashSet},
    io::{Cursor, Read},
    path::Path,
};

#[derive(Clone, Debug)]
pub struct Stop {
    pub id: String,
    pub station: String,
    pub sequence: u32,
    pub arr: Option<i64>,
    pub dep: Option<i64>,
}
#[derive(Debug)]
pub struct Trip {
    pub id: String,
    pub service: String,
    pub number: u32,
    pub stops: Vec<Stop>,
}
#[derive(Default)]
pub struct Schedule {
    pub trips: Vec<Trip>,
    pub numbers: HashMap<u32, Vec<usize>>,
    calendars: HashMap<String, Calendar>,
    exceptions: HashMap<(String, NaiveDate), bool>,
}
#[derive(Debug, Deserialize)]
struct Calendar {
    service_id: String,
    monday: u8,
    tuesday: u8,
    wednesday: u8,
    thursday: u8,
    friday: u8,
    saturday: u8,
    sunday: u8,
    start_date: String,
    end_date: String,
}
#[derive(Deserialize)]
struct Exception {
    service_id: String,
    date: String,
    exception_type: u8,
}
#[derive(Deserialize)]
struct TripRow {
    trip_id: String,
    service_id: String,
    route_id: String,
    #[serde(default)]
    trip_short_name: String,
}
#[derive(Deserialize)]
struct RouteRow {
    route_id: String,
    route_type: u16,
}
#[derive(Deserialize)]
struct StopRow {
    stop_id: String,
    #[serde(default)]
    stop_code: String,
    #[serde(default)]
    parent_station: String,
}
#[derive(Deserialize)]
struct TimeRow {
    trip_id: String,
    stop_id: String,
    stop_sequence: u32,
    arrival_time: String,
    departure_time: String,
}
#[derive(Deserialize)]
struct Mapping {
    stop_id: String,
    station_code: String,
}

pub fn station_code(s: &str) -> Option<String> {
    let s = s.trim();
    if s.len() == 6
        && matches!(s.as_bytes()[0], b'S' | b'N')
        && s.as_bytes()[1..].iter().all(u8::is_ascii_digit)
    {
        return Some(s.into());
    }
    // Trenitalia's NeTEx stop identifiers are namespaced, e.g.
    // IT::ScheduledStopPoint:railTRENITALIA:830009043.
    let tail = s
        .rsplit_once(":railTRENITALIA:")
        .or_else(|| s.rsplit_once(":otherTRENITALIA:"))?
        .1;
    let digits = tail.strip_prefix("8300")?;
    (digits.len() == 5 && digits.bytes().all(|b| b.is_ascii_digit())).then(|| format!("S{digits}"))
}
pub fn train_number(name: &str) -> Option<u32> {
    let numbers: Vec<_> = name
        .split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
        .filter_map(|s| s.parse::<u32>().ok())
        .collect();
    if numbers.len() == 1 && numbers[0] > 0 {
        Some(numbers[0])
    } else {
        None
    }
}
fn seconds(s: &str) -> Option<i64> {
    let mut p = s.split(':');
    let h: i64 = p.next()?.parse().ok()?;
    let m: i64 = p.next()?.parse().ok()?;
    let sec: i64 = p.next()?.parse().ok()?;
    (p.next().is_none() && (0..72).contains(&h) && (0..60).contains(&m) && (0..60).contains(&sec))
        .then_some(h * 3600 + m * 60 + sec)
}
pub fn date(s: &str) -> Option<NaiveDate> {
    NaiveDate::parse_from_str(s, "%Y%m%d").ok()
}
// GTFS uses local noon minus twelve elapsed hours as its service-day anchor.
pub fn epoch(day: NaiveDate, secs: i64) -> i64 {
    Rome.from_local_datetime(&day.and_hms_opt(12, 0, 0).unwrap())
        .single()
        .unwrap()
        .timestamp()
        - 43200
        + secs
}
pub fn midnight_ms(day: NaiveDate) -> i64 {
    Rome.from_local_datetime(&day.and_hms_opt(0, 0, 0).unwrap())
        .single()
        .unwrap()
        .timestamp_millis()
}
impl Schedule {
    pub fn active(&self, trip: &Trip, day: NaiveDate) -> bool {
        if let Some(active) = self.exceptions.get(&(trip.service.clone(), day)) {
            return *active;
        }
        self.calendars.get(&trip.service).is_some_and(|c| {
            let Some(start) = date(&c.start_date) else {
                return false;
            };
            let Some(end) = date(&c.end_date) else {
                return false;
            };
            let days = [
                c.monday,
                c.tuesday,
                c.wednesday,
                c.thursday,
                c.friday,
                c.saturday,
                c.sunday,
            ];
            day >= start && day <= end && days[day.weekday().num_days_from_monday() as usize] == 1
        })
    }
    pub fn load(bytes: Vec<u8>, mapping: Option<&Path>) -> Result<Self> {
        let mut zip = zip::ZipArchive::new(Cursor::new(bytes))?;
        // Catenary's release nests the GTFS files in trenitalia_gtfs_out/.
        let files: Vec<String> = zip.file_names().map(str::to_owned).collect();
        let mut read = |name: &str| -> Result<Option<Vec<u8>>> {
            let matches: Vec<_> = files
                .iter()
                .filter(|f| f.rsplit('/').next() == Some(name))
                .collect();
            ensure!(matches.len() <= 1, "duplicate GTFS file {name}");
            let Some(path) = matches.first() else {
                return Ok(None);
            };
            let mut file = zip.by_name(path)?;
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes)?;
            Ok(Some(bytes))
        };
        let mut required = |name: &str| -> Result<Vec<u8>> {
            read(name)?.with_context(|| format!("missing {name}"))
        };
        let routes: HashSet<String> = csv::Reader::from_reader(required("routes.txt")?.as_slice())
            .deserialize::<RouteRow>()
            .collect::<std::result::Result<Vec<_>, _>>()?
            .into_iter()
            .filter(|r| r.route_type == 2 || (100..=117).contains(&r.route_type))
            .map(|r| r.route_id)
            .collect();
        let mut stations = HashMap::new();
        let mut parents = Vec::new();
        for row in
            csv::Reader::from_reader(required("stops.txt")?.as_slice()).deserialize::<StopRow>()
        {
            let r = row?;
            if let Some(code) = station_code(&r.stop_code).or_else(|| station_code(&r.stop_id)) {
                stations.insert(r.stop_id.clone(), code);
            }
            parents.push((r.stop_id, r.parent_station));
        }
        if let Some(path) = mapping {
            for row in csv::Reader::from_path(path)?.deserialize::<Mapping>() {
                let row = row?;
                let code =
                    station_code(&row.station_code).context("invalid explicit station code")?;
                stations.insert(row.stop_id, code);
            }
        }
        for (id, parent) in parents {
            if !stations.contains_key(&id) {
                if let Some(code) = stations.get(&parent).cloned() {
                    stations.insert(id, code);
                }
            }
        }
        let mut schedule = Self::default();
        let mut ids = HashMap::new();
        for row in
            csv::Reader::from_reader(required("trips.txt")?.as_slice()).deserialize::<TripRow>()
        {
            let row = row?;
            if !routes.contains(&row.route_id) {
                continue;
            }
            let Some(number) = train_number(&row.trip_short_name) else {
                continue;
            };
            ids.insert(row.trip_id.clone(), schedule.trips.len());
            schedule.trips.push(Trip {
                id: row.trip_id,
                service: row.service_id,
                number,
                stops: vec![],
            });
        }
        for row in csv::Reader::from_reader(required("stop_times.txt")?.as_slice())
            .deserialize::<TimeRow>()
        {
            let row = row?;
            if let Some(&i) = ids.get(&row.trip_id) {
                schedule.trips[i].stops.push(Stop {
                    station: stations.get(&row.stop_id).cloned().unwrap_or_default(),
                    id: row.stop_id,
                    sequence: row.stop_sequence,
                    arr: seconds(&row.arrival_time),
                    dep: seconds(&row.departure_time),
                });
            }
        }
        drop(required);
        if let Some(bytes) = read("calendar.txt")? {
            for row in csv::Reader::from_reader(bytes.as_slice()).deserialize::<Calendar>() {
                let row = row?;
                schedule.calendars.insert(row.service_id.clone(), row);
            }
        }
        if let Some(bytes) = read("calendar_dates.txt")? {
            for row in csv::Reader::from_reader(bytes.as_slice()).deserialize::<Exception>() {
                let row = row?;
                schedule.exceptions.insert(
                    (
                        row.service_id,
                        date(&row.date).context("invalid calendar date")?,
                    ),
                    row.exception_type == 1,
                );
            }
        }
        ensure!(
            !schedule.calendars.is_empty() || !schedule.exceptions.is_empty(),
            "no service calendars"
        );
        schedule
            .trips
            .retain(|t| t.stops.len() >= 2 && t.stops.iter().any(|s| !s.station.is_empty()));
        for (i, t) in schedule.trips.iter_mut().enumerate() {
            t.stops.sort_by_key(|s| s.sequence);
            schedule.numbers.entry(t.number).or_default().push(i);
        }
        ensure!(
            !schedule.trips.is_empty(),
            "no rail trips with both train numbers and mapped stops"
        );
        Ok(schedule)
    }
    pub fn candidates(&self, number: u32, day: NaiveDate) -> impl Iterator<Item = &Trip> {
        self.numbers
            .get(&number)
            .into_iter()
            .flatten()
            .map(move |&i| &self.trips[i])
            .filter(move |t| self.active(t, day))
    }
    pub fn active_origins(&self, day: NaiveDate, now: i64, horizon: i64) -> Vec<String> {
        let mut stations = HashSet::new();
        for d in [day - Duration::days(1), day, day + Duration::days(1)] {
            for t in &self.trips {
                let (Some(first), Some(last)) = (t.stops.first(), t.stops.last()) else {
                    continue;
                };
                let (Some(start), Some(end)) = (first.dep.or(first.arr), last.arr.or(last.dep))
                else {
                    continue;
                };
                if epoch(d, start) <= now + horizon
                    && epoch(d, end) >= now - 3600
                    && self.active(t, d)
                {
                    // Query both origins and stopping points so an already departed train
                    // remains discoverable even when its origin board no longer lists it.
                    for s in &t.stops {
                        if !s.station.is_empty()
                            && s.dep.or(s.arr).is_some_and(|time| {
                                let e = epoch(d, time);
                                e >= now - 3600 && e <= now + horizon
                            })
                        {
                            stations.insert(s.station.clone());
                        }
                    }
                }
            }
        }
        let mut stations: Vec<_> = stations.into_iter().collect();
        stations.sort();
        stations
    }
}
