use crate::schedule::{Schedule, Stop, Trip, epoch, midnight_ms};
use chrono::{DateTime, NaiveDate, Utc};
use chrono_tz::Europe::Rome;
use gtfs_realtime::{
    FeedEntity, TripUpdate,
    trip_descriptor::ScheduleRelationship,
    trip_update::{StopTimeEvent, StopTimeUpdate, stop_time_update},
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub struct TrainKey {
    pub origin: String,
    pub number: u32,
    pub day: NaiveDate,
}
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct Train {
    #[serde(rename = "numeroTreno")]
    pub number: Option<u32>,
    #[serde(rename = "codOrigine")]
    pub origin: Option<String>,
    #[serde(rename = "idOrigine")]
    pub detail_origin: Option<String>,
    #[serde(rename = "dataPartenzaTreno")]
    pub day_ms: Option<i64>,
    #[serde(rename = "dataPartenzaTrenoAsDate")]
    pub day_text: Option<String>,
    #[serde(rename = "orarioPartenza")]
    pub departure: Option<i64>,
    #[serde(rename = "orarioArrivo")]
    pub arrival: Option<i64>,
    #[serde(rename = "ritardo")]
    pub delay: Option<i32>,
    #[serde(rename = "provvedimento")]
    pub measure: Option<i32>,
    #[serde(rename = "tipoTreno")]
    pub kind: Option<String>,
    #[serde(rename = "ultimoRilev")]
    pub observed: Option<i64>,
    #[serde(rename = "oraUltimoRilevamento")]
    pub detail_observed: Option<i64>,
    #[serde(rename = "nonPartito")]
    pub not_departed: Option<bool>,
    #[serde(rename = "binarioEffettivoPartenzaDescrizione")]
    pub dep_platform: Option<String>,
    #[serde(rename = "binarioEffettivoArrivoDescrizione")]
    pub arr_platform: Option<String>,
    #[serde(rename = "binarioProgrammatoPartenzaDescrizione")]
    pub scheduled_dep_platform: Option<String>,
    #[serde(rename = "binarioProgrammatoArrivoDescrizione")]
    pub scheduled_arr_platform: Option<String>,
    #[serde(rename = "fermate")]
    pub stops: Option<Vec<Call>>,
}
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct Call {
    pub id: String,
    #[serde(rename = "arrivo_teorico")]
    pub scheduled_arr: Option<i64>,
    #[serde(rename = "partenza_teorica")]
    pub scheduled_dep: Option<i64>,
    #[serde(rename = "arrivoReale")]
    pub actual_arr: Option<i64>,
    #[serde(rename = "partenzaReale")]
    pub actual_dep: Option<i64>,
    #[serde(rename = "actualFermataType")]
    pub kind: Option<i32>,
    #[serde(rename = "binarioEffettivoPartenzaDescrizione")]
    pub dep_platform: Option<String>,
    #[serde(rename = "binarioEffettivoArrivoDescrizione")]
    pub arr_platform: Option<String>,
    #[serde(rename = "binarioProgrammatoPartenzaDescrizione")]
    pub scheduled_dep_platform: Option<String>,
    #[serde(rename = "binarioProgrammatoArrivoDescrizione")]
    pub scheduled_arr_platform: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Platform {
    pub stop_id: String,
    pub sequence: u32,
    pub scheduled_platform: Option<String>,
    pub effective_platform: Option<String>,
}
#[derive(Clone)]
pub struct Record {
    pub entity: Option<FeedEntity>,
    pub platforms: Vec<Platform>,
    pub fetched: i64,
    pub end: i64,
    pub detailed: bool,
}
impl Train {
    pub fn key(&self) -> Option<TrainKey> {
        let origin = self.origin.clone().or_else(|| self.detail_origin.clone())?;
        if crate::schedule::station_code(&origin).as_deref() != Some(origin.as_str()) {
            return None;
        }
        let day = self
            .day_text
            .as_deref()
            .and_then(|s| NaiveDate::parse_from_str(s, "%Y-%m-%d").ok())
            .or_else(|| {
                DateTime::<Utc>::from_timestamp_millis(self.day_ms?)
                    .map(|d| d.with_timezone(&Rome).date_naive())
            })?;
        Some(TrainKey {
            origin,
            number: self.number?,
            day,
        })
    }
    fn canceled(&self) -> bool {
        self.measure == Some(1) || self.kind.as_deref() == Some("ST")
    }
    pub fn accepts_key(&self, key: &TrainKey) -> bool {
        self.number.is_none_or(|n| n == key.number)
            && self.origin.as_ref().is_none_or(|s| s == &key.origin)
            && self.detail_origin.as_ref().is_none_or(|s| s == &key.origin)
            && self
                .day_text
                .as_deref()
                .is_none_or(|s| NaiveDate::parse_from_str(s, "%Y-%m-%d").ok() == Some(key.day))
            && self.day_ms.is_none_or(|ms| ms == midnight_ms(key.day))
    }
}
// Viaggiatreno uses epoch milliseconds; reject sentinel/absent values.
fn unix(ms: Option<i64>) -> Option<i64> {
    ms.filter(|&v| v > 0).map(|v| v / 1000)
}
fn close(day: NaiveDate, static_time: Option<i64>, source: Option<i64>) -> bool {
    static_time
        .zip(unix(source))
        .is_some_and(|(a, b)| epoch(day, a).abs_diff(b) <= 90)
}
fn origin_matches(t: &Trip, key: &TrainKey) -> bool {
    t.stops
        .first()
        .is_some_and(|s| s.station.is_empty() || s.station == key.origin)
}
fn board_stop<'a>(
    t: &'a Trip,
    key: &TrainKey,
    station: &str,
    row: &Train,
    arrivals: bool,
) -> Option<&'a Stop> {
    let mut hits = t.stops.iter().filter(|s| {
        s.station == station
            && if arrivals {
                close(key.day, s.arr, row.arrival)
            } else {
                close(key.day, s.dep, row.departure)
            }
    });
    let first = hits.next()?;
    hits.next().is_none().then_some(first)
}
pub fn match_board<'a>(
    s: &'a Schedule,
    key: &TrainKey,
    station: &str,
    row: &Train,
    arrivals: bool,
) -> Option<(&'a Trip, &'a Stop)> {
    let mut hits = s
        .candidates(key.number, key.day)
        .filter(|t| origin_matches(t, key))
        .filter_map(|t| Some((t, board_stop(t, key, station, row, arrivals)?)));
    let first = hits.next()?;
    hits.next().is_none().then_some(first)
}
fn align<'a>(t: &'a Trip, key: &TrainKey, calls: &[Call]) -> Vec<(&'a Stop, usize)> {
    let mut result = Vec::new();
    let mut next = 0;
    for (i, c) in calls.iter().enumerate() {
        // Repeated visits to a station must be disambiguated by scheduled times.
        let mut hits = t.stops.iter().enumerate().skip(next).filter(|(_, s)| {
            s.station == c.id
                && (close(key.day, s.arr, c.scheduled_arr)
                    || close(key.day, s.dep, c.scheduled_dep))
        });
        if let Some((j, s)) = hits.next() {
            if hits.next().is_none() {
                result.push((s, i));
                next = j + 1;
            }
        }
    }
    result
}
pub fn match_detail<'a>(schedule: &'a Schedule, key: &TrainKey, train: &Train) -> Option<&'a Trip> {
    if train.canceled() {
        let mut candidates = schedule
            .candidates(key.number, key.day)
            .filter(|t| t.stops.first().is_some_and(|s| s.station == key.origin));
        if let Some(first) = candidates.next() {
            if candidates.next().is_none() {
                return Some(first);
            }
        }
    }
    let mut hits: Vec<_> = schedule
        .candidates(key.number, key.day)
        .filter(|t| origin_matches(t, key))
        .filter_map(|t| {
            let count = align(t, key, train.stops.as_deref().unwrap_or_default()).len();
            if count >= 2
                || (t.stops.first().is_some_and(|s| {
                    s.station == key.origin && close(key.day, s.dep, train.departure)
                }))
            {
                Some((count, t))
            } else {
                None
            }
        })
        .collect();
    hits.sort_by_key(|(count, _)| std::cmp::Reverse(*count));
    let (best, t) = *hits.first()?;
    if hits.get(1).is_some_and(|(count, _)| *count == best) {
        None
    } else {
        Some(t)
    }
}
fn clean_platform(value: &Option<String>) -> Option<&str> {
    value
        .as_deref()
        .map(str::trim)
        .filter(|p| !p.is_empty() && *p != "--" && *p != "-")
}

// Keep the planned and effective assignments for the same event together.
// Missing upstream data must not be presented as a confirmed platform change.
fn platform(s: &Stop, scheduled: &Option<String>, effective: &Option<String>) -> Option<Platform> {
    let scheduled = clean_platform(scheduled);
    let effective = clean_platform(effective);
    if effective.is_none() && scheduled.is_none() {
        return None;
    }
    Some(Platform {
        stop_id: s.id.clone(),
        sequence: s.sequence,
        scheduled_platform: scheduled.map(str::to_owned),
        effective_platform: effective.map(str::to_owned),
    })
}

fn detail_platform(s: &Stop, call: &Call) -> Option<Platform> {
    let departure = platform(s, &call.scheduled_dep_platform, &call.dep_platform);
    let arrival = platform(s, &call.scheduled_arr_platform, &call.arr_platform);
    // Preserve event selection precedence: effective departure, effective arrival,
    // scheduled departure, then scheduled arrival. Never pair planned
    // departure with effective arrival (or vice versa).
    if departure
        .as_ref()
        .is_some_and(|p| p.effective_platform.is_some())
    {
        departure
    } else if arrival
        .as_ref()
        .is_some_and(|p| p.effective_platform.is_some())
    {
        arrival
    } else {
        departure.or(arrival)
    }
}
fn event(
    day: NaiveDate,
    planned: Option<i64>,
    actual: Option<i64>,
    delay: Option<i32>,
    now: i64,
) -> Option<StopTimeEvent> {
    let scheduled = epoch(day, planned?);
    let time = unix(actual).or_else(|| {
        let predicted = scheduled + i64::from(delay?) * 60;
        (predicted >= now).then_some(predicted)
    })?;
    Some(StopTimeEvent {
        time: Some(time),
        delay: i32::try_from(time - scheduled).ok(),
        ..Default::default()
    })
}
/// Canonical GTFS trip identity, independent of whether the observation
/// contains a GTFS-RT entity (platform-only observations may not).
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct TripInstance {
    pub trip_id: String,
    pub start_date: NaiveDate,
}
impl TripInstance {
    fn entity_id(&self) -> String {
        format!("{}@{}", self.trip_id, self.start_date.format("%Y%m%d"))
    }
}
pub fn instance(t: &Trip, key: &TrainKey) -> TripInstance {
    TripInstance {
        trip_id: t.id.clone(),
        start_date: key.day,
    }
}
fn record(
    t: &Trip,
    key: &TrainKey,
    row: &Train,
    now: i64,
    updates: Vec<StopTimeUpdate>,
    platforms: Vec<Platform>,
    detailed: bool,
) -> Record {
    let mut tu = TripUpdate::default();
    tu.trip.trip_id = Some(t.id.clone());
    tu.trip.start_date = Some(key.day.format("%Y%m%d").to_string());
    tu.trip.schedule_relationship = Some(if row.canceled() {
        ScheduleRelationship::Canceled
    } else {
        ScheduleRelationship::Scheduled
    } as i32);
    tu.timestamp = Some(
        unix(row.detail_observed.or(row.observed))
            .filter(|v| *v <= now)
            .unwrap_or(now) as u64,
    );
    tu.stop_time_update = if row.canceled() { vec![] } else { updates };
    let entity = (row.canceled() || !tu.stop_time_update.is_empty()).then(|| FeedEntity {
        id: instance(t, key).entity_id(),
        trip_update: Some(tu),
        ..Default::default()
    });
    let end = t
        .stops
        .last()
        .and_then(|s| s.arr.or(s.dep))
        .map(|s| epoch(key.day, s))
        .unwrap_or(now)
        + i64::from(row.delay.unwrap_or(0).max(0)) * 60;
    Record {
        entity,
        platforms: if row.canceled() { vec![] } else { platforms },
        fetched: now,
        end,
        detailed,
    }
}
pub fn from_detail(t: &Trip, key: &TrainKey, row: &Train, now: i64) -> Record {
    let mut updates = BTreeMap::new();
    let mut platforms = vec![];
    let usable_delay = row.delay.filter(|_| {
        row.not_departed != Some(true)
            && unix(row.detail_observed.or(row.observed))
                .is_some_and(|v| v <= now && v >= now - 1800)
    });
    for (s, i) in align(t, key, row.stops.as_deref().unwrap_or_default()) {
        let c = &row.stops.as_ref().unwrap()[i];
        let mut u = StopTimeUpdate {
            stop_id: Some(s.id.clone()),
            stop_sequence: Some(s.sequence),
            ..Default::default()
        };
        if c.kind == Some(3) {
            u.schedule_relationship = Some(stop_time_update::ScheduleRelationship::Skipped as i32);
        } else if c.kind != Some(2) {
            u.arrival = event(key.day, s.arr, c.actual_arr, usable_delay, now);
            u.departure = event(key.day, s.dep, c.actual_dep, usable_delay, now);
        }
        if u.arrival.is_some() || u.departure.is_some() || u.schedule_relationship.is_some() {
            updates.insert(s.sequence, u);
        }
        if c.kind != Some(3) && c.kind != Some(2) {
            if let Some(p) = detail_platform(s, c) {
                platforms.push(p);
            }
        }
    }
    record(
        t,
        key,
        row,
        now,
        updates.into_values().collect(),
        platforms,
        true,
    )
}
pub fn from_board(
    t: &Trip,
    s: &Stop,
    key: &TrainKey,
    row: &Train,
    arrivals: bool,
    now: i64,
) -> Record {
    let mut u = StopTimeUpdate {
        stop_id: Some(s.id.clone()),
        stop_sequence: Some(s.sequence),
        ..Default::default()
    };
    let delay = row.delay.filter(|_| {
        row.not_departed != Some(true)
            && unix(row.detail_observed.or(row.observed))
                .is_some_and(|v| v <= now && v >= now - 1800)
    });
    if arrivals {
        u.arrival = event(key.day, s.arr, None, delay, now);
    } else {
        u.departure = event(key.day, s.dep, None, delay, now);
    }
    let (scheduled, effective) = if arrivals {
        (&row.scheduled_arr_platform, &row.arr_platform)
    } else {
        (&row.scheduled_dep_platform, &row.dep_platform)
    };
    let platforms = platform(s, scheduled, effective).into_iter().collect();
    let updates = if u.arrival.is_some() || u.departure.is_some() {
        vec![u]
    } else {
        vec![]
    };
    record(t, key, row, now, updates, platforms, false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schedule::{station_code, train_number};
    use std::io::{Cursor, Write};
    fn fixture(ambiguous: bool) -> Schedule {
        let mut archive = zip::ZipWriter::new(Cursor::new(Vec::new()));
        let trips = if ambiguous {
            "route_id,service_id,trip_id,trip_short_name\nr,d,night,ICN 799\nr,d,duplicate,799\n"
        } else {
            "route_id,service_id,trip_id,trip_short_name\nr,d,night,ICN 799\n"
        };
        let mut times = String::from(
            "trip_id,stop_id,stop_sequence,arrival_time,departure_time\nnight,S00219,1,,21:36:00\nnight,IT::ScheduledStopPoint:railTRENITALIA:830008406,2,29:40:00,29:45:00\nnight,S09218,3,31:00:00,\n",
        );
        if ambiguous {
            times.push_str("duplicate,S00219,1,,21:36:00\nduplicate,IT::ScheduledStopPoint:railTRENITALIA:830008406,2,29:40:00,29:45:00\nduplicate,S09218,3,31:00:00,\n");
        }
        for (name, data) in [
            ("routes.txt", "route_id,route_type\nr,2\n"),
            ("trips.txt", trips),
            (
                "stops.txt",
                "stop_id,stop_name\nS00219,Torino\nIT::ScheduledStopPoint:railTRENITALIA:830008406,Roma\nS09218,Napoli\n",
            ),
            ("stop_times.txt", &times),
            (
                "calendar_dates.txt",
                "service_id,date,exception_type\nd,20261228,1\nd,20261229,2\n",
            ),
        ] {
            archive
                .start_file(
                    format!("trenitalia_gtfs_out/{name}"),
                    zip::write::SimpleFileOptions::default(),
                )
                .unwrap();
            archive.write_all(data.as_bytes()).unwrap();
        }
        Schedule::load(archive.finish().unwrap().into_inner(), None).unwrap()
    }
    #[test]
    fn real_overnight_board_and_null_delay() {
        let rows: Vec<Train> =
            serde_json::from_str(include_str!("../tests/fixtures/rome-board.json")).unwrap();
        let row = &rows[0];
        let key = row.key().unwrap();
        assert_eq!(key.day.to_string(), "2026-12-28");
        assert_eq!(midnight_ms(key.day), 1798412400000);
        let s = fixture(false);
        let (t, stop) = match_board(&s, &key, "S08406", row, false).unwrap();
        assert_eq!(t.id, "night");
        assert_eq!(stop.sequence, 2);
        let now = 1798523023;
        let r = from_board(t, stop, &key, row, false, now);
        assert_eq!(r.platforms[0].scheduled_platform.as_deref(), Some("1"));
        assert_eq!(r.platforms[0].effective_platform, None);
        let entity = r.entity.unwrap();
        assert_eq!(entity.id, "night@20261228");
        let update = entity.trip_update.unwrap();
        assert_eq!(update.trip.start_date.as_deref(), Some("20261228"));
        assert_eq!(
            update.stop_time_update[0].departure.as_ref().unwrap().delay,
            Some(4560)
        );
        assert_eq!(rows[1].delay, Some(-6));
        assert_eq!(rows[2].delay, None);
        assert_eq!(s.candidates(799, key.day.succ_opt().unwrap()).count(), 0);
        assert!(match_board(&fixture(true), &key, "S08406", row, false).is_none());
    }
    #[test]
    fn detail_partial_cancellation_and_actual_time() {
        let s = fixture(false);
        let day = NaiveDate::from_ymd_opt(2026, 12, 28).unwrap();
        let key = TrainKey {
            origin: "S00219".into(),
            number: 799,
            day,
        };
        let row = Train {
            number: Some(799),
            origin: Some(key.origin.clone()),
            measure: Some(2),
            delay: Some(12),
            detail_observed: Some(epoch(day, 22 * 3600) * 1000),
            stops: Some(vec![
                Call {
                    id: "S00219".into(),
                    scheduled_dep: Some(epoch(day, 21 * 3600 + 36 * 60) * 1000),
                    actual_dep: Some(epoch(day, 21 * 3600 + 40 * 60) * 1000),
                    kind: Some(1),
                    ..Default::default()
                },
                Call {
                    id: "S08406".into(),
                    scheduled_dep: Some(epoch(day, 29 * 3600 + 45 * 60) * 1000),
                    kind: Some(3),
                    ..Default::default()
                },
                Call {
                    id: "S09218".into(),
                    scheduled_arr: Some(epoch(day, 31 * 3600) * 1000),
                    kind: Some(0),
                    ..Default::default()
                },
            ]),
            ..Default::default()
        };
        let trip = match_detail(&s, &key, &row).unwrap();
        let record = from_detail(trip, &key, &row, epoch(day, 22 * 3600 + 60));
        let updates = record.entity.unwrap().trip_update.unwrap().stop_time_update;
        assert_eq!(updates[0].departure.as_ref().unwrap().delay, Some(240));
        assert_eq!(
            updates[1].schedule_relationship,
            Some(stop_time_update::ScheduleRelationship::Skipped as i32)
        );
        assert_eq!(updates[2].arrival.as_ref().unwrap().delay, Some(720));
        let canceled = Train {
            measure: Some(1),
            ..Default::default()
        };
        let record = from_detail(
            match_detail(&s, &key, &canceled).unwrap(),
            &key,
            &canceled,
            epoch(day, 21 * 3600),
        );
        let update = record.entity.unwrap().trip_update.unwrap();
        assert_eq!(
            update.trip.schedule_relationship,
            Some(ScheduleRelationship::Canceled as i32)
        );
        assert!(update.stop_time_update.is_empty());
    }
    #[test]
    fn board_platform_pairs_are_event_specific() {
        let s = fixture(false);
        let trip = &s.trips[0];
        let stop = &trip.stops[1];
        let key = TrainKey {
            origin: "S00219".into(),
            number: 799,
            day: NaiveDate::from_ymd_opt(2026, 12, 28).unwrap(),
        };
        let now = epoch(key.day, 29 * 3600);
        let row: Train = serde_json::from_str(
            r#"{
            "binarioProgrammatoPartenzaDescrizione": " 4 ",
            "binarioEffettivoPartenzaDescrizione": " 9 ",
            "binarioProgrammatoArrivoDescrizione": "2",
            "binarioEffettivoArrivoDescrizione": "3"
        }"#,
        )
        .unwrap();
        for (arrivals, scheduled, effective) in [(false, "4", "9"), (true, "2", "3")] {
            let record = from_board(trip, stop, &key, &row, arrivals, now);
            let p = &record.platforms[0];
            assert_eq!(p.scheduled_platform.as_deref(), Some(scheduled));
            assert_eq!(p.effective_platform.as_deref(), Some(effective));
            assert!(record.entity.is_none());
        }
    }

    #[test]
    fn detail_platform_pairs_do_not_mix_arrival_and_departure() {
        let s = fixture(false);
        let trip = &s.trips[0];
        let stop = &trip.stops[1];
        let key = TrainKey {
            origin: "S00219".into(),
            number: 799,
            day: NaiveDate::from_ymd_opt(2026, 12, 28).unwrap(),
        };
        let now = epoch(key.day, 29 * 3600);
        let mut call: Call = serde_json::from_str(
            r#"{
            "id": "S08406",
            "binarioProgrammatoPartenzaDescrizione": "4",
            "binarioEffettivoPartenzaDescrizione": "--",
            "binarioProgrammatoArrivoDescrizione": "2",
            "binarioEffettivoArrivoDescrizione": "3"
        }"#,
        )
        .unwrap();
        call.scheduled_arr = Some(epoch(key.day, stop.arr.unwrap()) * 1000);
        call.scheduled_dep = Some(epoch(key.day, stop.dep.unwrap()) * 1000);
        let row = Train {
            stops: Some(vec![call]),
            ..Default::default()
        };
        let record = from_detail(trip, &key, &row, now);
        let p = &record.platforms[0];
        assert_eq!(p.scheduled_platform.as_deref(), Some("2"));
        assert_eq!(p.effective_platform.as_deref(), Some("3"));

        let mut call = row.stops.unwrap().pop().unwrap();
        call.dep_platform = Some("9".into());
        let p = detail_platform(stop, &call).unwrap();
        assert_eq!(p.scheduled_platform.as_deref(), Some("4"));
        assert_eq!(p.effective_platform.as_deref(), Some("9"));

        // No scheduled arrival: do not substitute planned departure.
        call.dep_platform = None;
        call.scheduled_arr_platform = Some("-".into());
        let p = detail_platform(stop, &call).unwrap();
        assert_eq!(p.scheduled_platform, None);
        assert_eq!(p.effective_platform.as_deref(), Some("3"));
    }

    #[test]
    fn platform_missing_values_and_unchanged_assignment() {
        let s = fixture(false);
        let stop = &s.trips[0].stops[1];
        for unavailable in [
            None,
            Some("".into()),
            Some(" ".into()),
            Some("-".into()),
            Some("--".into()),
        ] {
            assert!(platform(stop, &unavailable, &unavailable).is_none());
            let p = platform(stop, &Some("4".into()), &unavailable).unwrap();
            assert_eq!(p.scheduled_platform.as_deref(), Some("4"));
            assert_eq!(p.effective_platform, None);
            let p = platform(stop, &unavailable, &Some("7".into())).unwrap();
            assert_eq!(p.scheduled_platform, None);
            assert_eq!(p.effective_platform.as_deref(), Some("7"));
        }
        let p = platform(stop, &Some("4".into()), &Some("4".into())).unwrap();
        assert_eq!(p.scheduled_platform, p.effective_platform);

        let scheduled_only = platform(stop, &Some("4".into()), &None).unwrap();
        assert_eq!(
            serde_json::to_value(scheduled_only).unwrap(),
            serde_json::json!({
                "stop_id": stop.id,
                "sequence": stop.sequence,
                "scheduled_platform": "4",
                "effective_platform": null
            })
        );
    }

    #[test]
    fn identifiers_are_conservative() {
        assert_eq!(
            station_code("IT::StopPlace:railTRENITALIA:830009043").as_deref(),
            Some("S09043")
        );
        assert_eq!(
            station_code("IT::ScheduledStopPoint:otherTRENITALIA:830008406").as_deref(),
            Some("S08406")
        );
        assert_eq!(
            station_code("IT::StopPlace:otherTRENITALIA:830001700").as_deref(),
            Some("S01700")
        );
        assert!(station_code("other:830009043").is_none());
        assert_eq!(train_number("ICN 799"), Some(799));
        assert!(train_number("123/456").is_none());
    }
}
