//! Versioned, atomic on-disk checkpoints. One service instance per cache directory.
use crate::{State, active_record, viaggia::{Platform, Record, TripInstance}};
use anyhow::{Context, Result, ensure};
use gtfs_realtime::FeedEntity;
use prost::Message;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, fs, io::Write, path::{Path, PathBuf}};

const VERSION: u32 = 1;

// Deterministic non-cryptographic content identity; never used for authentication.
pub fn fingerprint(parts: &[&[u8]]) -> String {
    let mut hash = 0x6c62272e07bb014262b821756295c58du128;
    for part in parts {
        for b in (part.len() as u64).to_le_bytes().iter().chain(part.iter()) {
            hash ^= u128::from(*b);
            hash = hash.wrapping_mul(0x0000000001000000000000000000013b);
        }
    }
    format!("{hash:032x}")
}

pub fn atomic_write(path: &Path, bytes: &[u8]) -> Result<()> {
    let parent = path.parent().context("cache path has no parent")?;
    fs::create_dir_all(parent)?;
    let tmp = path.with_extension(format!("tmp-{}", std::process::id()));
    let result = (|| -> Result<()> {
        let mut file = fs::File::create(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        fs::rename(&tmp, path)?;
        fs::File::open(parent)?.sync_all()?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(tmp);
    }
    result
}

#[derive(Serialize, Deserialize)]
struct Entry {
    trip_id: String,
    start_date: String,
    entity: Option<Vec<u8>>,
    platforms: Vec<Platform>,
    fetched: i64,
    end: i64,
    detailed: bool,
}
#[derive(Serialize, Deserialize)]
struct Snapshot {
    version: u32,
    schedule: String,
    last_success: Option<i64>,
    entries: Vec<Entry>,
}

#[derive(Clone)]
pub struct Cache {
    pub dir: PathBuf,
}
impl Cache {
    pub fn new(base: &Path, source: &str, mapping: Option<&Path>, api: &str) -> Self {
        let mapping = mapping.map(|p| p.to_string_lossy()).unwrap_or_default();
        Self { dir: base.join(fingerprint(&[source.as_bytes(), mapping.as_bytes(), api.as_bytes()])) }
    }
    pub fn static_path(&self) -> PathBuf { self.dir.join("schedule.zip") }
    fn snapshot_path(&self) -> PathBuf { self.dir.join("realtime-v1.json") }
    pub fn save(&self, schedule: String, state: State, now: i64, ttl: i64) -> Result<()> {
        let entries = state.records.into_iter().filter(|(_, r)| active_record(r, now, ttl))
            .map(|(instance, r)| Entry {
                trip_id: instance.trip_id, start_date: instance.start_date.format("%Y%m%d").to_string(),
                entity: r.entity.map(|e| e.encode_to_vec()),
                platforms: r.platforms, fetched: r.fetched, end: r.end, detailed: r.detailed,
            }).collect();
        let snapshot = Snapshot { version: VERSION, schedule, last_success: state.last_success, entries };
        atomic_write(&self.snapshot_path(), &serde_json::to_vec(&snapshot)?)
    }
    pub fn restore(&self, schedule: &str, now: i64, ttl: i64) -> Result<State> {
        let path = self.snapshot_path();
        let bytes = match fs::read(path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(State { ready: true, ..Default::default() }),
            Err(e) => return Err(e.into()),
        };
        let snap: Snapshot = serde_json::from_slice(&bytes)?;
        ensure!(snap.version == VERSION, "unsupported cache version");
        ensure!(snap.schedule == schedule, "cache belongs to a different timetable");
        let mut records = BTreeMap::new();
        for entry in snap.entries {
            let record = Record {
                entity: entry.entity.map(|e| FeedEntity::decode(e.as_slice())).transpose()?,
                platforms: entry.platforms, fetched: entry.fetched, end: entry.end, detailed: entry.detailed,
            };
            if record.fetched <= now && active_record(&record, now, ttl) {
                records.insert(TripInstance { trip_id: entry.trip_id, start_date: crate::schedule::date(&entry.start_date).context("invalid checkpoint service date")? }, record);
            }
        }
        Ok(State { ready: true, records, last_success: snap.last_success.filter(|&t| t <= now && t >= now - ttl) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn checkpoint_preserves_dates_and_rejects_stale_or_wrong_schedule() {
        let path = std::env::temp_dir().join(format!("trenitalia-cache-test-{}", std::process::id()));
        let cache = Cache { dir: path.clone() };
        let _ = fs::remove_dir_all(&path);
        let mut state = State { ready: true, last_success: Some(1000), ..Default::default() };
        for (id, fetched) in [("fresh", 1000), ("stale", 1)] {
            state.records.insert(TripInstance {
                trip_id: id.into(), start_date: crate::schedule::date("20261230").unwrap(),
            }, Record {
                entity: Some(FeedEntity { id: id.into(), ..Default::default() }),
                platforms: vec![Platform { stop_id: "S00001".into(), sequence: 1,
                    scheduled_platform: Some("1".into()), effective_platform: Some("2".into()) }],
                fetched, end: 5000, detailed: true,
            });
        }
        // Persist with a larger TTL, then restore using the current configured TTL.
        cache.save("schedule-a".into(), state, 1000, 2000).unwrap();
        let restored = cache.restore("schedule-a", 1100, 900).unwrap();
        assert_eq!(restored.records.len(), 1);
        let record = restored.records.values().next().unwrap();
        assert_eq!(record.entity.as_ref().unwrap().id, "fresh");
        assert_eq!(record.platforms[0].effective_platform.as_deref(), Some("2"));
        assert!(cache.restore("schedule-b", 1100, 900).is_err());
        assert!(cache.restore("schedule-a", 2000, 900).unwrap().records.is_empty());
        fs::remove_dir_all(path).unwrap();
    }
}
