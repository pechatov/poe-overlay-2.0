use crate::pricing::PriceResult;
use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::warn;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CacheEntry {
    result: PriceResult,
    expires_at_unix: u64,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct DiskCache {
    entries: HashMap<String, CacheEntry>,
}

/// TTL cache with in-memory map + serialized atomic disk persistence to `~/.cache/poe-overlay/price_cache.json`.
pub struct PriceCache {
    path: PathBuf,
    entries: Mutex<HashMap<String, CacheEntry>>,
    /// Serializes snapshot creation + disk rename so concurrent inserts cannot collide on temp files
    /// or publish an older snapshot over a newer one.
    persist_lock: Mutex<()>,
    tmp_seq: AtomicU64,
}

impl PriceCache {
    pub fn load(cache_dir: PathBuf) -> Self {
        let path = cache_dir.join("price_cache.json");
        let now = now_unix();
        let mut entries = HashMap::new();

        if path.exists() {
            match fs::read_to_string(&path)
                .ok()
                .and_then(|s| serde_json::from_str::<DiskCache>(&s).ok())
            {
                Some(disk) => {
                    for (k, v) in disk.entries {
                        if v.expires_at_unix > now {
                            entries.insert(k, v);
                        }
                    }
                }
                None => {
                    warn!(path = %path.display(), "ignoring unreadable price cache");
                }
            }
        }

        Self {
            path,
            entries: Mutex::new(entries),
            persist_lock: Mutex::new(()),
            tmp_seq: AtomicU64::new(1),
        }
    }

    pub fn get(&self, key: &str) -> Option<PriceResult> {
        let now = now_unix();
        let mut guard = self.entries.lock().unwrap();
        match guard.get(key) {
            Some(entry) if entry.expires_at_unix > now => {
                let mut res = entry.result.clone();
                res.cached = true;
                Some(res)
            }
            Some(_) => {
                guard.remove(key);
                None
            }
            None => None,
        }
    }

    pub fn insert(&self, key: String, result: PriceResult, ttl_secs: u64) {
        let expires_at_unix = now_unix().saturating_add(ttl_secs);
        {
            let mut guard = self.entries.lock().unwrap();
            guard.insert(
                key,
                CacheEntry {
                    result,
                    expires_at_unix,
                },
            );
            if guard.len() > 256 {
                let now = now_unix();
                guard.retain(|_, v| v.expires_at_unix > now);
            }
        }

        // Acquire persist_lock BEFORE taking the snapshot so disk publication order
        // strictly matches the latest in-memory state and never collides on temp files.
        let _persist_guard = self.persist_lock.lock().unwrap();
        let snapshot = {
            let guard = self.entries.lock().unwrap();
            DiskCache {
                entries: guard.clone(),
            }
        };
        let seq = self.tmp_seq.fetch_add(1, Ordering::Relaxed);
        if let Err(e) = persist_disk_cache(&self.path, &snapshot, seq) {
            warn!(error = %e, "failed to persist price cache");
        }
    }

    pub fn len(&self) -> usize {
        let now = now_unix();
        let guard = self.entries.lock().unwrap();
        guard.values().filter(|v| v.expires_at_unix > now).count()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

fn persist_disk_cache(path: &Path, data: &DiskCache, seq: u64) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension(format!("json.{}.{}.tmp", std::process::id(), seq));
    let raw = serde_json::to_string(data)?;
    fs::write(&tmp, raw)?;
    if let Err(e) = fs::rename(&tmp, path) {
        let _ = fs::remove_file(&tmp);
        return Err(e.into());
    }
    Ok(())
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pricing::{PriceResult, PriceSource};
    use std::sync::Arc;

    fn sample_price(val: f64) -> PriceResult {
        PriceResult {
            source: PriceSource::PoeNinja,
            currency: "exalted".into(),
            min: val,
            median: val,
            mean: val,
            total_listings: Some(42),
            exchange_volume: None,
            exchange_volume_currency: None,
            listings: vec![],
            stack_total: None,
            trade_url: None,
            mode_used: "commodity".into(),
            cached: false,
            unpriced: false,
            skip_cache: false,
            note: None,
            league: Some("Runes of Aldur".into()),
            league_stale: false,
        }
    }

    #[test]
    fn round_trip_and_expiration() {
        let dir =
            std::env::temp_dir().join(format!("poe-overlay-cache-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);

        let cache = PriceCache::load(dir.clone());
        let sample = sample_price(125.0);
        cache.insert("k1".into(), sample.clone(), 60);
        assert_eq!(cache.len(), 1);
        let got = cache.get("k1").unwrap();
        assert!(got.cached);
        assert_eq!(got.median, 125.0);

        let reloaded = PriceCache::load(dir.clone());
        assert_eq!(reloaded.get("k1").unwrap().median, 125.0);

        cache.insert("expired".into(), sample, 0);
        assert!(cache.get("expired").is_none());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn concurrent_inserts_preserve_valid_latest_disk_snapshot() {
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-cache-conc-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);

        let cache = Arc::new(PriceCache::load(dir.clone()));
        let mut handles = Vec::new();
        for t in 0..8 {
            let c = cache.clone();
            handles.push(std::thread::spawn(move || {
                for i in 0..10 {
                    c.insert(format!("t{t}-k{i}"), sample_price((t * 10 + i) as f64), 60);
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        let reloaded = PriceCache::load(dir.clone());
        assert_eq!(reloaded.len(), 80);

        let _ = fs::remove_dir_all(&dir);
    }
}
