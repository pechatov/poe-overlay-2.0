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
    #[serde(default)]
    inserted_at_unix: u64,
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
    pub fn cache_dir(&self) -> Option<&Path> {
        self.path.parent()
    }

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

    /// Look up `key` enforcing BOTH the stored expiration and the caller's current `ttl_secs`
    /// so reducing or zeroing TTL via `ipc reload` takes effect immediately on existing entries.
    pub fn get_with_ttl(&self, key: &str, current_ttl_secs: u64) -> Option<PriceResult> {
        if current_ttl_secs == 0 {
            return None;
        }
        let now = now_unix();
        let mut guard = self.entries.lock().unwrap();
        match guard.get(key) {
            Some(entry) => {
                let effective_exp = if entry.inserted_at_unix > 0 {
                    entry
                        .expires_at_unix
                        .min(entry.inserted_at_unix.saturating_add(current_ttl_secs))
                } else if entry.expires_at_unix <= now.saturating_add(current_ttl_secs) {
                    entry.expires_at_unix
                } else {
                    0
                };
                if effective_exp > now {
                    let mut res = entry.result.clone();
                    res.cached = true;
                    Some(res)
                } else {
                    if entry.expires_at_unix <= now {
                        guard.remove(key);
                    }
                    None
                }
            }
            None => None,
        }
    }

    pub fn insert(&self, key: String, result: PriceResult, ttl_secs: u64) {
        self.insert_with_origin(key, result, now_unix(), ttl_secs);
    }

    /// Insert a quote preserving its ORIGINAL upstream fetch timestamp (`origin_unix`) and TTL so
    /// persisting an already-fetched snapshot quote (e.g. from poe.ninja) to disk never extends
    /// its expiration beyond `origin_unix + ttl_secs`.
    pub fn insert_with_origin(
        &self,
        key: String,
        result: PriceResult,
        origin_unix: u64,
        ttl_secs: u64,
    ) {
        let now = now_unix();
        let expires_at_unix = origin_unix.saturating_add(ttl_secs);
        if ttl_secs == 0 || expires_at_unix <= now {
            return;
        }
        {
            let mut guard = self.entries.lock().unwrap();
            guard.insert(
                key,
                CacheEntry {
                    result,
                    inserted_at_unix: origin_unix,
                    expires_at_unix,
                },
            );
            if guard.len() > 256 {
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

struct TempFileGuard {
    path: Option<PathBuf>,
}

impl TempFileGuard {
    fn new(path: PathBuf) -> Self {
        Self { path: Some(path) }
    }

    fn disarm(&mut self) {
        self.path = None;
    }
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            let _ = fs::remove_file(path);
        }
    }
}

fn persist_disk_cache(path: &Path, data: &DiskCache, seq: u64) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension(format!("json.{}.{}.tmp", std::process::id(), seq));
    let mut cleanup = TempFileGuard::new(tmp.clone());
    let raw = serde_json::to_string(data)?;
    fs::write(&tmp, raw)?;
    fs::rename(&tmp, path)?;
    cleanup.disarm();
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

    #[test]
    fn reduced_or_zero_ttl_invalidates_existing_entry() {
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-cache-ttl-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);

        let cache = PriceCache::load(dir.clone());
        let old_ts = now_unix().saturating_sub(15);
        {
            let mut guard = cache.entries.lock().unwrap();
            guard.insert(
                "gear_k".into(),
                CacheEntry {
                    result: sample_price(40.0),
                    inserted_at_unix: old_ts,
                    expires_at_unix: old_ts + 300,
                },
            );
        }

        // With 300s TTL it is fresh; lowering TTL to 10s or 0s immediately invalidates it.
        assert!(cache.get_with_ttl("gear_k", 300).is_some());
        assert!(cache.get_with_ttl("gear_k", 10).is_none());
        assert!(cache.get_with_ttl("gear_k", 0).is_none());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn failed_disk_persist_cleans_up_temp_file() {
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-cache-tmpclean-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        // Point destination path at a non-empty directory so `fs::rename` fails after `fs::write`.
        let bad_target = dir.join("price_cache.json");
        fs::create_dir_all(bad_target.join("blocker")).unwrap();
        assert!(persist_disk_cache(&bad_target, &DiskCache::default(), 7).is_err());

        let leftover_tmps: Vec<_> = fs::read_dir(&dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
            .collect();
        assert!(
            leftover_tmps.is_empty(),
            "temp files left behind on persist error: {leftover_tmps:?}"
        );

        let _ = fs::remove_dir_all(&dir);
    }
}
