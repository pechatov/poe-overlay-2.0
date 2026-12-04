use crate::pricing::PriceResult;
use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::sync::Mutex;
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

/// TTL cache with in-memory map + lazy persistence to `~/.cache/poe-overlay/price_cache.json`.
pub struct PriceCache {
    path: PathBuf,
    entries: Mutex<HashMap<String, CacheEntry>>,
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
        let mut guard = self.entries.lock().unwrap();
        guard.insert(
            key,
            CacheEntry {
                result,
                expires_at_unix,
            },
        );
        // Prune expired entries occasionally.
        if guard.len() > 256 {
            let now = now_unix();
            guard.retain(|_, v| v.expires_at_unix > now);
        }
        let snapshot = DiskCache {
            entries: guard.clone(),
        };
        drop(guard);

        if let Err(e) = persist_disk_cache(&self.path, &snapshot) {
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

fn persist_disk_cache(path: &PathBuf, data: &DiskCache) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension("json.tmp");
    let raw = serde_json::to_string(data)?;
    fs::write(&tmp, raw)?;
    fs::rename(&tmp, path)?;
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

    #[test]
    fn round_trip_and_expiration() {
        let dir = std::env::temp_dir().join(format!("poe-overlay-cache-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);

        let cache = PriceCache::load(dir.clone());
        let sample = PriceResult {
            source: PriceSource::Poe2Scout,
            currency: "exalted".into(),
            min: 120.0,
            median: 125.0,
            mean: 126.0,
            total_listings: 42,
            listings: vec![],
            stack_total: None,
            trade_url: None,
            mode_used: "bulk".into(),
            cached: false,
            note: None,
        };
        cache.insert("k1".into(), sample.clone(), 60);
        assert_eq!(cache.len(), 1);
        let got = cache.get("k1").unwrap();
        assert!(got.cached);
        assert_eq!(got.median, 125.0);

        // Reload from disk.
        let reloaded = PriceCache::load(dir.clone());
        assert_eq!(reloaded.get("k1").unwrap().median, 125.0);

        // Expired entry returns None.
        cache.insert("expired".into(), sample, 0);
        assert!(cache.get("expired").is_none());

        let _ = fs::remove_dir_all(&dir);
    }
}
