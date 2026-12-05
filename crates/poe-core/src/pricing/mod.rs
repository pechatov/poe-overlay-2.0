pub mod ninja;
pub mod trade2;

use crate::cache::PriceCache;
use crate::config::{Config, SearchMode};
use crate::item::ParsedItem;
use crate::ratelimit::{RateLimitStatus, RateLimiter, RequestCancel};
use anyhow::Result;
use reqwest::Client;
use reqwest::header::{ACCEPT, COOKIE, HeaderMap, HeaderValue, USER_AGENT};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};
use thiserror::Error;
use tokio::sync::{Mutex, RwLock};
use tracing::{info, warn};

const LEAGUE_DISCOVERY_TTL: Duration = Duration::from_secs(3600);
/// Process-wide lock serializing read-modify-write of `resolved_leagues.json` across `PricingEngine`
/// generations (e.g. an older generation finishing discovery during/after `ipc reload`).
static LEAGUE_FILE_LOCK: StdMutex<()> = StdMutex::new(());
static LEAGUE_TMP_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Error)]
pub enum PricingError {
    #[error("price check cancelled")]
    Cancelled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PriceSource {
    PoeNinja,
    Poe2Scout,
    Trade2,
    Trade2Exchange,
}

impl PriceSource {
    pub fn label(&self) -> &'static str {
        match self {
            Self::PoeNinja => "poe.ninja",
            Self::Poe2Scout => "poe2scout",
            Self::Trade2 => "trade2",
            Self::Trade2Exchange => "trade2 exchange",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Listing {
    pub amount: f64,
    pub currency: String,
    pub account: String,
    pub indexed: String,
    /// Stack size of the listed lot when fetched from trade2 (used for per-unit normalization).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stack_size: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PriceResult {
    pub source: PriceSource,
    pub currency: String,
    pub min: f64,
    pub median: f64,
    pub mean: f64,
    /// Exact trade listing count (None for exchange/commodity sources that do not report listing counts).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_listings: Option<usize>,
    /// Reported exchange volume (e.g. from poe.ninja), kept distinct from listing counts.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exchange_volume: Option<usize>,
    /// Currency unit of `exchange_volume` (e.g. `core.primary` from poe.ninja), kept separate
    /// from `currency` because displayed prices may be converted while volume stays in primary units.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exchange_volume_currency: Option<String>,
    pub listings: Vec<Listing>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stack_total: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trade_url: Option<String>,
    pub mode_used: String,
    pub cached: bool,
    /// True when no reliable numeric price could be computed (e.g. unpriced listings or insufficient filters).
    #[serde(default)]
    pub unpriced: bool,
    /// Internal flag preventing transient/incomplete results from being written to PriceCache.
    #[serde(skip)]
    pub skip_cache: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// Confirmed league used to price this item.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub league: Option<String>,
    /// True when league auto-detection refresh failed and a previously confirmed league was reused.
    #[serde(default)]
    pub league_stale: bool,
}

impl PriceResult {
    /// Returns true only when this result carries a usable numeric quote with a known currency.
    pub fn has_numeric_quote(&self) -> bool {
        !self.unpriced
            && self.total_listings != Some(0)
            && !self.currency.is_empty()
            && self.median > 0.0
            && self.median.is_finite()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedLeague {
    pub name: String,
    pub stale: bool,
}

pub struct PricingEngine {
    /// HTTP client strictly without cookies — used ONLY for third-party APIs (poe.ninja).
    public_http: Client,
    /// HTTP client dedicated to official pathofexile.com endpoints (attaches POESESSID if set).
    trade2_http: Client,
    config: Config,
    /// `(league_name, Option<in_memory_fetched_at>)`. `Some(t)` was confirmed in this process
    /// (fresh until `LEAGUE_DISCOVERY_TTL`); `None` was loaded from `resolved_leagues.json` on
    /// disk so an offline restart with `league = "auto"` can still read fresh `PriceCache` entries
    /// (marked `league_stale = true`) if online refresh fails.
    resolved_league: RwLock<Option<(String, Option<Instant>)>>,
    league_cache_path: Option<PathBuf>,
    /// Coalesces concurrent league auto-discovery calls into a single network request.
    league_fetch_lock: Mutex<()>,
    rate_limiter: Arc<RateLimiter>,
    cache: Arc<PriceCache>,
    ninja: ninja::CommodityPricer,
    trade2: trade2::Trade2Pricer,
}

impl PricingEngine {
    pub fn new(config: Config) -> Result<Self> {
        let cache_dir = Config::cache_dir()?;
        Self::new_with_shared(
            config,
            Arc::new(RateLimiter::load(cache_dir.clone())),
            Arc::new(PriceCache::load(cache_dir.clone())),
            Arc::new(trade2::Trade2StatsStore::new(cache_dir)),
        )
    }

    pub fn new_with_shared(
        config: Config,
        rate_limiter: Arc<RateLimiter>,
        cache: Arc<PriceCache>,
        stats_store: Arc<trade2::Trade2StatsStore>,
    ) -> Result<Self> {
        let http_timeout = Duration::from_secs(config.pricing.http_timeout_secs);
        let public_headers = build_public_headers(&config);
        let trade2_headers = build_trade2_headers(&config);

        let public_http = Client::builder()
            .default_headers(public_headers)
            .timeout(http_timeout)
            .build()?;

        let trade2_http = Client::builder()
            .default_headers(trade2_headers)
            .redirect(reqwest::redirect::Policy::none())
            .timeout(http_timeout)
            .build()?;

        let ninja = ninja::CommodityPricer::new(
            public_http.clone(),
            Duration::from_secs(config.cache.currency_ttl_secs),
        );
        // Pin this client's exact `http_timeout` into `Trade2Pricer` instead of mutating the
        // shared `RateLimiter`, so a concurrent config reload never shortens crash-recovery
        // deadlines for requests issued by an older `PricingEngine` generation.
        let trade2 = trade2::Trade2Pricer::new(
            trade2_http.clone(),
            rate_limiter.clone(),
            stats_store,
            config.cache.stats_ttl_secs,
            http_timeout,
        );

        let league_cache_path = cache.cache_dir().map(|d| d.join("resolved_leagues.json"));
        let persisted_league = if config.league.eq_ignore_ascii_case("auto") || config.league.is_empty() {
            league_cache_path
                .as_deref()
                .and_then(|p| load_persisted_league_for_realm(p, &config.realm))
                .map(|name| (name, None))
        } else {
            None
        };

        Ok(Self {
            public_http,
            trade2_http,
            config,
            resolved_league: RwLock::new(persisted_league),
            league_cache_path,
            league_fetch_lock: Mutex::new(()),
            rate_limiter,
            cache,
            ninja,
            trade2,
        })
    }

    pub fn cache_len(&self) -> usize {
        self.cache.len()
    }

    /// Snapshot the confirmed auto-detected league and its discovery timestamp so an `ipc reload`
    /// that keeps the same `(realm, league)` setting can carry it over without hitting the network.
    pub async fn export_resolved_league(&self) -> Option<(String, String, String, Option<Instant>)> {
        let guard = self.resolved_league.read().await;
        guard.as_ref().map(|(name, fetched_at)| {
            (
                self.config.realm.clone(),
                self.config.league.clone(),
                name.clone(),
                *fetched_at,
            )
        })
    }

    /// Restore a previously confirmed auto-detected league when `(realm, league)` is unchanged.
    pub async fn import_resolved_league(
        &self,
        prev: Option<(String, String, String, Option<Instant>)>,
    ) {
        if let Some((prev_realm, prev_league_cfg, resolved_name, fetched_at)) = prev
            && prev_realm.eq_ignore_ascii_case(&self.config.realm)
            && prev_league_cfg.eq_ignore_ascii_case(&self.config.league)
        {
            *self.resolved_league.write().await = Some((resolved_name, fetched_at));
        }
    }

    async fn record_confirmed_league(&self, league: &str) {
        *self.resolved_league.write().await = Some((league.to_string(), Some(Instant::now())));
        if let Some(ref path) = self.league_cache_path {
            save_persisted_league_for_realm(path, &self.config.realm, league);
        }
    }

    pub fn rate_limit_status(&self) -> RateLimitStatus {
        self.rate_limiter.status("trade2_search")
    }

    /// Non-blocking local league label for `ipc status` (never triggers network calls or waits on rate limits).
    pub async fn status_league_label(&self) -> String {
        if !self.config.league.eq_ignore_ascii_case("auto") && !self.config.league.is_empty() {
            return self.config.league.clone();
        }
        match *self.resolved_league.read().await {
            Some((ref name, Some(fetched_at))) if fetched_at.elapsed() < LEAGUE_DISCOVERY_TTL => {
                name.clone()
            }
            Some((ref name, _)) => format!("{name} (stale)"),
            None => "auto (unresolved)".to_string(),
        }
    }

    pub async fn active_league(&self) -> Result<ResolvedLeague> {
        self.active_league_cancellable(&RequestCancel::never()).await
    }

    pub async fn active_league_cancellable(&self, cancel: &RequestCancel) -> Result<ResolvedLeague> {
        if !self.config.league.eq_ignore_ascii_case("auto") && !self.config.league.is_empty() {
            return Ok(ResolvedLeague {
                name: self.config.league.clone(),
                stale: false,
            });
        }
        if let Some((ref name, Some(fetched_at))) = *self.resolved_league.read().await
            && fetched_at.elapsed() < LEAGUE_DISCOVERY_TTL
        {
            return Ok(ResolvedLeague {
                name: name.clone(),
                stale: false,
            });
        }

        // Coalesce concurrent discovery attempts into a single probe.
        let _guard = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(PricingError::Cancelled.into()),
            g = self.league_fetch_lock.lock() => g,
        };
        let stale_fallback = {
            let guard = self.resolved_league.read().await;
            if let Some((ref name, fetched_at)) = *guard {
                if fetched_at.is_some_and(|t| t.elapsed() < LEAGUE_DISCOVERY_TTL) {
                    return Ok(ResolvedLeague {
                        name: name.clone(),
                        stale: false,
                    });
                }
                Some(name.clone())
            } else {
                None
            }
        };
        if cancel.is_cancelled() {
            return Err(PricingError::Cancelled.into());
        }

        if ninja_supports_realm(&self.config.realm) {
            // Make public poe.ninja league discovery immediately cancellable so a cancelled check
            // never holds `league_fetch_lock` until HTTP timeout and blocks subsequent price-checks.
            let ninja_res = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(PricingError::Cancelled.into()),
                res = ninja::discover_active_league_ninja(&self.public_http) => res,
            };
            if let Ok(league) = ninja_res {
                info!(league = %league, "auto-detected active PoE 2 league via poe.ninja");
                self.record_confirmed_league(&league).await;
                return Ok(ResolvedLeague {
                    name: league,
                    stale: false,
                });
            }
        }
        if cancel.is_cancelled() {
            return Err(PricingError::Cancelled.into());
        }
        match trade2::discover_active_league(
            &self.trade2_http,
            &self.rate_limiter,
            &self.config.realm,
            Duration::from_secs(self.config.pricing.http_timeout_secs),
            cancel,
        )
        .await
        {
            Ok(league) => {
                info!(league = %league, "auto-detected active PoE 2 league via trade2");
                self.record_confirmed_league(&league).await;
                Ok(ResolvedLeague {
                    name: league,
                    stale: false,
                })
            }
            Err(e) if e.is::<PricingError>() => Err(e),
            Err(e) => resolve_league_discovery_failure(stale_fallback, e),
        }
    }

    /// Return any locally known league (explicit config, fresh in-memory, or persisted on disk)
    /// WITHOUT performing network requests or waiting on rate limits.
    async fn local_known_league(&self) -> Option<ResolvedLeague> {
        if !self.config.league.eq_ignore_ascii_case("auto") && !self.config.league.is_empty() {
            return Some(ResolvedLeague {
                name: self.config.league.clone(),
                stale: false,
            });
        }
        match *self.resolved_league.read().await {
            Some((ref name, Some(fetched_at))) if fetched_at.elapsed() < LEAGUE_DISCOVERY_TTL => {
                Some(ResolvedLeague {
                    name: name.clone(),
                    stale: false,
                })
            }
            Some((ref name, _)) => Some(ResolvedLeague {
                name: name.clone(),
                stale: true,
            }),
            None => None,
        }
    }

    pub async fn price_item(
        &self,
        item: &ParsedItem,
        requested_mode: Option<SearchMode>,
        cancel: &RequestCancel,
    ) -> Result<PriceResult> {
        if cancel.is_cancelled() {
            return Err(PricingError::Cancelled.into());
        }

        let mode = requested_mode.unwrap_or(self.config.pricing.default_mode);

        // Unidentified Unique/Rare/Magic gear (and nameless Uniques) can never be priced reliably;
        // reject them locally BEFORE any league discovery, stat fetch, or rate-limit wait so
        // offline checks and active GGG `Retry-After` pauses return immediately.
        if !item.kind.is_commodity() {
            let unpriced_note = if item.rarity == crate::item::ItemRarity::Unique
                && (item.unidentified || item.name.is_none())
            {
                Some("Unidentified unique item: identify before price-checking")
            } else if item.unidentified
                && matches!(
                    item.rarity,
                    crate::item::ItemRarity::Rare | crate::item::ItemRarity::Magic
                )
            {
                Some("Unidentified item: identify before price-checking")
            } else {
                None
            };
            if let Some(note) = unpriced_note {
                let local_league = self.local_known_league().await;
                return Ok(PriceResult {
                    source: PriceSource::Trade2,
                    currency: String::new(),
                    min: 0.0,
                    median: 0.0,
                    mean: 0.0,
                    total_listings: Some(0),
                    exchange_volume: None,
                    exchange_volume_currency: None,
                    listings: vec![],
                    stack_total: None,
                    trade_url: None,
                    mode_used: format!("{mode:?}").to_ascii_lowercase(),
                    cached: false,
                    unpriced: true,
                    skip_cache: true,
                    note: Some(note.into()),
                    league: local_league.as_ref().map(|l| l.name.clone()),
                    league_stale: local_league.as_ref().is_some_and(|l| l.stale),
                });
            }
        }

        let ttl = if item.kind.is_commodity() {
            self.config.cache.currency_ttl_secs
        } else {
            self.config.cache.gear_ttl_secs
        };

        // Fast path: if we already know a league locally (explicit, fresh in memory, or persisted
        // on disk from a previous run), check `PriceCache` BEFORE triggering network league
        // discovery so a fresh local quote is served immediately even while offline or during a
        // restored GGG `Retry-After` pause.
        if let Some(local) = self.local_known_league().await {
            let local_key = pricing_cache_key(&self.config, &local.name, &item.hash, mode);
            if let Some(mut hit) = self.cache.get_with_ttl(&local_key, ttl) {
                hit.league = Some(local.name);
                hit.league_stale = local.stale;
                apply_stack_total(&mut hit, item.stack_size);
                return Ok(hit);
            }
        }

        let resolved_league = self.active_league_cancellable(cancel).await?;
        let league = resolved_league.name;
        let league_stale = resolved_league.stale;
        let cache_key = pricing_cache_key(&self.config, &league, &item.hash, mode);

        if let Some(mut hit) = self.cache.get_with_ttl(&cache_key, ttl) {
            hit.league = Some(league);
            hit.league_stale = league_stale;
            apply_stack_total(&mut hit, item.stack_size);
            return Ok(hit);
        }

        let mut cache_origin: Option<(u64, u64)> = None;
        let mut result = if item.kind.is_commodity() && ninja_supports_realm(&self.config.realm) {
            match self.ninja.lookup_with_origin(item, &league, cancel).await {
                Ok(Some((res, origin_unix, snap_ttl))) => {
                    cache_origin = Some((origin_unix, snap_ttl));
                    res
                }
                Ok(None) => {
                    self.trade2
                        .price_item(item, &league, &self.config, mode, cancel)
                        .await?
                }
                Err(e) if e.is::<PricingError>() => return Err(e),
                Err(e) => {
                    warn!(error = %e, item = %item.base_type, "commodity API lookup failed; falling back to trade2");
                    self.trade2
                        .price_item(item, &league, &self.config, mode, cancel)
                        .await?
                }
            }
        } else {
            self.trade2
                .price_item(item, &league, &self.config, mode, cancel)
                .await?
        };

        if cancel.is_cancelled() {
            return Err(PricingError::Cancelled.into());
        }

        result.league = Some(league);
        result.league_stale = league_stale;
        apply_stack_total(&mut result, item.stack_size);

        // Never cache unpriced or incomplete outcomes so transient issues don't poison the cache.
        if !result.unpriced && !result.skip_cache && ttl > 0 {
            if let Some((origin_unix, snap_ttl)) = cache_origin {
                self.cache
                    .insert_with_origin(cache_key, result.clone(), origin_unix, snap_ttl.min(ttl));
            } else {
                self.cache.insert(cache_key, result.clone(), ttl);
            }
        }

        Ok(result)
    }
}

fn resolve_league_discovery_failure(
    stale_fallback: Option<String>,
    err: anyhow::Error,
) -> Result<ResolvedLeague> {
    if let Some(prev) = stale_fallback {
        warn!(error = %err, league = %prev, "failed to refresh active league; reusing previously confirmed league (stale)");
        Ok(ResolvedLeague {
            name: prev,
            stale: true,
        })
    } else {
        anyhow::bail!(
            "cannot auto-detect active PoE 2 league ({err}); set `league = \"<League Name>\"` explicitly in config.toml"
        );
    }
}

/// poe.ninja only tracks the PC trade realm; console realms must use the official trade2 API.
fn ninja_supports_realm(realm: &str) -> bool {
    realm == "poe2"
}

/// Keeps full precision: positive totals below 0.005 must not round to 0 before display.
fn apply_stack_total(result: &mut PriceResult, stack_size: Option<u32>) {
    result.stack_total = if result.has_numeric_quote() {
        stack_size.map(|s| result.median * (s as f64))
    } else {
        None
    };
}

fn load_persisted_league_for_realm(path: &Path, realm: &str) -> Option<String> {
    let _guard = LEAGUE_FILE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let raw = fs::read_to_string(path).ok()?;
    let map: HashMap<String, String> = serde_json::from_str(&raw).ok()?;
    let key = realm.trim().to_ascii_lowercase();
    map.get(&key)
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn save_persisted_league_for_realm(path: &Path, realm: &str, league: &str) {
    let _guard = LEAGUE_FILE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let mut map: HashMap<String, String> = fs::read_to_string(path)
        .ok()
        .and_then(|raw| serde_json::from_str(&raw).ok())
        .unwrap_or_default();
    map.insert(realm.trim().to_ascii_lowercase(), league.trim().to_string());
    if let Some(parent) = path.parent() {
        let _ = fs::create_dir_all(parent);
    }
    let seq = LEAGUE_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = path.with_extension(format!("json.tmp.{}.{seq}", std::process::id()));
    if let Ok(bytes) = serde_json::to_vec(&map) {
        if let Err(e) = fs::write(&tmp, bytes) {
            let _ = fs::remove_file(&tmp);
            warn!(error = %e, path = %path.display(), "failed to write resolved league temp file");
            return;
        }
        let _ = fs::set_permissions(&tmp, fs::Permissions::from_mode(0o600));
        if let Err(e) = fs::rename(&tmp, path) {
            let _ = fs::remove_file(&tmp);
            warn!(error = %e, path = %path.display(), "failed to persist resolved league");
        }
    }
}

/// Build a cache key incorporating all search-affecting config settings so `ReloadConfig`
/// automatically invalidates incompatible cached estimates.
pub fn pricing_cache_key(
    config: &Config,
    league: &str,
    item_hash: &str,
    mode: SearchMode,
) -> String {
    format!(
        "v3:{}:{}:{}:{:?}:{}:{}:{}:{}",
        config.realm,
        league,
        item_hash,
        mode,
        config.pricing.narrow_stat_factor,
        config.pricing.wide_stat_factor,
        config.pricing.max_listings,
        config.pricing.min_listings_before_widen,
    )
}

fn build_public_headers(config: &Config) -> HeaderMap {
    let mut headers = HeaderMap::new();
    if let Ok(ua) = HeaderValue::from_str(&config.user_agent) {
        headers.insert(USER_AGENT, ua);
    }
    headers.insert(ACCEPT, HeaderValue::from_static("application/json"));
    headers
}

fn build_trade2_headers(config: &Config) -> HeaderMap {
    let mut headers = build_public_headers(config);
    if let Some(sess) = &config.poesessid {
        let trimmed = sess.trim();
        if !trimmed.is_empty()
            && let Ok(val) = HeaderValue::from_str(&format!("POESESSID={trimmed}"))
        {
            headers.insert(COOKIE, val);
        }
    }
    headers
}

/// Trim extreme low/high outliers and compute (min, median, mean).
pub fn summarize_prices(mut values: Vec<f64>) -> (f64, f64, f64) {
    if values.is_empty() {
        return (0.0, 0.0, 0.0);
    }
    values.sort_by(f64::total_cmp);

    let slice: &[f64] = if values.len() >= 6 {
        let trim = (values.len() / 6).max(1);
        &values[trim..values.len() - trim]
    } else if values.len() >= 4 {
        &values[1..]
    } else {
        &values[..]
    };

    let min = slice.first().copied().unwrap_or(0.0);
    let mid = slice.len() / 2;
    let median = if slice.len() % 2 == 1 {
        slice[mid]
    } else {
        (slice[mid - 1] + slice[mid]) * 0.5
    };
    let mean = slice.iter().sum::<f64>() / (slice.len() as f64);

    // Keep full floating-point precision so sub-0.01 unit prices (e.g. 1/300 exalted) are not
    // zeroed out before `stack_total` multiplication; UI handles display rounding.
    (min, median, mean)
}

pub fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn summarize_trims_price_fixers() {
        let (min, med, _mean) = summarize_prices(vec![1.0, 10.0, 11.0, 12.0, 12.0, 15.0, 500.0]);
        assert_eq!(min, 10.0);
        assert_eq!(med, 12.0);
    }

    #[test]
    fn poesessid_never_attached_to_public_client_headers() {
        let cfg = Config {
            poesessid: Some("secret_session_token".into()),
            ..Config::default()
        };
        let public = build_public_headers(&cfg);
        assert!(public.get(COOKIE).is_none());

        let ggg = build_trade2_headers(&cfg);
        assert_eq!(
            ggg.get(COOKIE).and_then(|v| v.to_str().ok()),
            Some("POESESSID=secret_session_token")
        );
    }

    #[test]
    fn cache_key_changes_when_realm_or_pricing_params_change() {
        let base = Config::default();
        let k1 = pricing_cache_key(&base, "Runes of Aldur", "abc", SearchMode::Narrow);

        let mut diff_realm = base.clone();
        diff_realm.realm = "sony".into();
        let k2 = pricing_cache_key(&diff_realm, "Runes of Aldur", "abc", SearchMode::Narrow);
        assert_ne!(k1, k2);

        let mut diff_factor = base.clone();
        diff_factor.pricing.narrow_stat_factor = 0.95;
        let k3 = pricing_cache_key(&diff_factor, "Runes of Aldur", "abc", SearchMode::Narrow);
        assert_ne!(k1, k3);

        let mut near_factor = base.clone();
        near_factor.pricing.narrow_stat_factor = 0.8499;
        let k_near = pricing_cache_key(&near_factor, "Runes of Aldur", "abc", SearchMode::Narrow);
        assert_ne!(k1, k_near, "factors differing below 1e-3 must not share a cache key");

        let mut diff_max = base.clone();
        diff_max.pricing.max_listings = 5;
        let k4 = pricing_cache_key(&diff_max, "Runes of Aldur", "abc", SearchMode::Narrow);
        assert_ne!(k1, k4);
    }

    #[test]
    fn poe_ninja_is_used_only_for_pc_realm() {
        assert!(ninja_supports_realm(&Config::default().realm));
        assert!(!ninja_supports_realm("xbox"));
        assert!(!ninja_supports_realm("sony"));
    }

    #[test]
    fn league_discovery_failure_without_confirmed_league_errors_instead_of_standard() {
        let err = resolve_league_discovery_failure(None, anyhow::anyhow!("offline")).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("config.toml"));
        assert!(!msg.contains("Standard"));

        let stale = resolve_league_discovery_failure(
            Some("Runes of Aldur".into()),
            anyhow::anyhow!("offline"),
        )
        .unwrap();
        assert_eq!(stale.name, "Runes of Aldur");
        assert!(stale.stale);
    }

    #[test]
    fn empty_listings_never_computes_zero_stack_total() {
        let mut empty = PriceResult {
            source: PriceSource::Trade2,
            currency: String::new(),
            min: 0.0,
            median: 0.0,
            mean: 0.0,
            total_listings: Some(0),
            exchange_volume: None,
            exchange_volume_currency: None,
            listings: vec![],
            stack_total: None,
            trade_url: None,
            mode_used: "narrow".into(),
            cached: false,
            unpriced: false,
            skip_cache: false,
            note: Some("No matching listings found".into()),
            league: Some("Runes of Aldur".into()),
            league_stale: false,
        };
        apply_stack_total(&mut empty, Some(10));
        assert_eq!(empty.stack_total, None);

        empty.currency = "exalted".into();
        empty.total_listings = Some(5);
        empty.median = 2.5;
        apply_stack_total(&mut empty, Some(10));
        assert_eq!(empty.stack_total, Some(25.0));
    }

    #[test]
    fn cheap_stack_unit_price_preserves_precision_for_stack_total() {
        let unit = 1.0 / 300.0;
        let (min, median, mean) = summarize_prices(vec![unit, unit, unit]);
        assert!(min > 0.0 && median > 0.0 && mean > 0.0);

        let mut res = PriceResult {
            source: PriceSource::Trade2,
            currency: "exalted".into(),
            min,
            median,
            mean,
            total_listings: Some(3),
            exchange_volume: None,
            exchange_volume_currency: None,
            listings: vec![],
            stack_total: None,
            trade_url: None,
            mode_used: "narrow".into(),
            cached: false,
            unpriced: false,
            skip_cache: false,
            note: None,
            league: Some("Runes of Aldur".into()),
            league_stale: false,
        };
        assert!(res.has_numeric_quote());
        apply_stack_total(&mut res, Some(300));
        assert!((res.stack_total.unwrap() - 1.0).abs() < 1e-9);
    }

    #[test]
    fn tiny_positive_stack_total_is_not_rounded_to_zero() {
        let mut res = PriceResult {
            source: PriceSource::Trade2,
            currency: "exalted".into(),
            min: 0.001,
            median: 0.001,
            mean: 0.001,
            total_listings: Some(3),
            exchange_volume: None,
            exchange_volume_currency: None,
            listings: vec![],
            stack_total: None,
            trade_url: None,
            mode_used: "narrow".into(),
            cached: true,
            unpriced: false,
            skip_cache: false,
            note: None,
            league: Some("Runes of Aldur".into()),
            league_stale: false,
        };
        apply_stack_total(&mut res, Some(2));
        let total = res.stack_total.expect("numeric quote yields a stack total");
        assert!(total > 0.0 && total < 0.005);
        assert!((total - 0.002).abs() < 1e-12);
    }

    #[tokio::test]
    async fn reload_preserves_resolved_league_for_offline_cache_reads_when_unchanged() {
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-reload-league-test-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let rl = Arc::new(RateLimiter::new());
        let cache = Arc::new(PriceCache::load(dir.clone()));
        let stats = Arc::new(trade2::Trade2StatsStore::new(dir.clone()));

        let mut cfg1 = Config::default();
        cfg1.league = "auto".into();
        cfg1.realm = "poe2".into();
        cfg1.pricing.http_timeout_secs = 1;

        let engine1 =
            PricingEngine::new_with_shared(cfg1.clone(), rl.clone(), cache.clone(), stats.clone())
                .unwrap();
        engine1.record_confirmed_league("Runes of Aldur").await;

        let item = crate::item::parse_item(
            "Item Class: Currency\nRarity: Currency\nDivine Orb\n--------\nStack Size: 1/20",
        )
        .unwrap();
        let key = pricing_cache_key(&cfg1, "Runes of Aldur", &item.hash, SearchMode::Narrow);
        cache.insert(
            key,
            PriceResult {
                source: PriceSource::PoeNinja,
                currency: "exalted".into(),
                min: 200.0,
                median: 205.0,
                mean: 205.0,
                total_listings: None,
                exchange_volume: Some(100),
                exchange_volume_currency: Some("exalted".into()),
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
            },
            60,
        );

        // Reload changes only `overlay.renderer` (same `realm` and `league = "auto"`), using an
        // offline client (unreachable proxy) to prove no network league discovery runs.
        let mut cfg2 = cfg1.clone();
        cfg2.overlay.renderer = "gl".into();
        let mut engine2 =
            PricingEngine::new_with_shared(cfg2.clone(), rl.clone(), cache.clone(), stats.clone())
                .unwrap();
        let offline = Client::builder()
            .proxy(reqwest::Proxy::all("http://127.0.0.1:1").unwrap())
            .timeout(Duration::from_millis(100))
            .build()
            .unwrap();
        engine2.public_http = offline.clone();
        engine2.trade2_http = offline;
        engine2
            .import_resolved_league(engine1.export_resolved_league().await)
            .await;

        let res = engine2
            .price_item(&item, None, &RequestCancel::never())
            .await
            .expect("cached quote must still be served offline after renderer-only reload");
        assert!(res.cached);
        assert_eq!(res.league.as_deref(), Some("Runes of Aldur"));

        // If `realm` changes on reload, the previous league must NOT be imported.
        let mut cfg3 = cfg1.clone();
        cfg3.realm = "sony".into();
        let engine3 = PricingEngine::new_with_shared(cfg3, rl.clone(), cache.clone(), stats.clone()).unwrap();
        engine3
            .import_resolved_league(engine1.export_resolved_league().await)
            .await;
        assert!(engine3.resolved_league.read().await.is_none());

        // Simulating a full daemon restart WITHOUT `import_resolved_league`, WITHOUT network, AND
        // WITH a restored 60s GGG `Retry-After` active: a brand-new PricingEngine must serve the
        // fresh disk PriceCache entry IMMEDIATELY (without waiting for the 60s pause) marked
        // `league_stale = true`.
        let paused_rl = Arc::new(RateLimiter::new());
        let mut h429 = HeaderMap::new();
        h429.insert(
            reqwest::header::HeaderName::from_static("retry-after"),
            HeaderValue::from_static("60"),
        );
        paused_rl.update_from_headers("trade2_data", &h429, 429);

        let mut restarted = PricingEngine::new_with_shared(
            cfg1,
            paused_rl,
            Arc::new(PriceCache::load(dir.clone())),
            Arc::new(trade2::Trade2StatsStore::new(dir.clone())),
        )
        .unwrap();
        let offline2 = Client::builder()
            .proxy(reqwest::Proxy::all("http://127.0.0.1:1").unwrap())
            .timeout(Duration::from_millis(100))
            .build()
            .unwrap();
        restarted.public_http = offline2.clone();
        restarted.trade2_http = offline2;

        let started = Instant::now();
        let res_restart = restarted
            .price_item(&item, None, &RequestCancel::never())
            .await
            .expect("offline restart with league = \"auto\" must immediately serve fresh disk cache");
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "fresh disk cache must not wait for 60s Retry-After during league refresh: {:?}",
            started.elapsed()
        );
        assert!(res_restart.cached);
        assert_eq!(res_restart.league.as_deref(), Some("Runes of Aldur"));
        assert!(
            res_restart.league_stale,
            "persisted league reused before refresh must be marked league_stale"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn ninja_quote_persists_with_original_ttl_and_survives_offline_restart() {
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-ninja-persist-test-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let mut cfg = Config::default();
        cfg.league = "Runes of Aldur".into();
        cfg.realm = "poe2".into();
        cfg.cache.currency_ttl_secs = 60;

        let rl = Arc::new(RateLimiter::new());
        let cache = Arc::new(PriceCache::load(dir.clone()));
        let stats = Arc::new(trade2::Trade2StatsStore::new(dir.clone()));
        let engine = PricingEngine::new_with_shared(cfg.clone(), rl.clone(), cache, stats).unwrap();

        // Populate ninja's in-memory category snapshot with a quote fetched 20s ago.
        engine
            .ninja
            .seed_snapshot_for_test(
                "Runes of Aldur",
                "Currency",
                Instant::now() - Duration::from_secs(20),
                "divine orb",
                215.0,
            )
            .await;

        let item = crate::item::parse_item(
            "Item Class: Currency\nRarity: Currency\nDivine Orb\n--------\nStack Size: 1/20",
        )
        .unwrap();

        let live = engine
            .price_item(&item, None, &RequestCancel::never())
            .await
            .expect("live ninja snapshot lookup should succeed");
        assert!(!live.cached);
        assert!(!live.skip_cache, "fresh poe.ninja quote must be persisted to PriceCache");
        assert!((live.median - 215.0).abs() < 1e-6);

        // Simulate offline daemon restart: a fresh PricingEngine with unreachable HTTP clients
        // must serve the persisted poe.ninja quote from disk!
        let mut restarted = PricingEngine::new_with_shared(
            cfg.clone(),
            rl,
            Arc::new(PriceCache::load(dir.clone())),
            Arc::new(trade2::Trade2StatsStore::new(dir.clone())),
        )
        .unwrap();
        let offline = Client::builder()
            .proxy(reqwest::Proxy::all("http://127.0.0.1:1").unwrap())
            .timeout(Duration::from_millis(100))
            .build()
            .unwrap();
        restarted.public_http = offline.clone();
        restarted.trade2_http = offline;

        let after_restart = restarted
            .price_item(&item, None, &RequestCancel::never())
            .await
            .expect("fresh poe.ninja quote must survive offline daemon restart");
        assert!(after_restart.cached);
        assert!((after_restart.median - 215.0).abs() < 1e-6);

        // Because original fetch time (20s ago) was preserved, shrinking TTL to 15s immediately
        // expires the entry (proving disk persistence did NOT extend the original TTL!).
        let key = pricing_cache_key(&cfg, "Runes of Aldur", &item.hash, SearchMode::Narrow);
        assert!(
            restarted.cache.get_with_ttl(&key, 15).is_none(),
            "persisting a 20s-old poe.ninja quote must not extend its TTL past original fetch time"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn unidentified_item_is_rejected_locally_without_league_discovery_or_rate_limit_wait() {
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-unid-local-test-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let mut cfg = Config::default();
        cfg.league = "auto".into();
        cfg.realm = "poe2".into();

        // Active 60s Retry-After on `trade2_data` + unreachable HTTP proxy + NO persisted league.
        let rl = Arc::new(RateLimiter::new());
        let mut h = reqwest::header::HeaderMap::new();
        h.insert("retry-after", "60".parse().unwrap());
        rl.update_from_headers("trade2_data", &h, 429);

        let mut engine = PricingEngine::new_with_shared(
            cfg,
            rl,
            Arc::new(PriceCache::load(dir.clone())),
            Arc::new(trade2::Trade2StatsStore::new(dir.clone())),
        )
        .unwrap();
        let offline = Client::builder()
            .proxy(reqwest::Proxy::all("http://127.0.0.1:1").unwrap())
            .timeout(Duration::from_millis(100))
            .build()
            .unwrap();
        engine.public_http = offline.clone();
        engine.trade2_http = offline;

        let unid_rare = crate::item::parse_item(
            "Item Class: Rings\nRarity: Rare\nGold Ring\n--------\nItem Level: 75\n--------\n+12% to Rarity of Items found (implicit)\n--------\nUnidentified",
        )
        .unwrap();
        let unid_unique = crate::item::parse_item(
            "Item Class: Rings\nRarity: Unique\nGold Ring\n--------\nItem Level: 75\n--------\nUnidentified",
        )
        .unwrap();

        let started = Instant::now();
        let rare_res = engine
            .price_item(&unid_rare, None, &RequestCancel::never())
            .await
            .expect("unidentified rare must be rejected locally without league discovery");
        let unique_res = engine
            .price_item(&unid_unique, None, &RequestCancel::never())
            .await
            .expect("unidentified unique must be rejected locally without league discovery");

        assert!(
            started.elapsed() < Duration::from_millis(500),
            "unidentified rejection must not hit network or wait on Retry-After: {:?}",
            started.elapsed()
        );
        assert!(rare_res.unpriced && rare_res.skip_cache);
        assert!(
            rare_res
                .note
                .as_deref()
                .unwrap_or("")
                .contains("identify before price-checking")
        );
        assert!(unique_res.unpriced && unique_res.skip_cache);
        assert!(
            unique_res
                .note
                .as_deref()
                .unwrap_or("")
                .contains("identify before price-checking")
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}
