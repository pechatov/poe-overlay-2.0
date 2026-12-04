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
use std::sync::Arc;
use std::time::{Duration, Instant};
use thiserror::Error;
use tokio::sync::{Mutex, RwLock};
use tracing::{info, warn};

const LEAGUE_DISCOVERY_TTL: Duration = Duration::from_secs(3600);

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
}

pub struct PricingEngine {
    /// HTTP client strictly without cookies — used ONLY for third-party APIs (poe.ninja).
    public_http: Client,
    /// HTTP client dedicated to official pathofexile.com endpoints (attaches POESESSID if set).
    trade2_http: Client,
    config: Config,
    resolved_league: RwLock<Option<(String, Instant)>>,
    /// Coalesces concurrent league auto-discovery calls into a single network request.
    league_fetch_lock: Mutex<()>,
    rate_limiter: Arc<RateLimiter>,
    cache: Arc<PriceCache>,
    ninja: ninja::CommodityPricer,
    trade2: trade2::Trade2Pricer,
}

impl PricingEngine {
    pub fn new(config: Config) -> Result<Self> {
        let cache_dir = Config::cache_dir();
        Self::new_with_shared(
            config,
            Arc::new(RateLimiter::new()),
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
        let public_headers = build_public_headers(&config);
        let trade2_headers = build_trade2_headers(&config);

        let public_http = Client::builder()
            .default_headers(public_headers)
            .timeout(Duration::from_secs(config.pricing.http_timeout_secs))
            .build()?;

        let trade2_http = Client::builder()
            .default_headers(trade2_headers)
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(config.pricing.http_timeout_secs))
            .build()?;

        let ninja = ninja::CommodityPricer::new(public_http.clone());
        let trade2 = trade2::Trade2Pricer::new(
            trade2_http.clone(),
            rate_limiter.clone(),
            stats_store,
            config.cache.stats_ttl_secs,
        );

        Ok(Self {
            public_http,
            trade2_http,
            config,
            resolved_league: RwLock::new(None),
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

    pub fn rate_limit_status(&self) -> RateLimitStatus {
        self.rate_limiter.status("trade2_search")
    }

    /// Non-blocking local league label for `ipc status` (never triggers network calls or waits on rate limits).
    pub async fn status_league_label(&self) -> String {
        if !self.config.league.eq_ignore_ascii_case("auto") && !self.config.league.is_empty() {
            return self.config.league.clone();
        }
        match *self.resolved_league.read().await {
            Some((ref name, fetched_at)) if fetched_at.elapsed() < LEAGUE_DISCOVERY_TTL => {
                name.clone()
            }
            Some((ref name, _)) => format!("{name} (stale)"),
            None => "auto (unresolved)".to_string(),
        }
    }

    pub async fn active_league(&self) -> String {
        self.active_league_cancellable(&RequestCancel::never())
            .await
            .unwrap_or_else(|_| "Standard".to_string())
    }

    pub async fn active_league_cancellable(&self, cancel: &RequestCancel) -> Result<String> {
        if !self.config.league.eq_ignore_ascii_case("auto") && !self.config.league.is_empty() {
            return Ok(self.config.league.clone());
        }
        if let Some((ref name, fetched_at)) = *self.resolved_league.read().await
            && fetched_at.elapsed() < LEAGUE_DISCOVERY_TTL
        {
            return Ok(name.clone());
        }

        // Coalesce concurrent discovery attempts (e.g. parallel `ipc status`) into a single probe.
        let _guard = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(PricingError::Cancelled.into()),
            g = self.league_fetch_lock.lock() => g,
        };
        let stale_fallback = {
            let guard = self.resolved_league.read().await;
            if let Some((ref name, fetched_at)) = *guard {
                if fetched_at.elapsed() < LEAGUE_DISCOVERY_TTL {
                    return Ok(name.clone());
                }
                Some(name.clone())
            } else {
                None
            }
        };
        if cancel.is_cancelled() {
            return Err(PricingError::Cancelled.into());
        }

        if let Ok(league) = ninja::discover_active_league_ninja(&self.public_http).await {
            info!(league = %league, "auto-detected active PoE 2 league via poe.ninja");
            *self.resolved_league.write().await = Some((league.clone(), Instant::now()));
            return Ok(league);
        }
        if cancel.is_cancelled() {
            return Err(PricingError::Cancelled.into());
        }
        match trade2::discover_active_league(
            &self.trade2_http,
            &self.rate_limiter,
            &self.config.realm,
            cancel,
        )
        .await
        {
            Ok(league) => {
                info!(league = %league, "auto-detected active PoE 2 league via trade2");
                *self.resolved_league.write().await = Some((league.clone(), Instant::now()));
                Ok(league)
            }
            Err(e) if e.is::<PricingError>() => Err(e),
            Err(e) => {
                let fallback = stale_fallback.unwrap_or_else(|| "Standard".to_string());
                warn!(error = %e, fallback = %fallback, "failed to refresh active league");
                Ok(fallback)
            }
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
        let league = self.active_league_cancellable(cancel).await?;
        let cache_key = pricing_cache_key(&self.config, &league, &item.hash, mode);

        if let Some(mut hit) = self.cache.get(&cache_key) {
            if let Some(stack) = item.stack_size
                && stack > 1
                && !hit.unpriced
            {
                hit.stack_total = Some(round2(hit.median * (stack as f64)));
            }
            return Ok(hit);
        }

        let mut result = if item.kind.is_commodity() {
            match self.ninja.lookup(item, &league, cancel).await {
                Ok(Some(res)) => res,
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

        // Never cache unpriced or incomplete outcomes so transient issues don't poison the cache.
        if !result.unpriced && !result.skip_cache {
            let ttl = if item.kind.is_commodity() {
                self.config.cache.currency_ttl_secs
            } else {
                self.config.cache.gear_ttl_secs
            };
            self.cache.insert(cache_key, result.clone(), ttl);
        }

        if let Some(stack) = item.stack_size
            && stack > 1
            && !result.unpriced
        {
            result.stack_total = Some(round2(result.median * (stack as f64)));
        }

        Ok(result)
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
        "v2:{}:{}:{}:{:?}:{:.3}:{:.3}:{}:{}",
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

    (round2(min), round2(median), round2(mean))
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

        let mut diff_max = base.clone();
        diff_max.pricing.max_listings = 5;
        let k4 = pricing_cache_key(&diff_max, "Runes of Aldur", "abc", SearchMode::Narrow);
        assert_ne!(k1, k4);
    }
}
