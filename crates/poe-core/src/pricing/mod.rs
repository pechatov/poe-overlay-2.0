pub mod ninja;
pub mod trade2;

use crate::cache::PriceCache;
use crate::config::{Config, SearchMode};
use crate::item::ParsedItem;
use crate::ratelimit::{RateLimitStatus, RateLimiter};
use anyhow::Result;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;
use tracing::{info, warn};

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
    pub total_listings: usize,
    pub listings: Vec<Listing>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stack_total: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trade_url: Option<String>,
    pub mode_used: String,
    pub cached: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

pub struct PricingEngine {
    http: Client,
    config: Config,
    resolved_league: RwLock<Option<String>>,
    rate_limiter: Arc<RateLimiter>,
    cache: Arc<PriceCache>,
    ninja: ninja::CommodityPricer,
    trade2: trade2::Trade2Pricer,
}

impl PricingEngine {
    pub fn new(config: Config) -> Result<Self> {
        let mut headers = reqwest::header::HeaderMap::new();
        if let Ok(ua) = reqwest::header::HeaderValue::from_str(&config.user_agent) {
            headers.insert(reqwest::header::USER_AGENT, ua);
        }
        headers.insert(
            reqwest::header::ACCEPT,
            reqwest::header::HeaderValue::from_static("application/json"),
        );
        if let Some(sess) = &config.poesessid
            && !sess.trim().is_empty()
            && let Ok(val) = reqwest::header::HeaderValue::from_str(&format!("POESESSID={sess}"))
        {
            headers.insert(reqwest::header::COOKIE, val);
        }

        let http = Client::builder()
            .default_headers(headers)
            .timeout(Duration::from_secs(config.pricing.http_timeout_secs))
            .build()?;

        let rate_limiter = Arc::new(RateLimiter::new());
        let cache = Arc::new(PriceCache::load(Config::cache_dir()));
        let ninja = ninja::CommodityPricer::new(http.clone());
        let trade2 = trade2::Trade2Pricer::new(
            http.clone(),
            rate_limiter.clone(),
            Config::cache_dir(),
            config.cache.stats_ttl_secs,
        );

        Ok(Self {
            http,
            config,
            resolved_league: RwLock::new(None),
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

    pub async fn active_league(&self) -> String {
        if !self.config.league.eq_ignore_ascii_case("auto") && !self.config.league.is_empty() {
            return self.config.league.clone();
        }
        if let Some(cached) = self.resolved_league.read().await.clone() {
            return cached;
        }
        if let Ok(league) = ninja::discover_active_league_ninja(&self.http).await {
            info!(league = %league, "auto-detected active PoE 2 league via poe.ninja");
            *self.resolved_league.write().await = Some(league.clone());
            return league;
        }
        match trade2::discover_active_league(&self.http, &self.config.realm).await {
            Ok(league) => {
                info!(league = %league, "auto-detected active PoE 2 league via trade2");
                *self.resolved_league.write().await = Some(league.clone());
                league
            }
            Err(e) => {
                warn!(error = %e, "failed to auto-detect league; falling back to Standard");
                "Standard".to_string()
            }
        }
    }

    pub async fn price_item(
        &self,
        item: &ParsedItem,
        requested_mode: Option<SearchMode>,
    ) -> Result<PriceResult> {
        let mode = requested_mode.unwrap_or(self.config.pricing.default_mode);
        let league = self.active_league().await;
        let cache_key = format!("{}:{}:{:?}", league, item.hash, mode);

        if let Some(mut hit) = self.cache.get(&cache_key) {
            if let Some(stack) = item.stack_size
                && stack > 1
            {
                hit.stack_total = Some(round2(hit.median * (stack as f64)));
            }
            return Ok(hit);
        }

        let mut result = if item.kind.is_commodity() {
            match self.ninja.lookup(item, &league).await {
                Ok(Some(res)) => res,
                Ok(None) => {
                    self.trade2
                        .price_item(item, &league, &self.config, mode)
                        .await?
                }
                Err(e) => {
                    warn!(error = %e, item = %item.base_type, "commodity API lookup failed; falling back to trade2");
                    self.trade2
                        .price_item(item, &league, &self.config, mode)
                        .await?
                }
            }
        } else {
            self.trade2
                .price_item(item, &league, &self.config, mode)
                .await?
        };

        let ttl = if item.kind.is_commodity() {
            self.config.cache.currency_ttl_secs
        } else {
            self.config.cache.gear_ttl_secs
        };
        self.cache.insert(cache_key, result.clone(), ttl);

        if let Some(stack) = item.stack_size
            && stack > 1
        {
            result.stack_total = Some(round2(result.median * (stack as f64)));
        }

        Ok(result)
    }
}

/// Trim extreme low/high outliers and compute (min, median, mean).
pub fn summarize_prices(mut values: Vec<f64>) -> (f64, f64, f64) {
    if values.is_empty() {
        return (0.0, 0.0, 0.0);
    }
    values.sort_by(f64::total_cmp);

    // Drop potential price-fixing outliers when we have enough listings.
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
}
