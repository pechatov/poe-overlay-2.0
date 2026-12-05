use crate::config::{Config, SearchMode};
use crate::item::{ItemKind, ItemRarity, ModKind, ModLine, ParsedItem};
use crate::pricing::ninja::url_encode;
use crate::pricing::{Listing, PriceResult, PriceSource, PricingError, summarize_prices};
use crate::ratelimit::{RateLimitPermit, RateLimiter, RequestCancel};
use anyhow::{Context, Result};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex, RwLock};
use tracing::{debug, info, warn};

const TRADE2_BASE: &str = "https://www.pathofexile.com/api/trade2";

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StatIndexDisk {
    fetched_at_unix: u64,
    /// `group::normalized_template_lower` -> `stat_id`
    entries: HashMap<String, String>,
}

/// Shared across PricingEngine reloads so concurrent stats refreshes serialize cleanly
/// and never collide on temporary files.
pub struct Trade2StatsStore {
    cache_path: PathBuf,
    index: RwLock<Option<StatIndexDisk>>,
    refresh_lock: Mutex<()>,
    tmp_seq: AtomicU64,
}

impl Trade2StatsStore {
    pub fn new(cache_dir: PathBuf) -> Self {
        Self {
            cache_path: cache_dir.join("trade2_stats.json"),
            index: RwLock::new(None),
            refresh_lock: Mutex::new(()),
            tmp_seq: AtomicU64::new(1),
        }
    }
}

#[derive(Debug, Clone)]
struct BuiltQuery {
    payload: Value,
    matched_mods: usize,
    has_dps_filter: bool,
    has_comparability: bool,
    /// True when `SearchMode::Narrow` could not match an exact base type (e.g. an affixed Magic
    /// Body Armour whose canonical base was not resolved) and had to fall back to a slot-wide
    /// category filter; surfaced explicitly on the overlay card so it is never mistaken for an
    /// exact-base Narrow estimate.
    category_fallback_in_narrow: bool,
}

pub struct Trade2Pricer {
    http: Client,
    rate_limiter: Arc<RateLimiter>,
    stats_store: Arc<Trade2StatsStore>,
    stats_ttl_secs: u64,
    /// Timeout of `self.http`, passed per-request to `RateLimiter` so reloads never shorten it.
    http_timeout: Duration,
    base_url: String,
}

impl Trade2Pricer {
    pub fn new(
        http: Client,
        rate_limiter: Arc<RateLimiter>,
        stats_store: Arc<Trade2StatsStore>,
        stats_ttl_secs: u64,
        http_timeout: Duration,
    ) -> Self {
        Self {
            http,
            rate_limiter,
            stats_store,
            stats_ttl_secs,
            http_timeout,
            base_url: TRADE2_BASE.to_string(),
        }
    }

    #[cfg(test)]
    fn new_with_base(
        http: Client,
        rate_limiter: Arc<RateLimiter>,
        stats_store: Arc<Trade2StatsStore>,
        stats_ttl_secs: u64,
        base_url: String,
    ) -> Self {
        Self {
            http,
            rate_limiter,
            stats_store,
            stats_ttl_secs,
            http_timeout: Duration::from_secs(10),
            base_url,
        }
    }

    pub async fn price_item(
        &self,
        item: &ParsedItem,
        league: &str,
        config: &Config,
        mode: SearchMode,
        cancel: &RequestCancel,
    ) -> Result<PriceResult> {
        if cancel.is_cancelled() {
            return Err(PricingError::Cancelled.into());
        }

        let mut stats_degraded = false;
        // Set when `/data/stats` failed for Rare/Magic gear: pricing may continue only if the
        // query is still comparable without mods (DPS); otherwise this error is returned.
        let mut stats_error: Option<anyhow::Error> = None;
        // Unidentified items are never priced (see `build_search_query`), so skip `/data/stats`
        // entirely: a visible implicit must not make the refusal wait on GGG rate limits.
        let stats_map = if matches!(item.rarity, ItemRarity::Rare | ItemRarity::Magic)
            && !item.unidentified
            && !item.mods.is_empty()
        {
            // Never silently fall back to an empty index for a cached "No listings": a failure
            // either surfaces as an error or, for DPS-comparable weapons, prices uncached.
            match self.load_or_fetch_stats(cancel).await {
                Ok((map, stale)) => {
                    stats_degraded = stale;
                    map
                }
                Err(e) if e.is::<PricingError>() => return Err(e),
                Err(e) => {
                    warn!(error = %e, "trade2 stat index unavailable; trying a mod-less query");
                    stats_degraded = true;
                    stats_error = Some(e);
                    HashMap::new()
                }
            }
        } else if item.rarity == ItemRarity::Unique
            && !item.unidentified
            && item.name.is_some()
            && mode == SearchMode::Narrow
            && !item.mods.is_empty()
        {
            // For identified Uniques in Narrow mode, try loading stats to filter high-value rolls;
            // if stats fail transiently, mark skip_cache so the degraded unrolled result is not cached.
            match self.load_or_fetch_stats(cancel).await {
                Ok((m, stale)) => {
                    stats_degraded = stale;
                    m
                }
                Err(e) if e.is::<PricingError>() => return Err(e),
                Err(e) => {
                    warn!(error = %e, "could not load stats for unique roll filtering; pricing unrolled (uncached)");
                    stats_degraded = true;
                    HashMap::new()
                }
            }
        } else {
            HashMap::new()
        };

        if cancel.is_cancelled() {
            return Err(PricingError::Cancelled.into());
        }

        let built = build_search_query(item, &stats_map, config, mode);
        if let Some(e) = stats_error.take() {
            if !built.has_comparability {
                return Err(e).context("trade2 stat definitions unavailable");
            }
        }
        if !built.has_comparability {
            let note = if item.rarity == ItemRarity::Unique
                && (item.unidentified || item.name.is_none())
            {
                "Unidentified unique item: identify before price-checking"
            } else if item.unidentified {
                "Unidentified item: identify before price-checking"
            } else {
                "Insufficient comparable stats/filters for reliable price estimate"
            };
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
                league: Some(league.to_string()),
                league_stale: false,
            });
        }

        let mut search = self
            .execute_search(league, &config.realm, &built.payload, cancel)
            .await?;

        let mut mode_used = if item.rarity == ItemRarity::Unique {
            if built.matched_mods > 0 {
                format!("unique narrow ({} rolls)", built.matched_mods)
            } else {
                "unique (unrolled)".to_string()
            }
        } else if built.category_fallback_in_narrow {
            format!("narrow category ({} mods)", built.matched_mods)
        } else {
            match mode {
                SearchMode::Narrow => format!("narrow ({} mods)", built.matched_mods),
                SearchMode::Wide => format!("wide ({} mods)", built.matched_mods),
            }
        };

        let mut skip_cache = stats_degraded;
        let mut extra_note: Option<String> = if item.rarity == ItemRarity::Unique
            && built.matched_mods == 0
            && !item.mods.is_empty()
        {
            Some("Base unique price (rolls not filtered)".into())
        } else if stats_degraded && built.matched_mods == 0 && built.has_dps_filter {
            Some("Mods not filtered (stat index unavailable); DPS only".into())
        } else if built.category_fallback_in_narrow {
            Some("Base type unresolved; estimated across slot category".into())
        } else {
            None
        };

        if !cancel.is_cancelled()
            && should_auto_widen(item, mode, search.result.len(), &built, config)
        {
            let wide = build_search_query(item, &stats_map, config, SearchMode::Wide);
            if wide.has_comparability {
                match self
                    .execute_search(league, &config.realm, &wide.payload, cancel)
                    .await
                {
                    Ok(wide_res) if wide_res.result.len() > search.result.len() => {
                        search = wide_res;
                        mode_used = if item.rarity == ItemRarity::Unique {
                            extra_note = Some("Base unique price (rolls not filtered)".into());
                            "unique auto-wide (unrolled)".to_string()
                        } else {
                            format!("auto-wide ({} mods)", wide.matched_mods)
                        };
                    }
                    Err(e) if e.is::<PricingError>() => return Err(e),
                    Err(e) => {
                        if search.result.is_empty() {
                            // Do not mask an auto-wide 429/network failure as a cached "No listings".
                            return Err(e).context("auto-wide fallback failed after empty narrow search");
                        }
                        warn!(error = %e, "auto-wide search failed; returning partial narrow results uncached");
                        skip_cache = true;
                        extra_note = Some("Auto-wide failed; showing narrow results".into());
                    }
                    _ => {}
                }
            }
        }

        if cancel.is_cancelled() {
            return Err(PricingError::Cancelled.into());
        }

        let trade_url = Some(format!(
            "https://www.pathofexile.com/trade2/search/{}/{}/{}",
            url_encode(&config.realm),
            url_encode(league),
            search.id
        ));

        if search.result.is_empty() {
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
                trade_url,
                mode_used,
                cached: false,
                unpriced: false,
                skip_cache,
                note: Some("No matching listings found".into()),
                league: Some(league.to_string()),
                league_stale: false,
            });
        }

        let take_n = config.pricing.max_listings.clamp(1, 10);
        let ids: Vec<&str> = search
            .result
            .iter()
            .take(take_n)
            .map(String::as_str)
            .collect();
        let is_stackable = item.kind.is_commodity() || item.stack_size.is_some();
        let listings = self
            .fetch_listings(&ids, &search.id, &config.realm, is_stackable, cancel)
            .await?;

        let Some((currency, amounts, secondary_note)) = select_primary_currency_group(&listings) else {
            return Ok(PriceResult {
                source: PriceSource::Trade2,
                currency: String::new(),
                min: 0.0,
                median: 0.0,
                mean: 0.0,
                total_listings: Some(search.total),
                exchange_volume: None,
                exchange_volume_currency: None,
                listings,
                stack_total: None,
                trade_url,
                mode_used,
                cached: false,
                unpriced: true,
                skip_cache: true,
                note: Some("Listings found, but none have usable buyout prices".into()),
                league: Some(league.to_string()),
                league_stale: false,
            });
        };

        // Completeness counts every usable fetched listing in any currency; listings in other
        // currencies were fetched fine and are disclosed separately via `secondary_note`.
        let (sample_incomplete, sample_note) =
            assess_sample_completeness(listings.len(), ids.len());
        if sample_incomplete {
            skip_cache = true;
        }
        let (min, median, mean) = summarize_prices(amounts);
        let mut note_parts = Vec::new();
        if let Some(a) = extra_note {
            note_parts.push(a);
        }
        if let Some(s) = sample_note {
            note_parts.push(s);
        }
        if is_stackable {
            // trade2 sorts by lot price before per-unit normalization, so a big cheap-per-unit
            // stack can fall outside the sample; say so instead of implying cheapest-per-unit.
            note_parts.push("sampled by lot price".to_string());
        }
        if let Some(b) = secondary_note {
            note_parts.push(b);
        }
        let note = (!note_parts.is_empty()).then(|| note_parts.join("  •  "));

        Ok(PriceResult {
            source: PriceSource::Trade2,
            currency,
            min,
            median,
            mean,
            total_listings: Some(search.total),
            exchange_volume: None,
            exchange_volume_currency: None,
            listings,
            stack_total: None,
            trade_url,
            mode_used,
            cached: false,
            unpriced: false,
            skip_cache,
            note,
            league: Some(league.to_string()),
            league_stale: false,
        })
    }

    async fn execute_search(
        &self,
        league: &str,
        realm: &str,
        payload: &Value,
        cancel: &RequestCancel,
    ) -> Result<TradeSearchResponse> {
        let Some(permit) = self
            .rate_limiter
            .acquire_dispatch_with_timeout("trade2_search", self.http_timeout, cancel)
            .await?
        else {
            return Err(PricingError::Cancelled.into());
        };

        let url = format!(
            "{}/search/{}/{}",
            self.base_url,
            url_encode(realm),
            url_encode(league)
        );
        debug!(%url, "POST trade2 search");
        let resp = self.http.post(&url).json(payload).send().await?;
        let status = resp.status();
        permit.finish_with_headers(resp.headers(), status.as_u16());

        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            anyhow::bail!(
                "trade2 search HTTP {}: {}",
                status.as_u16(),
                truncate(&body, 180)
            );
        }

        let parsed: TradeSearchResponse = resp
            .json()
            .await
            .context("failed to decode trade2 search JSON")?;
        validate_search_response(parsed)
    }

    async fn fetch_listings(
        &self,
        ids: &[&str],
        query_id: &str,
        realm: &str,
        is_stackable: bool,
        cancel: &RequestCancel,
    ) -> Result<Vec<Listing>> {
        let Some(permit) = self
            .rate_limiter
            .acquire_dispatch_with_timeout("trade2_fetch", self.http_timeout, cancel)
            .await?
        else {
            return Err(PricingError::Cancelled.into());
        };

        let joined = ids.join(",");
        let url = format!(
            "{}/fetch/{joined}?query={}&realm={}",
            self.base_url,
            url_encode(query_id),
            url_encode(realm)
        );
        debug!(count = ids.len(), "GET trade2 fetch");
        let resp = self.http.get(&url).send().await?;
        let status = resp.status();
        permit.finish_with_headers(resp.headers(), status.as_u16());

        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            anyhow::bail!(
                "trade2 fetch HTTP {}: {}",
                status.as_u16(),
                truncate(&body, 180)
            );
        }

        let parsed: TradeFetchResponse = resp
            .json()
            .await
            .context("failed to decode trade2 fetch JSON")?;

        Ok(extract_listings_from_fetch(parsed, is_stackable))
    }

    fn fresh_in_memory_stats(
        &self,
        now: u64,
        guard: &Option<StatIndexDisk>,
    ) -> Option<HashMap<String, String>> {
        guard.as_ref().and_then(|cached| {
            if now.saturating_sub(cached.fetched_at_unix) < self.stats_ttl_secs
                && !cached.entries.is_empty()
            {
                Some(cached.entries.clone())
            } else {
                None
            }
        })
    }

    /// Returns the stat index and whether it is a STALE fallback (refresh failed): results built
    /// from it may miss newly added mods and must not be cached.
    async fn load_or_fetch_stats(
        &self,
        cancel: &RequestCancel,
    ) -> Result<(HashMap<String, String>, bool)> {
        let now = now_unix();
        {
            let guard = self.stats_store.index.read().await;
            if let Some(mem) = self.fresh_in_memory_stats(now, &guard) {
                return Ok((mem, false));
            }
        }

        // Serialize refresh across concurrent callers and ReloadConfig generations.
        let _refresh_guard = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(PricingError::Cancelled.into()),
            g = self.stats_store.refresh_lock.lock() => g,
        };

        let now = now_unix();
        let mut stale_fallback: Option<HashMap<String, String>> = None;
        {
            let guard = self.stats_store.index.read().await;
            if let Some(mem) = self.fresh_in_memory_stats(now, &guard) {
                return Ok((mem, false));
            }
            if let Some(prev) = guard.as_ref()
                && !prev.entries.is_empty()
            {
                stale_fallback = Some(prev.entries.clone());
            }
        }

        if self.stats_store.cache_path.exists()
            && let Ok(raw) = fs::read_to_string(&self.stats_store.cache_path)
            && let Ok(disk) = serde_json::from_str::<StatIndexDisk>(&raw)
            && !disk.entries.is_empty()
        {
            if now.saturating_sub(disk.fetched_at_unix) < self.stats_ttl_secs {
                let entries = disk.entries.clone();
                *self.stats_store.index.write().await = Some(disk);
                return Ok((entries, false));
            }
            if stale_fallback.is_none() {
                stale_fallback = Some(disk.entries);
            }
        }

        let fetch_res = self.fetch_stats_remote(cancel).await;
        match fetch_res {
            Ok(entries) => Ok((entries, false)),
            Err(e) if e.is::<PricingError>() => Err(e),
            Err(e) => {
                if let Some(fallback) = stale_fallback {
                    warn!(
                        error = %e,
                        "failed to refresh trade2 data/stats; reusing stale cached stat index (uncached results)"
                    );
                    Ok((fallback, true))
                } else {
                    Err(e).context("trade2 stat definitions unavailable")
                }
            }
        }
    }

    async fn fetch_stats_remote(
        &self,
        cancel: &RequestCancel,
    ) -> Result<HashMap<String, String>> {
        let Some(permit) = self
            .rate_limiter
            .acquire_dispatch_with_timeout("trade2_data", self.http_timeout, cancel)
            .await?
        else {
            return Err(PricingError::Cancelled.into());
        };

        info!("fetching trade2 stat definitions");
        let url = format!("{}/data/stats", self.base_url);
        let resp = self.http.get(&url).send().await?;
        let status = resp.status();
        permit.finish_with_headers(resp.headers(), status.as_u16());

        if !status.is_success() {
            anyhow::bail!("trade2 data/stats HTTP {}", status.as_u16());
        }
        let body: TradeStatsResponse = resp.json().await?;
        let entries = parse_stats_response(body)?;
        // Stamp TTL AFTER rate-limit wait, HTTP download, and parsing finish so a long backoff
        // wait cannot make a freshly fetched stat index immediately expired.
        let fetched_at_unix = now_unix();

        if let Some(parent) = self.stats_store.cache_path.parent() {
            let _ = fs::create_dir_all(parent);
        }
        let disk = StatIndexDisk {
            fetched_at_unix,
            entries: entries.clone(),
        };
        if let Ok(json_str) = serde_json::to_string(&disk) {
            let seq = self.stats_store.tmp_seq.fetch_add(1, Ordering::Relaxed);
            let tmp = self.stats_store.cache_path.with_extension(format!(
                "json.{}.{}.tmp",
                std::process::id(),
                seq
            ));
            if fs::write(&tmp, json_str).is_ok()
                && fs::rename(&tmp, &self.stats_store.cache_path).is_err()
            {
                let _ = fs::remove_file(&tmp);
            }
        }

        *self.stats_store.index.write().await = Some(disk);
        Ok(entries)
    }
}

pub async fn discover_active_league(
    http: &Client,
    rate_limiter: &RateLimiter,
    realm: &str,
    http_timeout: Duration,
    cancel: &RequestCancel,
) -> Result<String> {
    let Some(permit) = rate_limiter
        .acquire_dispatch_with_timeout("trade2_data", http_timeout, cancel)
        .await?
    else {
        return Err(PricingError::Cancelled.into());
    };

    let url = format!("{TRADE2_BASE}/data/leagues");
    let (status, body) = send_detached(permit, http.get(&url), cancel).await?;

    if !status.is_success() {
        anyhow::bail!("trade2 data/leagues HTTP {}", status.as_u16());
    }
    let parsed: TradeLeaguesResponse = serde_json::from_slice(&body)?;
    select_trade2_league(&parsed.result, realm)
}

/// Run an already-dispatched request in a detached task. Cancellation only stops waiting for the
/// result; the task still records the response's rate-limit headers (e.g. `Retry-After` on 429),
/// because GGG has counted the request once it was sent.
async fn send_detached(
    permit: RateLimitPermit,
    request: reqwest::RequestBuilder,
    cancel: &RequestCancel,
) -> Result<(reqwest::StatusCode, Vec<u8>)> {
    let task = tokio::spawn(async move {
        let resp = request.send().await?;
        let status = resp.status();
        permit.finish_with_headers(resp.headers(), status.as_u16());
        let body = resp.bytes().await?;
        Ok::<_, anyhow::Error>((status, body.to_vec()))
    });
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(PricingError::Cancelled.into()),
        res = task => res.context("trade2 request task failed")?,
    }
}

fn select_trade2_league(leagues: &[TradeLeagueEntry], realm: &str) -> Result<String> {
    // Only softcore trade leagues of this realm qualify; prefer a temporary one and fall back to
    // softcore Standard, never to SSF/Hardcore/Ruthless.
    let softcore_trade = |l: &&TradeLeagueEntry| {
        let lower = l.id.trim().to_ascii_lowercase();
        l.realm.as_deref().unwrap_or("poe2") == realm
            && !lower.contains("hardcore")
            && !lower.starts_with("hc ")
            && !lower.contains("ssf")
            && !lower.contains("ruthless")
    };
    let candidate = leagues
        .iter()
        .filter(softcore_trade)
        .find(|l| !l.id.eq_ignore_ascii_case("Standard"))
        .or_else(|| {
            leagues
                .iter()
                .filter(softcore_trade)
                .find(|l| l.id.eq_ignore_ascii_case("Standard"))
        });

    match candidate {
        Some(l) => Ok(l.id.clone()),
        None => anyhow::bail!("trade2 data/leagues returned no matching league for realm '{realm}'"),
    }
}

/// Map PoE 2 clipboard `Item Class` to official trade2 `type_filters.filters.category.option`.
pub fn trade2_category_for_class(item_class: &str) -> Option<&'static str> {
    match item_class.trim().to_ascii_lowercase().as_str() {
        "rings" => Some("accessory.ring"),
        "amulets" => Some("accessory.amulet"),
        "belts" => Some("accessory.belt"),
        "charms" => Some("accessory.charm"),
        "body armours" => Some("armour.chest"),
        "helmets" => Some("armour.helmet"),
        "gloves" => Some("armour.gloves"),
        "boots" => Some("armour.boots"),
        "shields" => Some("armour.shield"),
        "bucklers" => Some("armour.buckler"),
        "foci" | "focuses" => Some("armour.focus"),
        "quivers" => Some("armour.quiver"),
        "bows" => Some("weapon.bow"),
        "crossbows" => Some("weapon.crossbow"),
        "quarterstaves" => Some("weapon.warstaff"),
        "staves" => Some("weapon.staff"),
        "wands" => Some("weapon.wand"),
        "sceptres" => Some("weapon.sceptre"),
        "one hand maces" => Some("weapon.onemace"),
        "two hand maces" => Some("weapon.twomace"),
        "spears" => Some("weapon.spear"),
        "flails" => Some("weapon.flail"),
        "daggers" => Some("weapon.dagger"),
        "claws" => Some("weapon.claw"),
        "one hand swords" => Some("weapon.onesword"),
        "two hand swords" => Some("weapon.twosword"),
        "one hand axes" => Some("weapon.oneaxe"),
        "two hand axes" => Some("weapon.twoaxe"),
        "jewels" => Some("jewel"),
        "waystones" => Some("map.waystone"),
        "tablets" => Some("map.tablet"),
        "life flasks" | "mana flasks" | "flasks" => Some("flask"),
        "relics" => Some("sanctum.relic"),
        _ => None,
    }
}

/// Build an official PoE 2 trade2 search JSON payload from a parsed item.
fn build_search_query(
    item: &ParsedItem,
    stats_map: &HashMap<String, String>,
    config: &Config,
    mode: SearchMode,
) -> BuiltQuery {
    let mut query = serde_json::Map::new();
    query.insert("status".into(), json!({ "option": "online" }));

    let mut filters = serde_json::Map::new();
    let mut type_filters_inner = serde_json::Map::new();
    let category = trade2_category_for_class(&item.item_class);
    let mut has_base_or_name = false;
    let mut has_category_filter = false;

    match item.rarity {
        ItemRarity::Unique => {
            if !item.unidentified
                && let Some(name) = &item.name
            {
                query.insert("name".into(), json!(name));
                query.insert("type".into(), json!(item.base_type));
                type_filters_inner.insert("rarity".into(), json!({ "option": "unique" }));
                has_base_or_name = true;
            }
        }
        ItemRarity::Currency | ItemRarity::Gem => {
            query.insert("type".into(), json!(item.base_type));
            has_base_or_name = true;
        }
        ItemRarity::Normal => {
            query.insert("type".into(), json!(item.base_type));
            if !item.kind.is_commodity() {
                type_filters_inner.insert("rarity".into(), json!({ "option": "normal" }));
            }
            has_base_or_name = true;
        }
        ItemRarity::Rare | ItemRarity::Magic | ItemRarity::Unknown => {
            let rarity_opt = match (item.rarity, mode) {
                (ItemRarity::Rare, SearchMode::Narrow) => Some("rare"),
                (ItemRarity::Magic, SearchMode::Narrow) => Some("magic"),
                (ItemRarity::Rare | ItemRarity::Magic, SearchMode::Wide) => Some("nonunique"),
                _ => None,
            };
            if let Some(opt) = rarity_opt {
                type_filters_inner.insert("rarity".into(), json!({ "option": opt }));
            }

            // Waystones and Precursor Tablets encode distinct league mechanics / map tiers in
            // their exact base type (e.g. Breach vs Expedition vs Ritual Tablet), so keep
            // `query.type` even in Wide mode and relax only mod bounds instead of widening to
            // a generic category that mixes unrelated mechanics.
            if matches!(item.kind, ItemKind::Waystone | ItemKind::Tablet) {
                if item.base_type_exact {
                    query.insert("type".into(), json!(item.base_type));
                    has_base_or_name = true;
                }
            } else if mode == SearchMode::Narrow && item.base_type_exact {
                query.insert("type".into(), json!(item.base_type));
                has_base_or_name = true;
            } else if let Some(cat) = category {
                type_filters_inner.insert("category".into(), json!({ "option": cat }));
                has_category_filter = true;
            } else if item.base_type_exact {
                query.insert("type".into(), json!(item.base_type));
                has_base_or_name = true;
            }
        }
    }

    if !type_filters_inner.is_empty() {
        filters.insert(
            "type_filters".into(),
            json!({ "filters": Value::Object(type_filters_inner) }),
        );
    }

    let mut stat_filters: Vec<Value> = Vec::new();
    // Matched non-implicit affixes; an implicit is shared by every item of the base.
    let mut matched_affixes = 0usize;
    let should_match_stats = match item.rarity {
        ItemRarity::Rare | ItemRarity::Magic => !stats_map.is_empty(),
        ItemRarity::Unique => mode == SearchMode::Narrow && !stats_map.is_empty(),
        _ => false,
    };
    if should_match_stats {
        let factor = match mode {
            SearchMode::Narrow => config.pricing.narrow_stat_factor,
            SearchMode::Wide => config.pricing.wide_stat_factor,
        };
        let max_mods = match (item.rarity, mode) {
            (ItemRarity::Unique, _) => 3,
            (_, SearchMode::Narrow) => 4,
            (_, SearchMode::Wide) => 2,
        };

        // Match non-implicit affixes BEFORE implicits so base implicits (shared by every item of
        // the base) can never crowd out comparable explicit affixes under the Wide/Narrow cap.
        let ordered_mods = item
            .mods
            .iter()
            .filter(|m| m.kind != ModKind::Implicit)
            .chain(item.mods.iter().filter(|m| m.kind == ModKind::Implicit));

        for m in ordered_mods {
            if stat_filters.len() >= max_mods {
                break;
            }
            if matches!(m.kind, ModKind::Rune | ModKind::Enchant) {
                continue;
            }
            // For Uniques, only add numeric roll filters (boolean unique effects are implied by name).
            if item.rarity == ItemRarity::Unique && m.values.is_empty() {
                continue;
            }
            if let Some(stat_id) = match_mod_to_stat_id(m, stats_map) {
                let mut filter = json!({ "id": stat_id });
                let mut has_numeric_bound = false;
                if let Some(&first_val) = m.values.first()
                    && first_val > 0.0
                {
                    let avg = if m.values.len() == 2 {
                        (m.values[0] + m.values[1]) * 0.5
                    } else {
                        first_val
                    };
                    let scaled = avg * factor;
                    // Never floor down below `avg * factor` (e.g. `+2 to Level of all Spell Skills`
                    // * 0.85 = 1.7 must NOT floor to 1, which would admit +1 items at half the roll).
                    // Strip IEEE-754 representation dust while guaranteeing `min_val >= scaled`.
                    let min_val = if scaled.is_finite() && scaled > 0.0 {
                        ((scaled * 10_000.0 - 1e-9).ceil() / 10_000.0).max(0.0)
                    } else {
                        0.0
                    };
                    if min_val > 0.0 {
                        filter["value"] = json!({ "min": min_val });
                        has_numeric_bound = true;
                    }
                }
                // For Uniques, only count/include a roll filter when an actual numeric bound exists.
                if item.rarity == ItemRarity::Unique && !has_numeric_bound {
                    continue;
                }
                if m.kind != ModKind::Implicit {
                    matched_affixes += 1;
                }
                stat_filters.push(filter);
            }
        }
    }

    let matched_mods = stat_filters.len();
    if !stat_filters.is_empty() {
        query.insert(
            "stats".into(),
            json!([{ "type": "and", "filters": stat_filters }]),
        );
    }

    if let Some(tier) = item.waystone_tier {
        filters.insert(
            "map_filters".into(),
            json!({ "filters": { "map_tier": { "min": tier, "max": tier } } }),
        );
    }

    // Build `misc_filters` combining `gem_level`, `gem_sockets`, `quality`, `ilvl` (for Normal crafting bases), and `corrupted`.
    let mut misc_inner = serde_json::Map::new();
    if item.kind == ItemKind::Gem {
        if let Some(glvl) = item.gem_level {
            misc_inner.insert("gem_level".into(), json!({ "min": glvl }));
        }
        if item.sockets > 0 {
            misc_inner.insert("gem_sockets".into(), json!({ "min": item.sockets }));
        }
        if let Some(q) = item.quality
            && q > 0
        {
            misc_inner.insert("quality".into(), json!({ "min": q }));
        }
    }
    if item.rarity == ItemRarity::Normal
        && !item.kind.is_commodity()
        && !matches!(item.kind, ItemKind::Gem | ItemKind::Waystone)
        && let Some(ilvl) = item.item_level
    {
        misc_inner.insert("ilvl".into(), json!({ "min": ilvl }));
    }
    if !item.kind.is_commodity() && item.rarity != ItemRarity::Currency {
        misc_inner.insert(
            "corrupted".into(),
            json!({ "option": if item.corrupted { "true" } else { "false" } }),
        );
        misc_inner.insert(
            "mirrored".into(),
            json!({ "option": if item.mirrored { "true" } else { "false" } }),
        );
    }
    if !misc_inner.is_empty() {
        filters.insert(
            "misc_filters".into(),
            json!({ "filters": Value::Object(misc_inner) }),
        );
    }

    let mut has_dps_filter = false;
    if matches!(item.rarity, ItemRarity::Rare | ItemRarity::Magic)
        && let Some(dps) = item.stats.dps
        && dps >= 150.0
    {
        let factor = match mode {
            SearchMode::Narrow => 0.90,
            SearchMode::Wide => 0.80,
        };
        filters.insert(
            "equipment_filters".into(),
            json!({ "filters": { "dps": { "min": (dps * factor).ceil() } } }),
        );
        has_dps_filter = true;
    }

    if !filters.is_empty() {
        query.insert("filters".into(), Value::Object(filters));
    }

    // Only count a slot constraint that was ACTUALLY emitted into the query (e.g. an unknown-base
    // Magic Tablet emits neither `query.type` nor generic `map.tablet` so unrelated tablet
    // mechanics are never mixed).
    let has_slot_constraint = has_base_or_name || has_category_filter;
    let has_comparability = match item.rarity {
        // Affixes of unidentified equipment are unknown: base DPS alone would match identified
        // listings and report their median as this item's price.
        ItemRarity::Rare | ItemRarity::Magic if item.unidentified => false,
        // A matched base implicit alone would return arbitrary items of that base, so require a
        // matched affix or a DPS filter.
        ItemRarity::Rare | ItemRarity::Magic if item.kind != ItemKind::Waystone => {
            has_slot_constraint && (matched_affixes > 0 || has_dps_filter)
        }
        ItemRarity::Rare | ItemRarity::Magic => item.waystone_tier.is_some() || has_base_or_name,
        _ => has_base_or_name,
    };

    let payload = json!({
        "query": Value::Object(query),
        "sort": { "price": "asc" }
    });

    let category_fallback_in_narrow =
        mode == SearchMode::Narrow && has_category_filter && !has_base_or_name;
    BuiltQuery {
        payload,
        matched_mods,
        has_dps_filter,
        has_comparability,
        category_fallback_in_narrow,
    }
}

/// Deterministically group listings by currency using a BTreeMap and fixed tie-break order.
/// When multiple currencies appear, surfaces a secondary summary note instead of silently discarding them.
fn select_primary_currency_group(listings: &[Listing]) -> Option<(String, Vec<f64>, Option<String>)> {
    let mut by_currency: BTreeMap<String, Vec<f64>> = BTreeMap::new();
    for l in listings {
        if l.amount > 0.0 && !l.currency.trim().is_empty() {
            by_currency
                .entry(l.currency.to_ascii_lowercase())
                .or_default()
                .push(l.amount);
        }
    }
    if by_currency.is_empty() {
        return None;
    }

    let mut groups: Vec<(String, Vec<f64>)> = by_currency.into_iter().collect();
    groups.sort_by(|(ca, va), (cb, vb)| {
        vb.len()
            .cmp(&va.len())
            .then_with(|| currency_tie_rank(cb).cmp(&currency_tie_rank(ca)))
            .then_with(|| ca.cmp(cb))
    });

    let mut iter = groups.into_iter();
    let (primary_cur, primary_vals) = iter.next()?;
    let secondary_parts: Vec<String> = iter
        .take(2)
        .map(|(cur, vals)| {
            let count = vals.len();
            let (_, med, _) = summarize_prices(vals);
            format!("{count}× {med} {cur}")
        })
        .collect();
    let secondary_note = if secondary_parts.is_empty() {
        None
    } else {
        Some(format!(
            "median of {}× {primary_cur}; also {}",
            primary_vals.len(),
            secondary_parts.join(", ")
        ))
    };

    Some((primary_cur, primary_vals, secondary_note))
}

fn currency_tie_rank(cur: &str) -> u8 {
    match cur {
        "divine" => 4,
        "chaos" => 3,
        "exalted" => 2,
        "alch" | "regal" | "vaal" => 1,
        _ => 0,
    }
}

fn match_mod_to_stat_id(m: &ModLine, stats_map: &HashMap<String, String>) -> Option<String> {
    let groups: &[&str] = match m.kind {
        ModKind::Implicit => &["implicit", "explicit"],
        ModKind::Fractured => &["fractured", "explicit"],
        ModKind::Desecrated => &["desecrated", "explicit"],
        ModKind::Enchant => &["enchant"],
        ModKind::Rune => &["rune"],
        ModKind::Explicit => &["explicit", "pseudo"],
    };

    for &g in groups {
        let k = stat_lookup_key(g, &m.template);
        if let Some(id) = stats_map.get(&k) {
            return Some(id.clone());
        }
        if let Some(stripped) = m.template.strip_prefix('+') {
            let k2 = stat_lookup_key(g, stripped);
            if let Some(id) = stats_map.get(&k2) {
                return Some(id.clone());
            }
        }
    }
    None
}

fn stat_lookup_key(group: &str, template: &str) -> String {
    format!("{group}::{}", template.trim().to_ascii_lowercase())
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn truncate(s: &str, max: usize) -> &str {
    if s.len() <= max {
        s
    } else {
        &s[..s.floor_char_boundary(max)]
    }
}

#[derive(Debug, Deserialize)]
struct TradeSearchResponse {
    id: String,
    result: Vec<String>,
    total: usize,
}

fn validate_search_response(parsed: TradeSearchResponse) -> Result<TradeSearchResponse> {
    if parsed.id.trim().is_empty() {
        anyhow::bail!("trade2 search response has empty query id");
    }
    if parsed.result.is_empty() && parsed.total > 0 {
        anyhow::bail!(
            "trade2 search response is inconsistent: empty result with total={}",
            parsed.total
        );
    }
    Ok(parsed)
}

/// Parse an explicit fractional pricing note such as `~b/o 100/10 exalted` or `~price 50/5 divine`.
fn parse_fractional_note_ratio(note: &str) -> Option<(f64, f64)> {
    for tok in note.split_whitespace() {
        if let Some((num_s, den_s)) = tok.split_once('/')
            && let (Ok(num), Ok(den)) = (num_s.parse::<f64>(), den_s.parse::<f64>())
            && num > 0.0
            && den > 0.0
            && num.is_finite()
            && den.is_finite()
        {
            return Some((num, den));
        }
    }
    None
}

/// Auto-widen a Narrow search that returned fewer than `min_listings_before_widen` results for
/// a Rare, Magic or rolled Unique item whose query had something to relax: a matched mod or a
/// DPS filter (the Wide query is still checked for comparability before it is sent).
fn should_auto_widen(
    item: &ParsedItem,
    mode: SearchMode,
    narrow_results: usize,
    narrow: &BuiltQuery,
    config: &Config,
) -> bool {
    mode == SearchMode::Narrow
        && matches!(
            item.rarity,
            ItemRarity::Rare | ItemRarity::Magic | ItemRarity::Unique
        )
        && narrow_results < config.pricing.min_listings_before_widen
        && (narrow.matched_mods > 0 || narrow.has_dps_filter)
}

/// Parse a whole-number-or-decimal note price such as `~b/o 50 exalted` (no `a/b` ratio).
fn parse_plain_note_amount(note: &str) -> Option<f64> {
    let mut tokens = note.split_whitespace();
    let kind = tokens.next()?;
    if kind != "~b/o" && kind != "~price" {
        return None;
    }
    let amount_tok = tokens.next()?;
    if amount_tok.contains('/') {
        return None;
    }
    amount_tok
        .parse::<f64>()
        .ok()
        .filter(|a| a.is_finite() && *a > 0.0)
}

/// Compare usable priced listings against the requested fetch sample size.
/// When fewer than half of the expected sample (for samples >= 3) survived fetch/filtering,
/// mark the estimate `skip_cache` and disclose the exact usable sample size.
fn assess_sample_completeness(
    usable_prices: usize,
    expected_sample: usize,
) -> (bool, Option<String>) {
    if expected_sample >= 3 && usable_prices * 2 < expected_sample {
        (
            true,
            Some(format!(
                "partial sample ({usable_prices}/{expected_sample} usable listings)"
            )),
        )
    } else {
        (false, None)
    }
}

/// Normalize fetched trade2 listings to per-unit prices.
/// For stackable items, preserves `item.stackSize`, normalizes whole-stack buyouts (`~b/o` / `~price`)
/// to a per-unit price (without double-dividing fractional ratios like `100/20`), and excludes
/// listings whose pricing unit cannot be determined reliably.
fn extract_listings_from_fetch(parsed: TradeFetchResponse, is_stackable: bool) -> Vec<Listing> {
    let mut listings = Vec::new();
    for entry in parsed.result.into_iter().flatten() {
        let Some(price) = entry.listing.price else {
            continue;
        };
        if !price.amount.is_finite() || price.amount <= 0.0 || price.currency.trim().is_empty() {
            continue;
        }

        let item_stack = entry.item.as_ref().and_then(|i| i.stack_size);
        let note = entry.item.as_ref().and_then(|i| i.note.as_deref());
        let unit_amount = if is_stackable {
            let Some(stack) = item_stack.filter(|&s| s >= 1) else {
                // Without confirmed stackSize on a stackable item, we cannot tell if buyout
                // is for 1 unit or a whole stack — exclude rather than corrupt the median.
                continue;
            };
            if let Some((num, den)) = note.and_then(parse_fractional_note_ratio) {
                let ratio_unit = num / den;
                if (price.amount - ratio_unit).abs() <= (ratio_unit * 0.01).max(1e-4) {
                    ratio_unit
                } else if (price.amount - num).abs() <= (num * 0.01).max(1e-4) {
                    ratio_unit
                } else {
                    continue;
                }
            } else if stack == 1 {
                price.amount
            } else {
                // `~b/o`/`~price` only names the price type; the amount is a whole-lot price only
                // when the item's own note confirms that exact amount. A tab-name price (no
                // note) or a mismatching note leaves the unit unknown, so exclude the listing.
                match note.and_then(parse_plain_note_amount) {
                    Some(lot) if (price.amount - lot).abs() <= (lot * 0.01).max(1e-4) => {
                        price.amount / (stack as f64)
                    }
                    _ => continue,
                }
            }
        } else {
            price.amount
        };

        if !unit_amount.is_finite() || unit_amount <= 0.0 {
            continue;
        }

        listings.push(Listing {
            amount: unit_amount,
            currency: price.currency,
            account: entry.listing.account.name,
            indexed: entry.listing.indexed,
            stack_size: item_stack,
        });
    }
    listings
}

#[derive(Debug, Deserialize)]
struct TradeFetchResponse {
    #[serde(default)]
    result: Vec<Option<TradeFetchEntry>>,
}

#[derive(Debug, Deserialize)]
struct TradeFetchEntry {
    listing: TradeListingRaw,
    #[serde(default)]
    item: Option<TradeFetchItemRaw>,
}

#[derive(Debug, Deserialize)]
struct TradeFetchItemRaw {
    #[serde(rename = "stackSize", default)]
    stack_size: Option<u32>,
    #[serde(default)]
    note: Option<String>,
}

#[derive(Debug, Deserialize)]
struct TradeListingRaw {
    #[serde(default)]
    indexed: String,
    account: TradeAccountRaw,
    price: Option<TradePriceRaw>,
}

#[derive(Debug, Deserialize)]
struct TradeAccountRaw {
    #[serde(default)]
    name: String,
}

#[derive(Debug, Deserialize)]
struct TradePriceRaw {
    amount: f64,
    currency: String,
}

fn parse_stats_response(body: TradeStatsResponse) -> Result<HashMap<String, String>> {
    let mut entries = HashMap::new();
    for group in body.result {
        let group_id = group.id.to_ascii_lowercase();
        for entry in group.entries {
            let key = stat_lookup_key(&group_id, &entry.text);
            entries.entry(key).or_insert(entry.id);
        }
    }
    if entries.is_empty() {
        anyhow::bail!("trade2 data/stats returned an empty stat index");
    }
    Ok(entries)
}

#[derive(Debug, Deserialize)]
struct TradeStatsResponse {
    #[serde(default)]
    result: Vec<TradeStatGroup>,
}

#[derive(Debug, Deserialize)]
struct TradeStatGroup {
    id: String,
    #[serde(default)]
    entries: Vec<TradeStatEntry>,
}

#[derive(Debug, Deserialize)]
struct TradeStatEntry {
    id: String,
    text: String,
}

#[derive(Debug, Deserialize)]
struct TradeLeaguesResponse {
    #[serde(default)]
    result: Vec<TradeLeagueEntry>,
}

#[derive(Debug, Deserialize)]
struct TradeLeagueEntry {
    id: String,
    realm: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::item::parse_item;

    #[tokio::test]
    async fn cancelled_detached_request_still_records_retry_after() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let _ = sock.read(&mut buf).await;
            tokio::time::sleep(std::time::Duration::from_millis(150)).await;
            let _ = sock
                .write_all(
                    b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 30\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await;
        });

        let rl = RateLimiter::new();
        let (gen_tx, gen_rx) = tokio::sync::watch::channel(1u64);
        let cancel = RequestCancel::new(1, gen_rx);
        let mut permit = rl.acquire_cancellable("trade2_data", &cancel).await.unwrap();
        permit.mark_dispatched();

        let request = Client::new().get(format!("http://{addr}/data/leagues"));
        let pending = send_detached(permit, request, &cancel);
        let cancel_soon = async {
            tokio::time::sleep(std::time::Duration::from_millis(30)).await;
            gen_tx.send(2).unwrap();
        };
        let (res, _) = tokio::join!(pending, cancel_soon);
        assert!(res.unwrap_err().is::<PricingError>());

        tokio::time::sleep(std::time::Duration::from_millis(400)).await;
        let status = rl.status("trade2_data");
        assert!(
            status.throttled && status.wait_secs > 20,
            "Retry-After from a cancelled in-flight request must still apply: {status:?}"
        );
    }

    #[test]
    fn builds_rare_ring_query_with_matched_stats() {
        let raw = r#"Item Class: Rings
Rarity: Rare
Viper Loop
Breach Ring
--------
Item Level: 82
--------
+100 to maximum Life
+40% to Fire Resistance"#;

        let item = parse_item(raw).unwrap();
        let mut stats = HashMap::new();
        stats.insert(
            stat_lookup_key("explicit", "+# to maximum Life"),
            "explicit.stat_3299347043".into(),
        );
        stats.insert(
            stat_lookup_key("explicit", "+#% to Fire Resistance"),
            "explicit.stat_3372524247".into(),
        );

        let cfg = Config::default();
        let built = build_search_query(&item, &stats, &cfg, SearchMode::Narrow);
        assert!(built.has_comparability);
        assert_eq!(built.matched_mods, 2);
        assert_eq!(built.payload["query"]["type"], "Breach Ring");
        assert_eq!(
            built.payload["query"]["stats"][0]["filters"][0]["id"],
            "explicit.stat_3299347043"
        );
        assert_eq!(
            built.payload["query"]["stats"][0]["filters"][0]["value"]["min"],
            85.0
        );
        assert_eq!(
            built.payload["query"]["filters"]["type_filters"]["filters"]["rarity"]["option"],
            "rare"
        );
        assert_eq!(
            built.payload["query"]["filters"]["misc_filters"]["filters"]["corrupted"]["option"],
            "false"
        );
    }

    #[test]
    fn wide_mode_preserves_slot_category_filter() {
        let raw = r#"Item Class: Rings
Rarity: Rare
Viper Loop
Breach Ring
--------
Item Level: 82
--------
+100 to maximum Life
+40% to Fire Resistance"#;

        let item = parse_item(raw).unwrap();
        let mut stats = HashMap::new();
        stats.insert(
            stat_lookup_key("explicit", "+# to maximum Life"),
            "explicit.stat_3299347043".into(),
        );

        let cfg = Config::default();
        let built = build_search_query(&item, &stats, &cfg, SearchMode::Wide);
        assert!(built.has_comparability);
        assert!(built.payload["query"].get("type").is_none());
        assert_eq!(
            built.payload["query"]["filters"]["type_filters"]["filters"]["category"]["option"],
            "accessory.ring"
        );
        assert_eq!(
            built.payload["query"]["filters"]["type_filters"]["filters"]["rarity"]["option"],
            "nonunique"
        );
    }

    #[test]
    fn normal_equipment_restricts_rarity_and_item_level() {
        let raw_high = r#"Item Class: Amulets
Rarity: Normal
Stellar Amulet
--------
Item Level: 82"#;
        let high = parse_item(raw_high).unwrap();
        let built_high = build_search_query(&high, &HashMap::new(), &Config::default(), SearchMode::Narrow);
        assert!(built_high.has_comparability);
        assert_eq!(built_high.payload["query"]["type"], "Stellar Amulet");
        assert_eq!(
            built_high.payload["query"]["filters"]["type_filters"]["filters"]["rarity"]["option"],
            "normal"
        );
        assert_eq!(
            built_high.payload["query"]["filters"]["misc_filters"]["filters"]["ilvl"]["min"],
            82
        );

        let raw_low = raw_high.replace("82", "45");
        let low = parse_item(&raw_low).unwrap();
        let built_low = build_search_query(&low, &HashMap::new(), &Config::default(), SearchMode::Narrow);
        assert_eq!(
            built_low.payload["query"]["filters"]["misc_filters"]["filters"]["ilvl"]["min"],
            45
        );
        assert_ne!(built_high.payload, built_low.payload);
    }

    #[test]
    fn gem_query_preserves_gem_level_sockets_and_corrupted_state() {
        let raw_2s = r#"Item Class: Skill Gems
Rarity: Gem
Spark
--------
Level: 20
Quality: +20%
--------
Sockets: S S"#;
        let gem_2s = parse_item(raw_2s).unwrap();
        let cfg = Config::default();
        let built_2s = build_search_query(&gem_2s, &HashMap::new(), &cfg, SearchMode::Narrow);
        assert_eq!(
            built_2s.payload["query"]["filters"]["misc_filters"]["filters"]["gem_level"]["min"],
            20
        );
        assert_eq!(
            built_2s.payload["query"]["filters"]["misc_filters"]["filters"]["gem_sockets"]["min"],
            2
        );
        assert_eq!(
            built_2s.payload["query"]["filters"]["misc_filters"]["filters"]["corrupted"]["option"],
            "false"
        );

        let raw_5s_corrupted = r#"Item Class: Skill Gems
Rarity: Gem
Spark
--------
Level: 20
Quality: +20%
--------
Sockets: S S S S S
--------
Corrupted"#;
        let gem_5s = parse_item(raw_5s_corrupted).unwrap();
        let built_5s = build_search_query(&gem_5s, &HashMap::new(), &cfg, SearchMode::Narrow);
        assert_eq!(
            built_5s.payload["query"]["filters"]["misc_filters"]["filters"]["gem_sockets"]["min"],
            5
        );
        assert_eq!(
            built_5s.payload["query"]["filters"]["misc_filters"]["filters"]["quality"]["min"],
            20
        );
        assert_eq!(
            built_5s.payload["query"]["filters"]["misc_filters"]["filters"]["corrupted"]["option"],
            "true"
        );
        assert_ne!(built_2s.payload, built_5s.payload);

        // Same base, level, sockets, corruption, but 0% vs 20% quality must produce distinct queries.
        let raw_q0 = r#"Item Class: Skill Gems
Rarity: Gem
Spark
--------
Level: 20
--------
Sockets: S S S"#;
        let raw_q20 = r#"Item Class: Skill Gems
Rarity: Gem
Spark
--------
Level: 20
Quality: +20%
--------
Sockets: S S S"#;
        let built_q0 = build_search_query(
            &parse_item(raw_q0).unwrap(),
            &HashMap::new(),
            &cfg,
            SearchMode::Narrow,
        );
        let built_q20 = build_search_query(
            &parse_item(raw_q20).unwrap(),
            &HashMap::new(),
            &cfg,
            SearchMode::Narrow,
        );
        assert!(
            built_q0.payload["query"]["filters"]["misc_filters"]["filters"]
                .get("quality")
                .is_none()
        );
        assert_eq!(
            built_q20.payload["query"]["filters"]["misc_filters"]["filters"]["quality"]["min"],
            20
        );
        assert_ne!(built_q0.payload, built_q20.payload);
    }

    #[test]
    fn magic_tablet_builds_trade2_query_with_base_mods_and_corrupted() {
        let raw = r#"Item Class: Tablets
Rarity: Magic
Teeming Breach Precursor Tablet of Radiance
--------
Item Level: 80
--------
10% increased Quantity of Items found in your Maps"#;
        let item = parse_item(raw).unwrap();
        let mut stats = HashMap::new();
        stats.insert(
            stat_lookup_key("explicit", "#% increased quantity of items found in your maps"),
            "explicit.stat_tablet_iiq".into(),
        );
        let built = build_search_query(&item, &stats, &Config::default(), SearchMode::Narrow);
        assert!(built.has_comparability);
        assert_eq!(built.payload["query"]["type"], "Breach Precursor Tablet");
        assert_eq!(
            built.payload["query"]["filters"]["type_filters"]["filters"]["rarity"]["option"],
            "magic"
        );
        assert_eq!(
            built.payload["query"]["filters"]["misc_filters"]["filters"]["corrupted"]["option"],
            "false"
        );
        assert_eq!(built.matched_mods, 1);
    }

    #[test]
    fn empty_narrow_search_auto_widens_magic_items_with_comparable_wide_query() {
        let raw = r#"Item Class: Tablets
Rarity: Magic
Teeming Breach Precursor Tablet of Radiance
--------
Item Level: 80
--------
10% increased Quantity of Items found in your Maps"#;
        let item = parse_item(raw).unwrap();
        let mut stats = HashMap::new();
        stats.insert(
            stat_lookup_key("explicit", "#% increased quantity of items found in your maps"),
            "explicit.stat_tablet_iiq".into(),
        );
        let cfg = Config::default();
        let narrow = build_search_query(&item, &stats, &cfg, SearchMode::Narrow);
        assert!(should_auto_widen(&item, SearchMode::Narrow, 0, &narrow, &cfg));
        let wide = build_search_query(&item, &stats, &cfg, SearchMode::Wide);
        assert!(wide.has_comparability, "Magic tablet must have a sendable Wide query");
        // Wide auto-widen must keep exact tablet base `query.type` (never mixing Breach with
        // Expedition/Ritual via generic `map.tablet`) and only relax mod roll bounds!
        assert_eq!(wide.payload["query"]["type"], "Breach Precursor Tablet");
        assert!(
            wide.payload["query"]["filters"]["type_filters"]["filters"]
                .get("category")
                .is_none(),
            "Wide tablet search must not drop exact base for generic map.tablet category"
        );
        assert_eq!(
            narrow.payload["query"]["stats"][0]["filters"][0]["value"]["min"],
            8.5
        );
        assert_eq!(
            wide.payload["query"]["stats"][0]["filters"][0]["value"]["min"],
            7.0
        );

        assert!(!should_auto_widen(&item, SearchMode::Wide, 0, &narrow, &cfg));
        assert!(!should_auto_widen(
            &item,
            SearchMode::Narrow,
            cfg.pricing.min_listings_before_widen,
            &narrow,
            &cfg
        ));
    }

    #[test]
    fn magic_tablet_with_unknown_base_and_matched_affix_is_not_comparable() {
        let raw = r#"Item Class: Tablets
Rarity: Magic
Teeming Mysterious Future Tablet of Radiance
--------
Item Level: 80
--------
10% increased Quantity of Items found in your Maps"#;
        let item = parse_item(raw).unwrap();
        assert_eq!(item.kind, ItemKind::Tablet);
        assert!(!item.base_type_exact, "unknown tablet base must not be marked exact");

        let mut stats = HashMap::new();
        stats.insert(
            stat_lookup_key("explicit", "#% increased quantity of items found in your maps"),
            "explicit.stat_tablet_iiq".into(),
        );
        let cfg = Config::default();
        let narrow = build_search_query(&item, &stats, &cfg, SearchMode::Narrow);
        let wide = build_search_query(&item, &stats, &cfg, SearchMode::Wide);
        assert_eq!(narrow.matched_mods, 1);
        assert!(
            !narrow.has_comparability,
            "unknown-base Magic Tablet must not be queried without an exact base filter"
        );
        assert!(
            !wide.has_comparability,
            "unknown-base Magic Tablet must not fall back to generic map.tablet in Wide mode"
        );
    }

    #[test]
    fn empty_narrow_dps_only_weapon_search_auto_widens() {
        let raw = r#"Item Class: Quarterstaves
Rarity: Rare
Storm Pillar
Striking Quarterstaff
--------
Physical Damage: 120-240
Attacks per Second: 1.40
--------
Item Level: 82
--------
+25 to Strength"#;
        let item = parse_item(raw).unwrap();
        let cfg = Config::default();
        // No stat index: comparability comes from the DPS filter alone.
        let narrow = build_search_query(&item, &HashMap::new(), &cfg, SearchMode::Narrow);
        assert!(narrow.has_dps_filter && narrow.matched_mods == 0 && narrow.has_comparability);
        assert!(should_auto_widen(&item, SearchMode::Narrow, 0, &narrow, &cfg));
        let wide = build_search_query(&item, &HashMap::new(), &cfg, SearchMode::Wide);
        assert!(wide.has_comparability);
    }

    #[test]
    fn unique_narrow_filters_numeric_rolls_while_wide_is_unrolled() {
        let raw = r#"Item Class: Belts
Rarity: Unique
Ingenuity
Utility Belt
--------
Item Level: 81
--------
74% increased bonuses gained from Equipped Rings"#;

        let item = parse_item(raw).unwrap();
        let mut stats = HashMap::new();
        stats.insert(
            stat_lookup_key("explicit", "#% increased bonuses gained from equipped rings"),
            "explicit.stat_ingenuity_rings".into(),
        );

        let cfg = Config::default();
        let narrow = build_search_query(&item, &stats, &cfg, SearchMode::Narrow);
        assert!(narrow.has_comparability);
        assert_eq!(narrow.matched_mods, 1);
        assert_eq!(
            narrow.payload["query"]["stats"][0]["filters"][0]["id"],
            "explicit.stat_ingenuity_rings"
        );
        assert_eq!(
            narrow.payload["query"]["stats"][0]["filters"][0]["value"]["min"],
            62.9
        );

        let wide = build_search_query(&item, &stats, &cfg, SearchMode::Wide);
        assert!(wide.has_comparability);
        assert_eq!(wide.matched_mods, 0);
        assert!(wide.payload["query"].get("stats").is_none());
    }

    #[test]
    fn unique_narrow_preserves_fractional_roll_bounds_and_skips_unbound_rolls() {
        let raw = r#"Item Class: Rings
Rarity: Unique
Tiny Roll Ring
Gold Ring
--------
Item Level: 80
--------
+0.5 to Critical Hit Chance
-10% to Fire Resistance"#;
        let item = parse_item(raw).unwrap();
        let mut stats = HashMap::new();
        stats.insert(
            stat_lookup_key("explicit", "+# to critical hit chance"),
            "explicit.stat_crit_flat".into(),
        );
        stats.insert(
            stat_lookup_key("explicit", "-#% to fire resistance"),
            "explicit.stat_neg_fire".into(),
        );

        let narrow = build_search_query(&item, &stats, &Config::default(), SearchMode::Narrow);
        // Fractional positive roll (0.5 * 0.85 = 0.425) is preserved without rounding down,
        // while the negative/unbound roll is excluded rather than counted as filtered without min.
        assert_eq!(narrow.matched_mods, 1);
        assert_eq!(
            narrow.payload["query"]["stats"][0]["filters"][0]["id"],
            "explicit.stat_crit_flat"
        );
        assert_eq!(
            narrow.payload["query"]["stats"][0]["filters"][0]["value"]["min"],
            0.425
        );
    }

    #[test]
    fn unique_narrow_keeps_fractional_precision_for_rolls_above_one() {
        let raw = r#"Item Class: Rings
Rarity: Unique
Tiny Roll Ring
Gold Ring
--------
Item Level: 80
--------
+1.5 to Critical Hit Chance"#;
        let item = parse_item(raw).unwrap();
        let mut stats = HashMap::new();
        stats.insert(
            stat_lookup_key("explicit", "+# to critical hit chance"),
            "explicit.stat_crit_flat".into(),
        );

        let narrow = build_search_query(&item, &stats, &Config::default(), SearchMode::Narrow);
        assert_eq!(narrow.matched_mods, 1);
        assert_eq!(
            narrow.payload["query"]["stats"][0]["filters"][0]["value"]["min"],
            1.275
        );
    }

    #[test]
    fn narrow_stat_min_does_not_floor_low_integer_rolls() {
        let raw = r#"Item Class: Wands
Rarity: Rare
Brimstone Spire
Siphoning Wand
--------
Item Level: 80
--------
+2 to Level of all Spell Skills"#;
        let item = parse_item(raw).unwrap();
        let mut stats = HashMap::new();
        stats.insert(
            stat_lookup_key("explicit", "+# to level of all spell skills"),
            "explicit.stat_spell_skills".into(),
        );

        let narrow = build_search_query(&item, &stats, &Config::default(), SearchMode::Narrow);
        assert_eq!(narrow.matched_mods, 1);
        // 2 * 0.85 = 1.7: must NOT floor to 1.0 (which would match +1 skill items).
        assert_eq!(
            narrow.payload["query"]["stats"][0]["filters"][0]["value"]["min"],
            1.7
        );
    }

    #[test]
    fn unidentified_unique_is_not_priced_by_base_alone() {
        let raw = r#"Item Class: Belts
Rarity: Unique
Utility Belt
--------
Item Level: 81
--------
Unidentified"#;

        let item = parse_item(raw).unwrap();
        assert!(item.unidentified);
        assert!(item.name.is_none());

        let built = build_search_query(&item, &HashMap::new(), &Config::default(), SearchMode::Narrow);
        assert!(
            !built.has_comparability,
            "unidentified unique must not be priced using base_type listings"
        );
    }

    #[test]
    fn rare_matching_only_a_base_implicit_is_not_comparable() {
        let raw = r#"Item Class: Rings
Rarity: Rare
Doom Loop
Gold Ring
--------
Item Level: 80
--------
12% increased Rarity of Items found (implicit)
--------
+30 to Spirit"#;
        let item = parse_item(raw).unwrap();
        let mut stats = HashMap::new();
        stats.insert(
            stat_lookup_key("implicit", "#% increased rarity of items found"),
            "implicit.stat_rarity".into(),
        );
        // The explicit `+30 to Spirit` is NOT in the index, so only the implicit matches.
        let built = build_search_query(&item, &stats, &Config::default(), SearchMode::Narrow);
        assert_eq!(built.matched_mods, 1, "fixture must match the implicit");
        assert!(
            !built.has_comparability,
            "a lone base implicit must not price arbitrary rares of that base"
        );

        stats.insert(
            stat_lookup_key("explicit", "+# to spirit"),
            "explicit.stat_spirit".into(),
        );
        let built = build_search_query(&item, &stats, &Config::default(), SearchMode::Narrow);
        assert!(built.has_comparability);
    }

    #[tokio::test]
    async fn stats_outage_still_prices_dps_comparable_weapons_but_not_rings() {
        let offline = || {
            Client::builder()
                .proxy(reqwest::Proxy::all("http://127.0.0.1:9").unwrap())
                .build()
                .unwrap()
        };
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-stats-outage-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let pricer = Trade2Pricer::new(
            offline(),
            Arc::new(RateLimiter::new()),
            Arc::new(Trade2StatsStore::new(dir.clone())),
            60,
            Duration::from_secs(10),
        );

        let weapon = parse_item(
            r#"Item Class: Quarterstaves
Rarity: Rare
Storm Pillar
Striking Quarterstaff
--------
Physical Damage: 120-240
Attacks per Second: 1.40
--------
Item Level: 82
--------
+25 to Strength"#,
        )
        .unwrap();
        let err = pricer
            .price_item(&weapon, "Runes of Aldur", &Config::default(), SearchMode::Narrow, &RequestCancel::never())
            .await
            .unwrap_err();
        assert!(
            !format!("{err:#}").contains("stat definitions unavailable"),
            "a DPS-comparable weapon must get past the stats outage to the search: {err:#}"
        );

        let ring = parse_item(
            r#"Item Class: Rings
Rarity: Rare
Doom Loop
Gold Ring
--------
Item Level: 80
--------
+30 to Spirit"#,
        )
        .unwrap();
        let err = pricer
            .price_item(&ring, "Runes of Aldur", &Config::default(), SearchMode::Narrow, &RequestCancel::never())
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("stat definitions unavailable"), "{err:#}");

        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn unidentified_item_with_implicit_refuses_without_loading_stats() {
        let raw = r#"Item Class: Rings
Rarity: Rare
Gold Ring
--------
Item Level: 80
--------
12% increased Rarity of Items found (implicit)
--------
Unidentified"#;
        let item = parse_item(raw).unwrap();
        assert!(item.unidentified);
        assert!(!item.mods.is_empty(), "fixture must carry a visible implicit");

        // Any network call fails immediately, so reaching `/data/stats` would surface an error.
        let offline = Client::builder()
            .proxy(reqwest::Proxy::all("http://127.0.0.1:9").unwrap())
            .build()
            .unwrap();
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-unid-stats-test-{}",
            std::process::id()
        ));
        let pricer = Trade2Pricer::new(
            offline,
            Arc::new(RateLimiter::new()),
            Arc::new(Trade2StatsStore::new(dir)),
            60,
            Duration::from_secs(10),
        );
        let res = pricer
            .price_item(
                &item,
                "Runes of Aldur",
                &Config::default(),
                SearchMode::Narrow,
                &RequestCancel::never(),
            )
            .await
            .expect("unidentified item must be refused locally, without network");
        assert!(res.unpriced);
        assert_eq!(
            res.note.as_deref(),
            Some("Unidentified item: identify before price-checking")
        );
    }

    #[test]
    fn unidentified_rare_weapon_is_not_priced_by_base_dps_alone() {
        let raw = r#"Item Class: Quarterstaves
Rarity: Rare
Striking Quarterstaff
--------
Physical Damage: 80-160
Attacks per Second: 1.40
--------
Requirements:
Level: 65
--------
Item Level: 82
--------
Unidentified"#;
        let item = parse_item(raw).unwrap();
        assert!(item.unidentified);

        for mode in [SearchMode::Narrow, SearchMode::Wide] {
            let built = build_search_query(&item, &HashMap::new(), &Config::default(), mode);
            assert!(
                !built.has_comparability,
                "unidentified rare must not be priced against identified listings ({mode:?})"
            );
        }
    }

    #[test]
    fn equal_currency_counts_pick_deterministically_with_secondary_note() {
        let listings = vec![
            Listing {
                amount: 1.0,
                currency: "divine".into(),
                account: "a".into(),
                indexed: String::new(),
                stack_size: None,
            },
            Listing {
                amount: 550.0,
                currency: "exalted".into(),
                account: "b".into(),
                indexed: String::new(),
                stack_size: None,
            },
        ];
        let (cur, vals, note) = select_primary_currency_group(&listings).unwrap();
        assert_eq!(cur, "divine");
        assert_eq!(vals, vec![1.0]);
        assert_eq!(
            note.as_deref(),
            Some("median of 1× divine; also 1× 550 exalted")
        );
    }

    #[test]
    fn listings_split_across_currencies_are_not_reported_as_partial_sample() {
        let listing = |amount: f64, currency: &str| Listing {
            amount,
            currency: currency.into(),
            account: "a".into(),
            indexed: String::new(),
            stack_size: None,
        };
        let mut listings = Vec::new();
        listings.extend((0..4).map(|_| listing(1.0, "divine")));
        listings.extend((0..3).map(|_| listing(500.0, "exalted")));
        listings.extend((0..3).map(|_| listing(3.0, "chaos")));

        let (_, primary, _) = select_primary_currency_group(&listings).unwrap();
        assert_eq!(primary.len(), 4);
        let (incomplete, note) = assess_sample_completeness(listings.len(), 10);
        assert!(!incomplete);
        assert!(note.is_none());
    }

    #[test]
    fn rejects_rare_query_without_any_comparable_stats_or_dps() {
        let raw = r#"Item Class: Rings
Rarity: Rare
Viper Loop
Breach Ring
--------
Item Level: 82
--------
+100 to maximum Life"#;

        let item = parse_item(raw).unwrap();
        let empty_stats = HashMap::new();
        let cfg = Config::default();

        let narrow = build_search_query(&item, &empty_stats, &cfg, SearchMode::Narrow);
        assert!(!narrow.has_comparability);

        let wide = build_search_query(&item, &empty_stats, &cfg, SearchMode::Wide);
        assert!(!wide.has_comparability);
    }

    #[tokio::test]
    async fn failed_stats_refresh_reports_stale_fallback_index() {
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-stale-stats-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        // Every request fails fast (closed local port), so `/data/stats` refresh errors out.
        let offline = Client::builder()
            .proxy(reqwest::Proxy::all("http://127.0.0.1:9").unwrap())
            .timeout(std::time::Duration::from_millis(500))
            .build()
            .unwrap();
        let store = Arc::new(Trade2StatsStore::new(dir.clone()));
        let mut entries = HashMap::new();
        entries.insert(
            "explicit::+# to maximum life".into(),
            "explicit.stat_1".into(),
        );
        *store.index.write().await = Some(StatIndexDisk {
            fetched_at_unix: 0,
            entries,
        });
        let pricer = Trade2Pricer::new(
            offline,
            Arc::new(RateLimiter::new()),
            store,
            60,
            Duration::from_secs(10),
        );

        let (index, stale) = pricer
            .load_or_fetch_stats(&RequestCancel::never())
            .await
            .unwrap();
        assert_eq!(index.len(), 1);
        assert!(stale, "stale fallback index must be flagged so results skip the cache");

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn in_memory_stats_index_respects_ttl() {
        let pricer = Trade2Pricer::new(
            Client::new(),
            Arc::new(RateLimiter::new()),
            Arc::new(Trade2StatsStore::new(std::env::temp_dir())),
            60,
            Duration::from_secs(10),
        );
        let mut entries = HashMap::new();
        entries.insert(
            "explicit::+# to maximum life".into(),
            "explicit.stat_1".into(),
        );

        let fresh = Some(StatIndexDisk {
            fetched_at_unix: 1000,
            entries: entries.clone(),
        });
        assert!(pricer.fresh_in_memory_stats(1030, &fresh).is_some());
        assert!(pricer.fresh_in_memory_stats(1060, &fresh).is_none());
    }

    #[tokio::test]
    async fn empty_stats_response_is_rejected_preserving_stale_index_and_skipping_cache() {
        // An empty HTTP 200 `{"result": []}` must fail parsing before overwriting disk/memory.
        let empty: TradeStatsResponse = serde_json::from_str(r#"{"result": []}"#).unwrap();
        assert!(parse_stats_response(empty).is_err());

        let missing: TradeStatsResponse = serde_json::from_str(r#"{}"#).unwrap();
        assert!(parse_stats_response(missing).is_err());

        // End-to-end check against a local mock `/data/stats` returning HTTP 200 `{"result": []}`:
        // stale in-memory/disk index is retained and `stats_stale == true` (forcing `skip_cache`).
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            if let Ok((mut stream, _)) = listener.accept().await {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                let mut req_buf = [0u8; 1024];
                let _ = stream.read(&mut req_buf).await;
                let resp = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 13\r\nConnection: close\r\n\r\n{\"result\":[]}";
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });

        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-stats-empty-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let store = Arc::new(Trade2StatsStore::new(dir.clone()));
        let mut prev_entries = HashMap::new();
        prev_entries.insert(
            stat_lookup_key("explicit", "+# to maximum life"),
            "explicit.stat_life".into(),
        );
        let stale_disk = StatIndexDisk {
            fetched_at_unix: 1, // expired
            entries: prev_entries.clone(),
        };
        fs::write(&store.cache_path, serde_json::to_string(&stale_disk).unwrap()).unwrap();
        *store.index.write().await = Some(stale_disk);

        let pricer = Trade2Pricer::new_with_base(
            Client::new(),
            Arc::new(RateLimiter::new()),
            store.clone(),
            60,
            format!("http://{addr}"),
        );

        let (loaded, stats_stale) = pricer
            .load_or_fetch_stats(&RequestCancel::never())
            .await
            .expect("stale index must be preserved when remote returns empty result");
        assert!(
            stats_stale,
            "empty remote stats must mark result stale so pricing sets skip_cache"
        );
        assert_eq!(loaded, prev_entries);

        // Disk cache must still contain the previous non-empty index.
        let disk_after: StatIndexDisk =
            serde_json::from_str(&fs::read_to_string(&store.cache_path).unwrap()).unwrap();
        assert_eq!(disk_after.entries, prev_entries);

        let _ = server.await;
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn fetch_response_skips_null_entries_and_keeps_valid_listings() {
        let json_body = r#"{
            "result": [
                null,
                {
                    "listing": {
                        "indexed": "2026-12-04T20:00:00Z",
                        "account": { "name": "exile_ok" },
                        "price": { "amount": 15.0, "currency": "divine" }
                    }
                },
                null
            ]
        }"#;
        let parsed: TradeFetchResponse = serde_json::from_str(json_body).unwrap();
        let listings = extract_listings_from_fetch(parsed, false);
        assert_eq!(listings.len(), 1);
        assert_eq!(listings[0].amount, 15.0);
        assert_eq!(listings[0].currency, "divine");
        assert_eq!(listings[0].account, "exile_ok");
    }

    #[test]
    fn stackable_fetch_normalizes_lot_buyouts_and_excludes_ambiguous_units() {
        let json_body = r#"{
            "result": [
                {
                    "listing": {
                        "indexed": "2026-12-04T20:00:00Z",
                        "account": { "name": "single" },
                        "price": { "type": "~b/o", "amount": 5.0, "currency": "exalted" }
                    },
                    "item": { "stackSize": 1 }
                },
                {
                    "listing": {
                        "indexed": "2026-12-04T20:01:00Z",
                        "account": { "name": "stack10" },
                        "price": { "type": "~b/o", "amount": 50.0, "currency": "exalted" }
                    },
                    "item": { "stackSize": 10, "note": "~b/o 50 exalted" }
                },
                {
                    "listing": {
                        "indexed": "2026-12-04T20:01:30Z",
                        "account": { "name": "tab_priced_stack" },
                        "price": { "type": "~price", "amount": 5.0, "currency": "exalted" }
                    },
                    "item": { "stackSize": 20 }
                },
                {
                    "listing": {
                        "indexed": "2026-12-04T20:02:00Z",
                        "account": { "name": "fraction20" },
                        "price": { "type": "~b/o", "amount": 5.0, "currency": "exalted" }
                    },
                    "item": { "stackSize": 20, "note": "~b/o 100/20 exalted" }
                },
                {
                    "listing": {
                        "indexed": "2026-12-04T20:03:00Z",
                        "account": { "name": "missing_stack" },
                        "price": { "type": "~b/o", "amount": 99.0, "currency": "exalted" }
                    }
                },
                {
                    "listing": {
                        "indexed": "2026-12-04T20:04:00Z",
                        "account": { "name": "unknown_type" },
                        "price": { "amount": 80.0, "currency": "exalted" }
                    },
                    "item": { "stackSize": 8 }
                }
            ]
        }"#;
        let parsed: TradeFetchResponse = serde_json::from_str(json_body).unwrap();
        let listings = extract_listings_from_fetch(parsed, true);
        assert_eq!(listings.len(), 3);
        for l in &listings {
            assert!((l.amount - 5.0).abs() < 1e-9, "expected 5.0 unit price, got {}", l.amount);
        }
        assert_eq!(listings[0].stack_size, Some(1));
        assert_eq!(listings[1].stack_size, Some(10));
        assert_eq!(listings[2].stack_size, Some(20));
    }

    #[test]
    fn select_trade2_league_errors_on_empty_or_wrong_realm_result() {
        assert!(select_trade2_league(&[], "poe2").is_err());

        let poe1_only = vec![TradeLeagueEntry {
            id: "Settlers".into(),
            realm: Some("pc".into()),
        }];
        assert!(select_trade2_league(&poe1_only, "poe2").is_err());

        let poe2_leagues = vec![
            TradeLeagueEntry {
                id: "Standard".into(),
                realm: Some("poe2".into()),
            },
            TradeLeagueEntry {
                id: "Runes of Aldur".into(),
                realm: Some("poe2".into()),
            },
        ];
        assert_eq!(
            select_trade2_league(&poe2_leagues, "poe2").unwrap(),
            "Runes of Aldur"
        );

        let entry = |id: &str| TradeLeagueEntry {
            id: id.into(),
            realm: Some("poe2".into()),
        };
        let only_non_trade = vec![entry("HC Runes of Aldur"), entry("SSF Runes of Aldur"), entry("Hardcore")];
        assert!(
            select_trade2_league(&only_non_trade, "poe2").is_err(),
            "must error instead of pricing on an SSF/Hardcore market"
        );
        let standard_fallback = vec![entry("Hardcore"), entry("Standard")];
        assert_eq!(select_trade2_league(&standard_fallback, "poe2").unwrap(), "Standard");
    }

    #[test]
    fn incomplete_fetched_sample_marks_skip_cache_and_reports_usable_count() {
        let (skip, note) = assess_sample_completeness(1, 10);
        assert!(skip);
        assert_eq!(note.as_deref(), Some("partial sample (1/10 usable listings)"));

        let (skip_ok, note_ok) = assess_sample_completeness(8, 10);
        assert!(!skip_ok);
        assert!(note_ok.is_none());

        let (skip_small, note_small) = assess_sample_completeness(1, 2);
        assert!(!skip_small);
        assert!(note_small.is_none());
    }

    #[test]
    fn mirrored_item_produces_distinct_trade2_query_from_unmirrored() {
        let raw_normal = r#"Item Class: Rings
Rarity: Rare
Viper Loop
Breach Ring
--------
Item Level: 82
--------
+100 to maximum Life"#;
        let raw_mirrored = r#"Item Class: Rings
Rarity: Rare
Viper Loop
Breach Ring
--------
Item Level: 82
--------
+100 to maximum Life
--------
Mirrored"#;
        let mut stats = HashMap::new();
        stats.insert(
            stat_lookup_key("explicit", "+# to maximum life"),
            "explicit.stat_life".into(),
        );
        let cfg = Config::default();
        let q_orig = build_search_query(
            &parse_item(raw_normal).unwrap(),
            &stats,
            &cfg,
            SearchMode::Narrow,
        );
        let q_mirrored = build_search_query(
            &parse_item(raw_mirrored).unwrap(),
            &stats,
            &cfg,
            SearchMode::Narrow,
        );
        assert_eq!(
            q_orig.payload["query"]["filters"]["misc_filters"]["filters"]["mirrored"]["option"],
            "false"
        );
        assert_eq!(
            q_mirrored.payload["query"]["filters"]["misc_filters"]["filters"]["mirrored"]["option"],
            "true"
        );
        assert_ne!(q_orig.payload, q_mirrored.payload);
    }

    #[tokio::test]
    async fn stats_ttl_starts_after_rate_limit_wait_and_fetch() {
        use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
        use std::sync::atomic::AtomicUsize;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_srv = hits.clone();
        let server = tokio::spawn(async move {
            let body = r#"{"result":[{"id":"explicit","entries":[{"id":"explicit.stat_life","text":"+# to maximum Life","type":"explicit"}]}]}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            while let Ok((mut stream, _)) = listener.accept().await {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                let mut req_buf = [0u8; 1024];
                let _ = stream.read(&mut req_buf).await;
                hits_srv.fetch_add(1, Ordering::SeqCst);
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });

        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-stats-ttl-after-wait-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let rl = Arc::new(RateLimiter::new());
        // Pause `trade2_data` for 2s — LONGER than the 1s stats TTL below.
        let mut pause_hdrs = HeaderMap::new();
        pause_hdrs.insert(HeaderName::from_static("retry-after"), HeaderValue::from_static("2"));
        rl.update_from_headers("trade2_data", &pause_hdrs, 429);

        let store = Arc::new(Trade2StatsStore::new(dir.clone()));
        let pricer = Trade2Pricer::new_with_base(
            Client::new(),
            rl,
            store,
            2, // 2s TTL: would already be expired if stamped before the 2s rate-limit wait!
            format!("http://{addr}"),
        );

        let (entries1, stale1) = pricer
            .load_or_fetch_stats(&RequestCancel::never())
            .await
            .unwrap();
        assert!(!stale1);
        assert_eq!(entries1.len(), 1);
        assert_eq!(hits.load(Ordering::SeqCst), 1);

        // Immediately checking again must hit the fresh cache instead of refetching `/data/stats`.
        let (entries2, stale2) = pricer
            .load_or_fetch_stats(&RequestCancel::never())
            .await
            .unwrap();
        assert!(!stale2);
        assert_eq!(entries2, entries1);
        assert_eq!(
            hits.load(Ordering::SeqCst),
            1,
            "freshly fetched stats must not immediately expire after a rate-limit wait"
        );

        server.abort();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn incomplete_or_contradictory_trade2_search_response_errors_instead_of_empty_market() {
        // Missing `result` must fail decoding rather than defaulting to empty market.
        assert!(serde_json::from_str::<TradeSearchResponse>(r#"{"id":"q1","total":5}"#).is_err());
        // Missing `total` must also fail decoding.
        assert!(serde_json::from_str::<TradeSearchResponse>(r#"{"id":"q1","result":[]}"#).is_err());

        // Contradictory empty `result` with positive `total` must error instead of returning
        // a cacheable "No matching listings found".
        let bad: TradeSearchResponse =
            serde_json::from_str(r#"{"id":"q1","result":[],"total":42}"#).unwrap();
        assert!(validate_search_response(bad).is_err());

        // Legitimate empty market (`total == 0`, `result == []`) and populated result succeed.
        let empty_ok: TradeSearchResponse =
            serde_json::from_str(r#"{"id":"q1","result":[],"total":0}"#).unwrap();
        assert!(validate_search_response(empty_ok).is_ok());

        let populated_ok: TradeSearchResponse =
            serde_json::from_str(r#"{"id":"q1","result":["abc"],"total":1}"#).unwrap();
        assert!(validate_search_response(populated_ok).is_ok());
    }

    #[test]
    fn wide_mode_prioritizes_explicit_affixes_over_matched_implicits() {
        let raw = "\
Item Class: Rings
Rarity: Rare
Doom Band
Breach Ring
--------
Item Level: 80
--------
+20 to Maximum Life (implicit)
+15% to Fire Resistance (implicit)
--------
+45 to Maximum Mana
";
        let item = crate::item::parse_item(raw).expect("ring should parse");
        let mut stats_map = HashMap::new();
        stats_map.insert(
            stat_lookup_key("implicit", "+# to Maximum Life"),
            "implicit.stat_3299347043".into(),
        );
        stats_map.insert(
            stat_lookup_key("implicit", "+#% to Fire Resistance"),
            "implicit.stat_3372524247".into(),
        );
        stats_map.insert(
            stat_lookup_key("explicit", "+# to Maximum Mana"),
            "explicit.stat_1050105434".into(),
        );

        let built = build_search_query(&item, &stats_map, &Config::default(), SearchMode::Wide);
        assert!(
            built.has_comparability,
            "Wide mode must match the explicit affix instead of letting 2 implicits exhaust max_mods"
        );
        assert_eq!(built.matched_mods, 2);
        let filters = built.payload["query"]["stats"][0]["filters"]
            .as_array()
            .expect("stats filters array");
        assert!(
            filters
                .iter()
                .any(|f| f["id"] == "explicit.stat_1050105434"),
            "explicit affix must be included in Wide search query: {:?}",
            filters
        );
    }

    #[test]
    fn unknown_base_magic_body_armour_in_narrow_is_explicitly_marked_as_category_fallback() {
        let raw = "\
Item Class: Body Armours
Rarity: Magic
Vigorous Expert Waxed Jacket of the Kiln
--------
Item Level: 78
--------
+85 to Maximum Life
+35% to Fire Resistance
";
        let item = crate::item::parse_item(raw).expect("magic body armour should parse");
        assert!(
            !item.base_type_exact,
            "affixed magic body armour without known base table should have base_type_exact=false"
        );
        let mut stats_map = HashMap::new();
        stats_map.insert(
            stat_lookup_key("explicit", "+# to Maximum Life"),
            "explicit.stat_3299347043".into(),
        );
        let built = build_search_query(&item, &stats_map, &Config::default(), SearchMode::Narrow);
        assert!(built.has_comparability);
        assert!(
            built.category_fallback_in_narrow,
            "Narrow query falling back to slot category armour.chest must flag category_fallback_in_narrow"
        );
        assert_eq!(
            built.payload["query"]["filters"]["type_filters"]["filters"]["category"]["option"],
            "armour.chest"
        );
    }
}
