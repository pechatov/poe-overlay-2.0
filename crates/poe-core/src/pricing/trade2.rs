use crate::config::{Config, SearchMode};
use crate::item::{ItemKind, ItemRarity, ModKind, ModLine, ParsedItem};
use crate::pricing::ninja::url_encode;
use crate::pricing::{Listing, PriceResult, PriceSource, summarize_prices};
use crate::ratelimit::RateLimiter;
use anyhow::{Context, Result};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::RwLock;
use tracing::{debug, info};

const TRADE2_BASE: &str = "https://www.pathofexile.com/api/trade2";

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StatIndexDisk {
    fetched_at_unix: u64,
    /// (stat_group_id, normalized_template_lower) -> stat_id
    entries: HashMap<String, String>,
}

pub struct Trade2Pricer {
    http: Client,
    rate_limiter: Arc<RateLimiter>,
    stats_cache_path: PathBuf,
    stats_ttl_secs: u64,
    stats_index: RwLock<Option<HashMap<String, String>>>,
}

impl Trade2Pricer {
    pub fn new(
        http: Client,
        rate_limiter: Arc<RateLimiter>,
        cache_dir: PathBuf,
        stats_ttl_secs: u64,
    ) -> Self {
        Self {
            http,
            rate_limiter,
            stats_cache_path: cache_dir.join("trade2_stats.json"),
            stats_ttl_secs,
            stats_index: RwLock::new(None),
        }
    }

    pub async fn price_item(
        &self,
        item: &ParsedItem,
        league: &str,
        config: &Config,
        mode: SearchMode,
    ) -> Result<PriceResult> {
        let stats_map = if matches!(item.rarity, ItemRarity::Rare | ItemRarity::Magic)
            && !item.mods.is_empty()
        {
            self.load_or_fetch_stats().await.unwrap_or_default()
        } else {
            HashMap::new()
        };

        let (payload, matched_mods) = build_search_query(item, &stats_map, config, mode);
        let mut search = self
            .execute_search(league, &config.realm, &payload)
            .await?;

        let mut mode_used = match mode {
            SearchMode::Narrow => format!("narrow ({matched_mods} mods)"),
            SearchMode::Wide => format!("wide ({matched_mods} mods)"),
        };

        // Auto-widen if Narrow produced too few listings on a Rare item.
        if mode == SearchMode::Narrow
            && item.rarity == ItemRarity::Rare
            && search.result.len() < config.pricing.min_listings_before_widen
            && matched_mods > 0
        {
            let (wide_payload, wide_mods) =
                build_search_query(item, &stats_map, config, SearchMode::Wide);
            if let Ok(wide_res) = self
                .execute_search(league, &config.realm, &wide_payload)
                .await
                && wide_res.result.len() > search.result.len()
            {
                search = wide_res;
                mode_used = format!("auto-wide ({wide_mods} mods)");
            }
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
                currency: "exalted".into(),
                min: 0.0,
                median: 0.0,
                mean: 0.0,
                total_listings: 0,
                listings: vec![],
                stack_total: None,
                trade_url,
                mode_used,
                cached: false,
                note: Some("No matching listings found".into()),
            });
        }

        let take_n = config.pricing.max_listings.clamp(1, 10);
        let ids: Vec<&str> = search.result.iter().take(take_n).map(String::as_str).collect();
        let listings = self
            .fetch_listings(&ids, &search.id, &config.realm)
            .await?;

        // Choose dominant currency across returned listings so median isn't skewed across currencies.
        let mut by_currency: HashMap<String, Vec<f64>> = HashMap::new();
        for l in &listings {
            if l.amount > 0.0 {
                by_currency
                    .entry(l.currency.clone())
                    .or_default()
                    .push(l.amount);
            }
        }

        let (currency, amounts) = by_currency
            .into_iter()
            .max_by_key(|(_, vals)| vals.len())
            .unwrap_or_else(|| ("exalted".to_string(), vec![]));

        let (min, median, mean) = summarize_prices(amounts);

        Ok(PriceResult {
            source: PriceSource::Trade2,
            currency,
            min,
            median,
            mean,
            total_listings: search.total,
            listings,
            stack_total: None,
            trade_url,
            mode_used,
            cached: false,
            note: None,
        })
    }

    async fn execute_search(
        &self,
        league: &str,
        realm: &str,
        payload: &Value,
    ) -> Result<TradeSearchResponse> {
        self.rate_limiter.acquire("trade2_search").await;
        let url = format!(
            "{TRADE2_BASE}/search/{}/{}",
            url_encode(realm),
            url_encode(league)
        );
        debug!(%url, "POST trade2 search");
        let resp = self.http.post(&url).json(payload).send().await?;
        let status = resp.status();
        self.rate_limiter
            .update_from_headers("trade2_search", resp.headers(), status.as_u16());

        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            anyhow::bail!("trade2 search HTTP {}: {}", status.as_u16(), truncate(&body, 180));
        }

        let parsed: TradeSearchResponse = resp
            .json()
            .await
            .context("failed to decode trade2 search JSON")?;
        Ok(parsed)
    }

    async fn fetch_listings(
        &self,
        ids: &[&str],
        query_id: &str,
        realm: &str,
    ) -> Result<Vec<Listing>> {
        self.rate_limiter.acquire("trade2_fetch").await;
        let joined = ids.join(",");
        let url = format!(
            "{TRADE2_BASE}/fetch/{joined}?query={}&realm={}",
            url_encode(query_id),
            url_encode(realm)
        );
        debug!(count = ids.len(), "GET trade2 fetch");
        let resp = self.http.get(&url).send().await?;
        let status = resp.status();
        self.rate_limiter
            .update_from_headers("trade2_fetch", resp.headers(), status.as_u16());

        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            anyhow::bail!("trade2 fetch HTTP {}: {}", status.as_u16(), truncate(&body, 180));
        }

        let parsed: TradeFetchResponse = resp
            .json()
            .await
            .context("failed to decode trade2 fetch JSON")?;

        let mut listings = Vec::new();
        for entry in parsed.result {
            if let Some(price) = entry.listing.price {
                listings.push(Listing {
                    amount: price.amount,
                    currency: price.currency,
                    account: entry.listing.account.name,
                    indexed: entry.listing.indexed,
                });
            }
        }
        Ok(listings)
    }

    async fn load_or_fetch_stats(&self) -> Result<HashMap<String, String>> {
        if let Some(mem) = self.stats_index.read().await.clone() {
            return Ok(mem);
        }

        let now = now_unix();
        if self.stats_cache_path.exists()
            && let Ok(raw) = fs::read_to_string(&self.stats_cache_path)
            && let Ok(disk) = serde_json::from_str::<StatIndexDisk>(&raw)
            && now.saturating_sub(disk.fetched_at_unix) < self.stats_ttl_secs
            && !disk.entries.is_empty()
        {
            *self.stats_index.write().await = Some(disk.entries.clone());
            return Ok(disk.entries);
        }

        info!("fetching trade2 stat definitions");
        let url = format!("{TRADE2_BASE}/data/stats");
        let resp = self.http.get(&url).send().await?;
        if !resp.status().is_success() {
            anyhow::bail!("trade2 data/stats HTTP {}", resp.status());
        }
        let body: TradeStatsResponse = resp.json().await?;

        let mut entries = HashMap::new();
        for group in body.result {
            let group_id = group.id.to_ascii_lowercase();
            for entry in group.entries {
                let key = stat_lookup_key(&group_id, &entry.text);
                entries.entry(key).or_insert(entry.id);
            }
        }

        if let Some(parent) = self.stats_cache_path.parent() {
            let _ = fs::create_dir_all(parent);
        }
        let disk = StatIndexDisk {
            fetched_at_unix: now,
            entries: entries.clone(),
        };
        if let Ok(json_str) = serde_json::to_string(&disk) {
            let _ = fs::write(&self.stats_cache_path, json_str);
        }

        *self.stats_index.write().await = Some(entries.clone());
        Ok(entries)
    }
}

pub async fn discover_active_league(http: &Client, realm: &str) -> Result<String> {
    let url = format!("{TRADE2_BASE}/data/leagues");
    let resp = http.get(&url).send().await?;
    if !resp.status().is_success() {
        anyhow::bail!("trade2 data/leagues HTTP {}", resp.status());
    }
    let parsed: TradeLeaguesResponse = resp.json().await?;
    // Prefer the first non-Standard, non-Hardcore, non-SSF league matching our realm.
    let candidate = parsed
        .result
        .iter()
        .find(|l| {
            l.realm.as_deref().unwrap_or("poe2") == realm
                && !l.id.eq_ignore_ascii_case("Standard")
                && !l.id.to_ascii_lowercase().contains("hardcore")
                && !l.id.to_ascii_lowercase().contains("ssf")
        })
        .or_else(|| {
            parsed
                .result
                .iter()
                .find(|l| l.realm.as_deref().unwrap_or("poe2") == realm)
        })
        .or_else(|| parsed.result.first());

    match candidate {
        Some(l) => Ok(l.id.clone()),
        None => Ok("Standard".to_string()),
    }
}

/// Build an official PoE 2 trade2 search JSON payload from a parsed item.
pub fn build_search_query(
    item: &ParsedItem,
    stats_map: &HashMap<String, String>,
    config: &Config,
    mode: SearchMode,
) -> (Value, usize) {
    let mut query = serde_json::Map::new();
    query.insert("status".into(), json!({ "option": "online" }));

    match item.rarity {
        ItemRarity::Unique => {
            if let Some(name) = &item.name {
                query.insert("name".into(), json!(name));
            }
            query.insert("type".into(), json!(item.base_type));
        }
        ItemRarity::Currency | ItemRarity::Gem | ItemRarity::Normal => {
            query.insert("type".into(), json!(item.base_type));
        }
        ItemRarity::Rare | ItemRarity::Magic | ItemRarity::Unknown => {
            if item.kind == ItemKind::Waystone {
                query.insert("type".into(), json!(item.base_type));
            } else if mode == SearchMode::Narrow {
                query.insert("type".into(), json!(item.base_type));
            }
        }
    }

    let mut stat_filters: Vec<Value> = Vec::new();
    if matches!(item.rarity, ItemRarity::Rare | ItemRarity::Magic) && !stats_map.is_empty() {
        let factor = match mode {
            SearchMode::Narrow => config.pricing.narrow_stat_factor,
            SearchMode::Wide => config.pricing.wide_stat_factor,
        };
        let max_mods = match mode {
            SearchMode::Narrow => 4,
            SearchMode::Wide => 2,
        };

        for m in &item.mods {
            if stat_filters.len() >= max_mods {
                break;
            }
            if matches!(m.kind, ModKind::Rune | ModKind::Enchant) {
                continue;
            }
            if let Some(stat_id) = match_mod_to_stat_id(m, stats_map) {
                let mut filter = json!({ "id": stat_id });
                if let Some(&first_val) = m.values.first()
                    && first_val > 0.0
                {
                    let avg = if m.values.len() == 2 {
                        (m.values[0] + m.values[1]) * 0.5
                    } else {
                        first_val
                    };
                    let min_val = (avg * factor).floor();
                    if min_val >= 1.0 {
                        filter["value"] = json!({ "min": min_val });
                    }
                }
                stat_filters.push(filter);
            }
        }
    }

    let matched_count = stat_filters.len();
    if !stat_filters.is_empty() {
        query.insert(
            "stats".into(),
            json!([{ "type": "and", "filters": stat_filters }]),
        );
    }

    // Add misc / equipment filters when useful.
    let mut filters = serde_json::Map::new();
    if let Some(tier) = item.waystone_tier {
        filters.insert(
            "map_filters".into(),
            json!({ "filters": { "map_tier": { "min": tier, "max": tier } } }),
        );
    }
    if let Some(glvl) = item.gem_level
        && item.kind == ItemKind::Gem
    {
        filters.insert(
            "misc_filters".into(),
            json!({ "filters": { "gem_level": { "min": glvl } } }),
        );
    }
    if item.rarity == ItemRarity::Rare
        && let Some(dps) = item.stats.dps
        && dps >= 150.0
    {
        let factor = match mode {
            SearchMode::Narrow => 0.90,
            SearchMode::Wide => 0.80,
        };
        filters.insert(
            "equipment_filters".into(),
            json!({ "filters": { "dps": { "min": (dps * factor).floor() } } }),
        );
    }

    if !filters.is_empty() {
        query.insert("filters".into(), Value::Object(filters));
    }

    let payload = json!({
        "query": Value::Object(query),
        "sort": { "price": "asc" }
    });
    (payload, matched_count)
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
        // Also try without leading `+` (trade2 sometimes omits `+` or includes it).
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
    #[serde(default)]
    result: Vec<String>,
    #[serde(default)]
    total: usize,
}

#[derive(Debug, Deserialize)]
struct TradeFetchResponse {
    #[serde(default)]
    result: Vec<TradeFetchEntry>,
}

#[derive(Debug, Deserialize)]
struct TradeFetchEntry {
    listing: TradeListingRaw,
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
        let (payload, matched) = build_search_query(&item, &stats, &cfg, SearchMode::Narrow);
        assert_eq!(matched, 2);
        assert_eq!(payload["query"]["type"], "Breach Ring");
        assert_eq!(
            payload["query"]["stats"][0]["filters"][0]["id"],
            "explicit.stat_3299347043"
        );
        assert_eq!(payload["query"]["stats"][0]["filters"][0]["value"]["min"], 85.0);
    }
}
