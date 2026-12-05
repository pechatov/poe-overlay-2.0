use crate::item::{ItemKind, ParsedItem};
use crate::pricing::{PriceResult, PriceSource, PricingError, round2};
use crate::ratelimit::RequestCancel;
use anyhow::Result;
use reqwest::Client;
use serde::Deserialize;
use std::collections::HashMap;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::RwLock;
use tracing::{debug, info};


#[derive(Debug, Clone)]
pub(crate) struct CommodityQuote {
    /// Confirmed currency of `primary_value` (e.g. "divine" or "exalted").
    pub(crate) primary_currency: String,
    pub(crate) primary_value: f64,
    /// Optional converted value in Exalted Orbs (only populated when API supplies a verified rate).
    pub(crate) exalted_value: Option<f64>,
    pub(crate) source: PriceSource,
    /// Exchange volume reported by poe.ninja (None when API provides no volume).
    pub(crate) volume: Option<usize>,
    pub(crate) change_7d: Option<f64>,
}

#[derive(Debug, Clone)]
struct CategorySnapshot {
    fetched_at: Instant,
    quotes: HashMap<String, CommodityQuote>,
}

/// Bulk commodity pricer backed by poe.ninja PoE 2 exchange API.
pub struct CommodityPricer {
    http: Client,
    /// Equals `cache.currency_ttl_secs`; snapshot age bounds quote age, so results are never
    /// re-cached in `PriceCache` (which would extend a quote past its configured lifetime).
    snapshot_ttl: Duration,
    snapshots: RwLock<HashMap<(String, String), CategorySnapshot>>,
}

impl CommodityPricer {
    pub fn new(http: Client, snapshot_ttl: Duration) -> Self {
        Self {
            http,
            snapshot_ttl,
            snapshots: RwLock::new(HashMap::new()),
        }
    }

    pub async fn lookup(
        &self,
        item: &ParsedItem,
        league: &str,
        cancel: &RequestCancel,
    ) -> Result<Option<PriceResult>> {
        Ok(self
            .lookup_with_origin(item, league, cancel)
            .await?
            .map(|(res, _, _)| res))
    }

    /// Look up a commodity quote and return `(result, origin_unix, snapshot_ttl_secs)` so callers
    /// can persist fresh poe.ninja quotes to `PriceCache` with their ORIGINAL fetch timestamp and
    /// expiration (surviving offline daemon restarts without extending TTL).
    pub async fn lookup_with_origin(
        &self,
        item: &ParsedItem,
        league: &str,
        cancel: &RequestCancel,
    ) -> Result<Option<(PriceResult, u64, u64)>> {
        if cancel.is_cancelled() {
            return Err(PricingError::Cancelled.into());
        }
        let categories = overview_types_for_kind(item.kind);
        let key = item.base_type.to_ascii_lowercase();
        let mut matched: Option<(CommodityQuote, Instant)> = None;

        // Check each category incrementally: return immediately once a fresh quote is found
        // instead of waiting for unrelated fallback categories to finish fetching.
        for &cat in categories {
            if cancel.is_cancelled() {
                return Err(PricingError::Cancelled.into());
            }
            if let Some((q, fetched_at)) = self.fresh_quote_in_category(league, cat, &key).await {
                matched = Some((q, fetched_at));
                break;
            }
            if !self.is_category_fresh(league, cat).await {
                let fetch_res = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Err(PricingError::Cancelled.into()),
                    res = self.fetch_poe_ninja_exchange(league, cat) => res,
                };
                if cancel.is_cancelled() {
                    return Err(PricingError::Cancelled.into());
                }
                if let Ok(items) = fetch_res {
                    // Take the match from the response itself: the TTL governs only snapshot
                    // REUSE, so even `currency_ttl_secs = 0` still prices from a fresh fetch.
                    let fetched = items.get(&key).cloned();
                    let fetched_at = Instant::now();
                    self.replace_category_snapshot_at(
                        league,
                        cat,
                        fetched_at,
                        items.into_iter().collect(),
                    )
                    .await;
                    if let Some(q) = fetched {
                        matched = Some((q, fetched_at));
                        break;
                    }
                }
            }
        }

        let Some((quote, fetched_at)) = matched else {
            return Ok(None);
        };

        // Preserve full unit-price precision before stack multiplication; only convert to exalted
        // when a verified rate exists, otherwise report in the confirmed primary currency.
        let (currency, unit_price, note) = if quote.primary_currency == "divine" {
            if let Some(ex_val) = quote.exalted_value {
                if quote.primary_value >= 0.9 && key != "divine orb" {
                    let mut n = format!("≈ {} ex", round2(ex_val));
                    if let Some(chg) = quote.change_7d {
                        n.push_str(&format!("  •  7d {chg:+.1}%"));
                    }
                    ("divine".to_string(), quote.primary_value, Some(n))
                } else {
                    let note = quote.change_7d.map(|chg| format!("7d {chg:+.1}%"));
                    ("exalted".to_string(), ex_val, note)
                }
            } else {
                let note = quote.change_7d.map(|chg| format!("7d {chg:+.1}%"));
                ("divine".to_string(), quote.primary_value, note)
            }
        } else {
            let note = quote.change_7d.map(|chg| format!("7d {chg:+.1}%"));
            (quote.primary_currency.clone(), quote.primary_value, note)
        };

        let exchange_volume_currency = quote
            .volume
            .map(|_| quote.primary_currency.clone());

        let elapsed_secs = fetched_at.elapsed().as_secs();
        let ttl_secs = self.snapshot_ttl.as_secs();
        let origin_unix = now_unix().saturating_sub(elapsed_secs);
        let can_cache = ttl_secs > 0 && elapsed_secs < ttl_secs;

        Ok(Some((
            PriceResult {
                source: quote.source,
                currency,
                min: unit_price,
                median: unit_price,
                mean: unit_price,
                total_listings: None,
                exchange_volume: quote.volume,
                exchange_volume_currency,
                listings: vec![],
                stack_total: item.stack_size.map(|s| unit_price * (s as f64)),
                trade_url: None,
                mode_used: "commodity".into(),
                cached: false,
                unpriced: false,
                skip_cache: !can_cache,
                note,
                league: Some(league.to_string()),
                league_stale: false,
            },
            origin_unix,
            ttl_secs,
        )))
    }

    async fn is_category_fresh(&self, league: &str, category: &str) -> bool {
        let guard = self.snapshots.read().await;
        guard
            .get(&(league.to_string(), category.to_string()))
            .is_some_and(|s| s.fetched_at.elapsed() < self.snapshot_ttl)
    }

    async fn fresh_quote_in_category(
        &self,
        league: &str,
        category: &str,
        key: &str,
    ) -> Option<(CommodityQuote, Instant)> {
        let guard = self.snapshots.read().await;
        guard
            .get(&(league.to_string(), category.to_string()))
            .filter(|snap| snap.fetched_at.elapsed() < self.snapshot_ttl)
            .and_then(|snap| snap.quotes.get(key).map(|q| (q.clone(), snap.fetched_at)))
    }

    async fn replace_category_snapshot_at(
        &self,
        league: &str,
        category: &str,
        fetched_at: Instant,
        items: Vec<(String, CommodityQuote)>,
    ) {
        let mut map = HashMap::with_capacity(items.len());
        for (name, q) in items {
            map.insert(name, q);
        }
        let mut guard = self.snapshots.write().await;
        guard.insert(
            (league.to_string(), category.to_string()),
            CategorySnapshot {
                fetched_at,
                quotes: map,
            },
        );
    }

    #[cfg(test)]
    async fn replace_category_snapshot(
        &self,
        league: &str,
        category: &str,
        items: Vec<(String, CommodityQuote)>,
    ) {
        self.replace_category_snapshot_at(league, category, Instant::now(), items)
            .await;
    }

    #[cfg(test)]
    pub(crate) async fn seed_snapshot_for_test(
        &self,
        league: &str,
        category: &str,
        fetched_at: Instant,
        item_key: &str,
        exalted_value: f64,
    ) {
        self.replace_category_snapshot_at(
            league,
            category,
            fetched_at,
            vec![(
                item_key.to_string(),
                CommodityQuote {
                    source: PriceSource::PoeNinja,
                    primary_currency: "exalted".into(),
                    primary_value: exalted_value,
                    exalted_value: Some(exalted_value),
                    volume: Some(100),
                    change_7d: None,
                },
            )],
        )
        .await;
    }

    async fn fetch_poe_ninja_exchange(
        &self,
        league: &str,
        overview_type: &str,
    ) -> Result<HashMap<String, CommodityQuote>> {
        let url = format!(
            "https://poe.ninja/poe2/api/economy/exchange/current/overview?league={}&type={}",
            url_encode(league),
            url_encode(overview_type)
        );
        debug!(%url, "fetching poe.ninja exchange overview");
        let resp = self.http.get(&url).send().await?;
        if !resp.status().is_success() {
            anyhow::bail!("poe.ninja HTTP {}", resp.status());
        }

        let body: PoeNinjaExchangeResponse = resp.json().await?;
        let out = parse_poe_ninja_response(body)?;
        info!(
            league,
            overview_type,
            count = out.len(),
            "loaded poe.ninja exchange snapshot"
        );
        Ok(out)
    }
}

/// Returns one quote per item name. Synthetic core pairs (divine/exalted/chaos from
/// `core.rates`) take priority over a duplicate `lines` entry because they define the
/// conversion rates used for every other quote.
fn parse_poe_ninja_response(
    body: PoeNinjaExchangeResponse,
) -> Result<HashMap<String, CommodityQuote>> {
    let core = body
        .core
        .ok_or_else(|| anyhow::anyhow!("poe.ninja response missing core metadata"))?;
    let primary = core.primary.trim().to_ascii_lowercase();
    if primary.is_empty() {
        anyhow::bail!("poe.ninja response missing core.primary currency");
    }

    let ex_per_primary: Option<f64> = if primary == "exalted" {
        Some(1.0)
    } else {
        core.rates
            .get("exalted")
            .copied()
            .filter(|&r| r.is_finite() && r > 0.0)
    };

    let mut id_to_name: HashMap<String, String> =
        body.items.into_iter().map(|i| (i.id, i.name)).collect();
    for c_item in &core.items {
        id_to_name
            .entry(c_item.id.clone())
            .or_insert_with(|| c_item.name.clone());
    }

    let mut out: HashMap<String, CommodityQuote> = HashMap::new();

    // Synthesize core currency pairs ONLY when the required exchange rates are actually present.
    if primary == "divine"
        && let Some(ex_rate) = ex_per_primary
    {
        out.insert(
            "divine orb".to_string(),
            CommodityQuote {
                primary_currency: "divine".into(),
                primary_value: 1.0,
                exalted_value: Some(ex_rate),
                source: PriceSource::PoeNinja,
                volume: None,
                change_7d: None,
            },
        );
        out.insert(
            "exalted orb".to_string(),
            CommodityQuote {
                primary_currency: "divine".into(),
                primary_value: 1.0 / ex_rate,
                exalted_value: Some(1.0),
                source: PriceSource::PoeNinja,
                volume: None,
                change_7d: None,
            },
        );
        if let Some(&chaos_per_div) = core.rates.get("chaos")
            && chaos_per_div.is_finite()
            && chaos_per_div > 0.0
        {
            out.insert(
                "chaos orb".to_string(),
                CommodityQuote {
                    primary_currency: "divine".into(),
                    primary_value: 1.0 / chaos_per_div,
                    exalted_value: Some(ex_rate / chaos_per_div),
                    source: PriceSource::PoeNinja,
                    volume: None,
                    change_7d: None,
                },
            );
        }
    }

    for line in body.lines {
        if let Some(name) = id_to_name.get(&line.id)
            && line.primary_value.is_finite()
            && line.primary_value > 0.0
        {
            let ex_val = ex_per_primary.map(|rate| line.primary_value * rate);
            let volume = line
                .volume_primary_value
                .filter(|&v| v.is_finite() && v > 0.0)
                .map(|v| v.round().max(1.0) as usize);
            out.entry(name.to_ascii_lowercase()).or_insert(CommodityQuote {
                primary_currency: primary.clone(),
                primary_value: line.primary_value,
                exalted_value: ex_val,
                source: PriceSource::PoeNinja,
                volume,
                change_7d: line.sparkline.and_then(|s| s.total_change),
            });
        }
    }

    Ok(out)
}

fn overview_types_for_kind(kind: ItemKind) -> &'static [&'static str] {
    match kind {
        ItemKind::Currency => &["Currency"],
        ItemKind::RuneOrSoulCore => &["Runes", "SoulCores", "Currency"],
        ItemKind::Essence => &["Essences", "Currency"],
        ItemKind::Omen => &["Ritual", "Omens", "Currency"],
        ItemKind::Catalyst => &["Breach", "Catalysts", "Currency"],
        ItemKind::DistilledEmotion => &["Delirium", "Currency"],
        ItemKind::Fragment => &["Fragments", "Expedition", "Ultimatum", "Currency"],
        _ => &["Currency"],
    }
}

fn is_permanent_or_non_trade_softcore(name: &str) -> bool {
    let lower = name.trim().to_ascii_lowercase();
    lower == "standard"
        || lower.starts_with("standard ")
        || lower.contains("hardcore")
        || lower.starts_with("hc ")
        || lower.contains("ssf")
        || lower.contains("ruthless")
}

/// Only a public, softcore, temporary trade league qualifies. With none listed, return `None` so
/// the realm-checked trade2 discovery decides instead of guessing SSF/Hardcore/private/Standard.
fn select_active_softcore_league(leagues: &[PoeNinjaLeague]) -> Option<String> {
    let trade_league =
        |l: &&PoeNinjaLeague| !l.hardcore && !l.is_private && !is_permanent_or_non_trade_softcore(&l.name);
    leagues
        .iter()
        .filter(trade_league)
        .find(|l| l.indexed)
        .or_else(|| leagues.iter().find(trade_league))
        .map(|l| l.name.clone())
}

/// Discover active PoE 2 softcore trade league via `poe.ninja/poe2/api/data/index-state`.
pub async fn discover_active_league_ninja(http: &Client) -> Result<String> {
    let url = "https://poe.ninja/poe2/api/data/index-state";
    let resp = http.get(url).send().await?;
    if !resp.status().is_success() {
        anyhow::bail!("poe.ninja index-state HTTP {}", resp.status());
    }
    let body: PoeNinjaIndexState = resp.json().await?;
    match select_active_softcore_league(&body.economy_leagues) {
        Some(name) => Ok(name),
        None => anyhow::bail!("poe.ninja listed no public softcore temporary trade league"),
    }
}

#[derive(Debug, Deserialize)]
struct PoeNinjaIndexState {
    #[serde(rename = "economyLeagues", default)]
    economy_leagues: Vec<PoeNinjaLeague>,
}

#[derive(Debug, Deserialize)]
struct PoeNinjaLeague {
    name: String,
    #[serde(default)]
    hardcore: bool,
    #[serde(default)]
    indexed: bool,
    #[serde(rename = "isPrivate", default)]
    is_private: bool,
}

#[derive(Debug, Deserialize)]
struct PoeNinjaExchangeResponse {
    core: Option<PoeNinjaCore>,
    #[serde(default)]
    items: Vec<PoeNinjaItemMeta>,
    #[serde(default)]
    lines: Vec<PoeNinjaLine>,
}

#[derive(Debug, Deserialize)]
struct PoeNinjaCore {
    #[serde(default)]
    primary: String,
    #[serde(default)]
    rates: HashMap<String, f64>,
    #[serde(default)]
    items: Vec<PoeNinjaItemMeta>,
}

#[derive(Debug, Deserialize)]
struct PoeNinjaItemMeta {
    id: String,
    name: String,
}

#[derive(Debug, Deserialize)]
struct PoeNinjaLine {
    id: String,
    #[serde(rename = "primaryValue", default)]
    primary_value: f64,
    #[serde(rename = "volumePrimaryValue")]
    volume_primary_value: Option<f64>,
    sparkline: Option<PoeNinjaSparkline>,
}

#[derive(Debug, Deserialize)]
struct PoeNinjaSparkline {
    #[serde(rename = "totalChange")]
    total_change: Option<f64>,
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

pub fn url_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char);
            }
            b' ' => out.push_str("%20"),
            other => {
                use std::fmt::Write;
                let _ = write!(&mut out, "%{other:02X}");
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEST_TTL: Duration = Duration::from_secs(60);

    #[tokio::test]
    async fn snapshot_respects_configured_ttl_and_results_are_not_recached() {
        let pricer = CommodityPricer::new(Client::new(), Duration::from_millis(80));
        pricer
            .replace_category_snapshot(
                "Runes of Aldur",
                "Currency",
                vec![("divine orb".into(), dummy_quote(500.0))],
            )
            .await;
        assert!(pricer.is_category_fresh("Runes of Aldur", "Currency").await);

        let raw = "Item Class: Stackable Currency\nRarity: Currency\nDivine Orb\n--------\nStack Size: 1/20";
        let item = crate::item::parse_item(raw).unwrap();
        let res = pricer
            .lookup(&item, "Runes of Aldur", &RequestCancel::never())
            .await
            .unwrap()
            .unwrap();
        assert!(res.skip_cache, "snapshot quotes must not be re-cached past their TTL");

        tokio::time::sleep(Duration::from_millis(120)).await;
        assert!(!pricer.is_category_fresh("Runes of Aldur", "Currency").await);
    }

    fn dummy_quote(ex: f64) -> CommodityQuote {
        CommodityQuote {
            primary_currency: "divine".into(),
            primary_value: ex / 500.0,
            exalted_value: Some(ex),
            source: PriceSource::PoeNinja,
            volume: Some(10),
            change_7d: None,
        }
    }

    #[tokio::test]
    async fn category_snapshots_are_independent_and_replace_stale_quotes() {
        let pricer = CommodityPricer::new(Client::new(), TEST_TTL);
        pricer
            .replace_category_snapshot(
                "Runes of Aldur",
                "Currency",
                vec![
                    ("divine orb".into(), dummy_quote(500.0)),
                    ("removed orb".into(), dummy_quote(10.0)),
                ],
            )
            .await;

        {
            let guard = pricer.snapshots.read().await;
            assert!(guard.contains_key(&("Runes of Aldur".into(), "Currency".into())));
            assert!(!guard.contains_key(&("Runes of Aldur".into(), "Essences".into())));
        }

        pricer
            .replace_category_snapshot(
                "Runes of Aldur",
                "Currency",
                vec![("divine orb".into(), dummy_quote(550.0))],
            )
            .await;
        {
            let guard = pricer.snapshots.read().await;
            let snap = &guard[&("Runes of Aldur".into(), "Currency".into())];
            assert_eq!(snap.quotes["divine orb"].exalted_value, Some(550.0));
            assert!(!snap.quotes.contains_key("removed orb"));
        }
    }

    #[tokio::test]
    async fn expired_snapshot_is_not_served_as_fresh() {
        let pricer = CommodityPricer::new(Client::new(), TEST_TTL);
        {
            let mut map = HashMap::new();
            map.insert("divine orb".into(), dummy_quote(500.0));
            let mut guard = pricer.snapshots.write().await;
            guard.insert(
                ("Runes of Aldur".into(), "Currency".into()),
                CategorySnapshot {
                    fetched_at: Instant::now() - TEST_TTL - Duration::from_secs(5),
                    quotes: map,
                },
            );
        }

        let guard = pricer.snapshots.read().await;
        let fresh = guard
            .get(&("Runes of Aldur".into(), "Currency".into()))
            .filter(|s| s.fetched_at.elapsed() < pricer.snapshot_ttl);
        assert!(fresh.is_none());
    }

    #[tokio::test]
    async fn small_unit_price_preserves_precision_for_stack_total() {
        let pricer = CommodityPricer::new(Client::new(), TEST_TTL);
        pricer
            .replace_category_snapshot(
                "Runes of Aldur",
                "Currency",
                vec![("transmutation shard".into(), dummy_quote(0.004))],
            )
            .await;

        let raw = "Item Class: Stackable Currency\nRarity: Currency\nTransmutation Shard\n--------\nStack Size: 20/20";
        let item = crate::item::parse_item(raw).unwrap();
        let res = pricer
            .lookup(&item, "Runes of Aldur", &RequestCancel::never())
            .await
            .unwrap()
            .unwrap();
        assert!((res.median - 0.004).abs() < 1e-9);
        assert!((res.stack_total.unwrap() - 0.08).abs() < 1e-9);
        assert_eq!(res.currency, "exalted");
        assert_eq!(res.exchange_volume_currency.as_deref(), Some("divine"));
    }

    #[test]
    fn duplicate_core_and_line_quotes_resolve_to_one_entry_with_core_priority() {
        let mut rates = HashMap::new();
        rates.insert("exalted".to_string(), 400.0);
        let body = PoeNinjaExchangeResponse {
            core: Some(PoeNinjaCore {
                primary: "divine".into(),
                rates,
                items: vec![],
            }),
            items: vec![PoeNinjaItemMeta {
                id: "exalted".into(),
                name: "Exalted Orb".into(),
            }],
            lines: vec![PoeNinjaLine {
                id: "exalted".into(),
                primary_value: 0.003,
                volume_primary_value: Some(900.0),
                sparkline: None,
            }],
        };
        let parsed = parse_poe_ninja_response(body).unwrap();
        let ex = parsed.get("exalted orb").expect("exalted quote");
        assert!((ex.primary_value - 1.0 / 400.0).abs() < 1e-12);
        assert_eq!(ex.volume, None, "core rate wins over the duplicate line");
    }

    #[tokio::test]
    async fn missing_exalted_rate_never_fabricates_one_to_one_quote() {
        let body = PoeNinjaExchangeResponse {
            core: Some(PoeNinjaCore {
                primary: "divine".into(),
                rates: HashMap::new(), // missing exalted rate!
                items: vec![],
            }),
            items: vec![PoeNinjaItemMeta {
                id: "mirror".into(),
                name: "Mirror of Kalandra".into(),
            }],
            lines: vec![PoeNinjaLine {
                id: "mirror".into(),
                primary_value: 250.0,
                volume_primary_value: Some(4.0),
                sparkline: None,
            }],
        };

        let parsed = parse_poe_ninja_response(body).unwrap();
        // Must NOT synthesize fake "divine orb = 1 ex".
        assert!(!parsed.iter().any(|(k, _)| k == "divine orb"));

        let pricer = CommodityPricer::new(Client::new(), TEST_TTL);
        pricer
            .replace_category_snapshot("Runes of Aldur", "Currency", parsed.into_iter().collect())
            .await;

        let raw = "Item Class: Stackable Currency\nRarity: Currency\nMirror of Kalandra\n--------\nStack Size: 1/10";
        let item = crate::item::parse_item(raw).unwrap();
        let res = pricer
            .lookup(&item, "Runes of Aldur", &RequestCancel::never())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(res.currency, "divine");
        assert_eq!(res.median, 250.0);
        assert_eq!(res.exchange_volume_currency.as_deref(), Some("divine"));
    }

    #[test]
    fn select_active_league_prefers_temporary_softcore_over_standard_first() {
        let leagues = vec![
            PoeNinjaLeague {
                name: "Standard".into(),
                hardcore: false,
                indexed: true,
                is_private: false,
            },
            PoeNinjaLeague {
                name: "Hardcore".into(),
                hardcore: true,
                indexed: true,
                is_private: false,
            },
            PoeNinjaLeague {
                name: "Runes of Aldur".into(),
                hardcore: false,
                indexed: true,
                is_private: false,
            },
        ];
        assert_eq!(
            select_active_softcore_league(&leagues).as_deref(),
            Some("Runes of Aldur")
        );
    }

    #[test]
    fn league_selection_never_falls_back_to_ssf_hardcore_private_or_standard() {
        let league = |name: &str, hardcore: bool, is_private: bool| PoeNinjaLeague {
            name: name.into(),
            hardcore,
            indexed: true,
            is_private,
        };
        let no_trade_league = vec![
            league("Standard", false, false),
            league("SSF Runes of Aldur", false, false),
            league("HC Runes of Aldur", true, false),
            league("My Private League (PL123)", false, true),
        ];
        assert_eq!(select_active_softcore_league(&no_trade_league), None);
    }

    #[tokio::test]
    async fn cancelled_commodity_lookup_aborts_immediately() {
        let pricer = CommodityPricer::new(Client::new(), TEST_TTL);
        let (tx, rx) = tokio::sync::watch::channel(2u64);
        let cancel = RequestCancel::new(1, rx);
        let _ = tx;

        let raw = "Item Class: Stackable Currency\nRarity: Currency\nDivine Orb";
        let item = crate::item::parse_item(raw).unwrap();
        let err = pricer.lookup(&item, "Runes of Aldur", &cancel).await.unwrap_err();
        assert!(err.is::<PricingError>());
    }

    #[tokio::test]
    async fn lookup_returns_from_first_fresh_category_without_fetching_fallbacks() {
        // Use a client with tiny timeout and no network dependency: Runes is cached while
        // SoulCores/Currency are absent; lookup must return immediately from Runes!
        let pricer = CommodityPricer::new(
            Client::builder()
                .timeout(Duration::from_millis(50))
                .build()
                .unwrap(),
            TEST_TTL,
        );
        pricer
            .replace_category_snapshot(
                "Runes of Aldur",
                "Runes",
                vec![("iron rune".into(), dummy_quote(3.0))],
            )
            .await;

        let raw = "Item Class: Socketable\nRarity: Currency\nIron Rune\n--------\nStack Size: 1/10";
        let item = crate::item::parse_item(raw).unwrap();
        assert_eq!(item.kind, ItemKind::RuneOrSoulCore);

        let res = pricer
            .lookup(&item, "Runes of Aldur", &RequestCancel::never())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(res.median, 3.0);
        // Fallback categories were never populated/queried.
        assert!(!pricer.is_category_fresh("Runes of Aldur", "SoulCores").await);
        assert!(!pricer.is_category_fresh("Runes of Aldur", "Currency").await);
    }
}
