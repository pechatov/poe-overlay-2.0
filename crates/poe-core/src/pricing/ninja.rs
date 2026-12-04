use crate::item::{ItemKind, ParsedItem};
use crate::pricing::{PriceResult, PriceSource, round2};
use anyhow::Result;
use reqwest::Client;
use serde::Deserialize;
use std::collections::HashMap;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;
use tracing::{debug, info};

const SNAPSHOT_TTL: Duration = Duration::from_secs(180);

#[derive(Debug, Clone)]
pub(crate) struct CommodityQuote {
    pub(crate) divine_value: f64,
    pub(crate) exalted_value: f64,
    pub(crate) source: PriceSource,
    /// Exchange volume reported by poe.ninja (None for core currencies where API provides no volume).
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
    snapshots: RwLock<HashMap<(String, String), CategorySnapshot>>,
}

impl CommodityPricer {
    pub fn new(http: Client) -> Self {
        Self {
            http,
            snapshots: RwLock::new(HashMap::new()),
        }
    }

    pub async fn lookup(&self, item: &ParsedItem, league: &str) -> Result<Option<PriceResult>> {
        let categories = overview_types_for_kind(item.kind);
        self.ensure_categories(league, categories).await;

        let key = item.base_type.to_ascii_lowercase();
        let guard = self.snapshots.read().await;
        // Only serve fresh snapshots; if refresh failed, never return an expired quote as fresh.
        let quote = categories.iter().find_map(|&cat| {
            guard
                .get(&(league.to_string(), cat.to_string()))
                .filter(|snap| snap.fetched_at.elapsed() < SNAPSHOT_TTL)
                .and_then(|snap| snap.quotes.get(&key))
                .cloned()
        });
        drop(guard);

        let Some(quote) = quote else {
            return Ok(None);
        };

        // Preserve full unit-price precision in PriceResult and cache so small quotes (e.g. 0.004 ex)
        // do not round to 0 before multiplying by stack size; round only the stack total / display text.
        let (currency, unit_price, note) = if quote.divine_value >= 0.9 && key != "divine orb" {
            let mut n = format!("≈ {} ex", round2(quote.exalted_value));
            if let Some(chg) = quote.change_7d {
                n.push_str(&format!("  •  7d {chg:+.1}%"));
            }
            ("divine".to_string(), quote.divine_value, Some(n))
        } else {
            let note = quote.change_7d.map(|chg| format!("7d {chg:+.1}%"));
            ("exalted".to_string(), quote.exalted_value, note)
        };

        Ok(Some(PriceResult {
            source: quote.source,
            currency,
            min: unit_price,
            median: unit_price,
            mean: unit_price,
            total_listings: None,
            exchange_volume: quote.volume,
            listings: vec![],
            stack_total: item.stack_size.map(|s| round2(unit_price * (s as f64))),
            trade_url: None,
            mode_used: "commodity".into(),
            cached: false,
            unpriced: false,
            skip_cache: false,
            note,
        }))
    }

    async fn ensure_categories(&self, league: &str, categories: &[&str]) {
        let missing_or_stale: Vec<&str> = {
            let guard = self.snapshots.read().await;
            categories
                .iter()
                .copied()
                .filter(|&cat| {
                    !guard
                        .get(&(league.to_string(), cat.to_string()))
                        .is_some_and(|s| s.fetched_at.elapsed() < SNAPSHOT_TTL)
                })
                .collect()
        };

        for cat in missing_or_stale {
            if let Ok(items) = self.fetch_poe_ninja_exchange(league, cat).await {
                self.replace_category_snapshot(league, cat, items).await;
            }
        }
    }

    async fn replace_category_snapshot(
        &self,
        league: &str,
        category: &str,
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
                fetched_at: Instant::now(),
                quotes: map,
            },
        );
    }

    async fn fetch_poe_ninja_exchange(
        &self,
        league: &str,
        overview_type: &str,
    ) -> Result<Vec<(String, CommodityQuote)>> {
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
        let ex_per_primary = body
            .core
            .as_ref()
            .and_then(|c| c.rates.get("exalted").copied())
            .filter(|&r| r > 0.0)
            .unwrap_or(1.0);

        let mut id_to_name: HashMap<String, String> =
            body.items.into_iter().map(|i| (i.id, i.name)).collect();

        let mut out = Vec::new();

        if let Some(core) = &body.core {
            for c_item in &core.items {
                id_to_name
                    .entry(c_item.id.clone())
                    .or_insert_with(|| c_item.name.clone());
            }
            if core.primary == "divine" {
                out.push((
                    "divine orb".to_string(),
                    CommodityQuote {
                        divine_value: 1.0,
                        exalted_value: ex_per_primary,
                        source: PriceSource::PoeNinja,
                        volume: None,
                        change_7d: None,
                    },
                ));
                out.push((
                    "exalted orb".to_string(),
                    CommodityQuote {
                        divine_value: 1.0 / ex_per_primary,
                        exalted_value: 1.0,
                        source: PriceSource::PoeNinja,
                        volume: None,
                        change_7d: None,
                    },
                ));
                if let Some(&chaos_per_div) = core.rates.get("chaos")
                    && chaos_per_div > 0.0
                {
                    out.push((
                        "chaos orb".to_string(),
                        CommodityQuote {
                            divine_value: 1.0 / chaos_per_div,
                            exalted_value: ex_per_primary / chaos_per_div,
                            source: PriceSource::PoeNinja,
                            volume: None,
                            change_7d: None,
                        },
                    ));
                }
            }
        }

        for line in body.lines {
            if let Some(name) = id_to_name.get(&line.id)
                && line.primary_value > 0.0
            {
                let div_val = line.primary_value;
                let ex_val = div_val * ex_per_primary;
                let volume = line
                    .volume_primary_value
                    .filter(|&v| v > 0.0)
                    .map(|v| v.round().max(1.0) as usize);
                out.push((
                    name.to_ascii_lowercase(),
                    CommodityQuote {
                        divine_value: div_val,
                        exalted_value: ex_val,
                        source: PriceSource::PoeNinja,
                        volume,
                        change_7d: line.sparkline.and_then(|s| s.total_change),
                    },
                ));
            }
        }

        info!(
            league,
            overview_type,
            count = out.len(),
            ex_per_primary,
            "loaded poe.ninja exchange snapshot"
        );
        Ok(out)
    }
}

fn overview_types_for_kind(kind: ItemKind) -> &'static [&'static str] {
    match kind {
        ItemKind::Currency => &["Currency"],
        ItemKind::RuneOrSoulCore => &["Runes", "SoulCores", "Currency"],
        ItemKind::Essence => &["Essences", "Currency"],
        ItemKind::Omen => &["Ritual", "Omens", "Currency"],
        ItemKind::Catalyst => &["Breach", "Catalysts", "Currency"],
        ItemKind::DistilledEmotion => &["Delirium", "Currency"],
        ItemKind::FragmentOrTablet => &["Fragments", "Expedition", "Ultimatum", "Currency"],
        _ => &["Currency"],
    }
}

/// Discover active PoE 2 softcore trade league via `poe.ninja/poe2/api/data/index-state`.
pub async fn discover_active_league_ninja(http: &Client) -> Result<String> {
    let url = "https://poe.ninja/poe2/api/data/index-state";
    let resp = http.get(url).send().await?;
    if !resp.status().is_success() {
        anyhow::bail!("poe.ninja index-state HTTP {}", resp.status());
    }
    let body: PoeNinjaIndexState = resp.json().await?;
    let league = body
        .economy_leagues
        .iter()
        .find(|l| l.indexed && !l.hardcore && !l.is_private)
        .or_else(|| {
            body.economy_leagues
                .iter()
                .find(|l| !l.hardcore && !l.is_private)
        })
        .or_else(|| body.economy_leagues.first());

    match league {
        Some(l) => Ok(l.name.clone()),
        None => anyhow::bail!("no economyLeagues returned by poe.ninja"),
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

    fn dummy_quote(ex: f64) -> CommodityQuote {
        CommodityQuote {
            divine_value: ex / 500.0,
            exalted_value: ex,
            source: PriceSource::PoeNinja,
            volume: Some(10),
            change_7d: None,
        }
    }

    #[tokio::test]
    async fn category_snapshots_are_independent_and_replace_stale_quotes() {
        let pricer = CommodityPricer::new(Client::new());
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
            assert_eq!(snap.quotes["divine orb"].exalted_value, 550.0);
            assert!(!snap.quotes.contains_key("removed orb"));
        }
    }

    #[tokio::test]
    async fn expired_snapshot_is_not_served_as_fresh() {
        let pricer = CommodityPricer::new(Client::new());
        {
            let mut map = HashMap::new();
            map.insert("divine orb".into(), dummy_quote(500.0));
            let mut guard = pricer.snapshots.write().await;
            guard.insert(
                ("Runes of Aldur".into(), "Currency".into()),
                CategorySnapshot {
                    fetched_at: Instant::now() - SNAPSHOT_TTL - Duration::from_secs(5),
                    quotes: map,
                },
            );
        }

        let guard = pricer.snapshots.read().await;
        let fresh = guard
            .get(&("Runes of Aldur".into(), "Currency".into()))
            .filter(|s| s.fetched_at.elapsed() < SNAPSHOT_TTL);
        assert!(fresh.is_none());
    }

    #[tokio::test]
    async fn small_unit_price_preserves_precision_for_stack_total() {
        let pricer = CommodityPricer::new(Client::new());
        pricer
            .replace_category_snapshot(
                "Runes of Aldur",
                "Currency",
                vec![("transmutation shard".into(), dummy_quote(0.004))],
            )
            .await;

        let raw = "Item Class: Stackable Currency\nRarity: Currency\nTransmutation Shard\n--------\nStack Size: 20/20";
        let item = crate::item::parse_item(raw).unwrap();
        let res = pricer.lookup(&item, "Runes of Aldur").await.unwrap().unwrap();
        assert!((res.median - 0.004).abs() < 1e-9);
        assert_eq!(res.stack_total, Some(0.08));
    }
}
