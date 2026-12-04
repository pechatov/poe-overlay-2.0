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
struct CommodityQuote {
    divine_value: f64,
    exalted_value: f64,
    source: PriceSource,
    volume: usize,
    change_7d: Option<f64>,
}

#[derive(Default)]
struct CommoditySnapshot {
    league: String,
    fetched_at: Option<Instant>,
    /// Lowercase item name -> quote.
    quotes: HashMap<String, CommodityQuote>,
}

/// Bulk commodity pricer backed by poe.ninja PoE 2 exchange API (with poe2scout fallback).
pub struct CommodityPricer {
    http: Client,
    snapshot: RwLock<CommoditySnapshot>,
}

impl CommodityPricer {
    pub fn new(http: Client) -> Self {
        Self {
            http,
            snapshot: RwLock::new(CommoditySnapshot::default()),
        }
    }

    pub async fn lookup(&self, item: &ParsedItem, league: &str) -> Result<Option<PriceResult>> {
        self.ensure_snapshot(league, item.kind).await?;

        let key = item.base_type.to_ascii_lowercase();
        let guard = self.snapshot.read().await;
        let Some(quote) = guard.quotes.get(&key) else {
            return Ok(None);
        };

        // Display in Divine Orbs when >= 0.9 div, otherwise in Exalted Orbs.
        let (currency, unit_price, note) = if quote.divine_value >= 0.9 && key != "divine orb" {
            let mut n = format!("≈ {} ex", round2(quote.exalted_value));
            if let Some(chg) = quote.change_7d {
                n.push_str(&format!("  •  7d {chg:+.1}%"));
            }
            ("divine".to_string(), round2(quote.divine_value), Some(n))
        } else if key == "divine orb" {
            let note = quote.change_7d.map(|chg| format!("7d {chg:+.1}%"));
            ("exalted".to_string(), round2(quote.exalted_value), note)
        } else {
            let note = quote.change_7d.map(|chg| format!("7d {chg:+.1}%"));
            ("exalted".to_string(), round2(quote.exalted_value), note)
        };

        Ok(Some(PriceResult {
            source: quote.source,
            currency,
            min: unit_price,
            median: unit_price,
            mean: unit_price,
            total_listings: quote.volume,
            listings: vec![],
            stack_total: item.stack_size.map(|s| round2(unit_price * (s as f64))),
            trade_url: None,
            mode_used: "commodity".into(),
            cached: false,
            note,
        }))
    }

    async fn ensure_snapshot(&self, league: &str, kind: ItemKind) -> Result<()> {
        {
            let guard = self.snapshot.read().await;
            if guard.league == league
                && guard
                    .fetched_at
                    .is_some_and(|t| t.elapsed() < SNAPSHOT_TTL)
                && !guard.quotes.is_empty()
            {
                return Ok(());
            }
        }

        let ninja_types: &[&str] = match kind {
            ItemKind::Currency => &["Currency"],
            ItemKind::RuneOrSoulCore => &["Runes", "SoulCores", "Currency"],
            ItemKind::Essence => &["Essences", "Currency"],
            ItemKind::Omen => &["Ritual", "Omens", "Currency"],
            ItemKind::Catalyst => &["Breach", "Catalysts", "Currency"],
            ItemKind::DistilledEmotion => &["Delirium", "Currency"],
            ItemKind::FragmentOrTablet => &["Fragments", "Expedition", "Ultimatum", "Currency"],
            _ => &["Currency"],
        };

        let mut merged: HashMap<String, CommodityQuote> = HashMap::new();

        for &ty in ninja_types {
            if let Ok(items) = self.fetch_poe_ninja_exchange(league, ty).await {
                for (name, q) in items {
                    merged.insert(name, q);
                }
            }
        }

        if !merged.is_empty() {
            let mut guard = self.snapshot.write().await;
            guard.league = league.to_string();
            guard.fetched_at = Some(Instant::now());
            guard.quotes.extend(merged);
        }

        Ok(())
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

        let mut id_to_name: HashMap<String, String> = body
            .items
            .into_iter()
            .map(|i| (i.id, i.name))
            .collect();

        let mut out = Vec::new();

        // Include core currencies (Divine Orb, Exalted Orb, Chaos Orb) explicitly.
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
                        volume: 999,
                        change_7d: None,
                    },
                ));
                out.push((
                    "exalted orb".to_string(),
                    CommodityQuote {
                        divine_value: 1.0 / ex_per_primary,
                        exalted_value: 1.0,
                        source: PriceSource::PoeNinja,
                        volume: 999,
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
                            volume: 999,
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
                out.push((
                    name.to_ascii_lowercase(),
                    CommodityQuote {
                        divine_value: div_val,
                        exalted_value: ex_val,
                        source: PriceSource::PoeNinja,
                        volume: line.volume_primary_value.unwrap_or(1.0).ceil().max(1.0) as usize,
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
