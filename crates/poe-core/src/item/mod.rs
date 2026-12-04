pub mod parser;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ItemRarity {
    Normal,
    Magic,
    Rare,
    Unique,
    Currency,
    Gem,
    Unknown,
}

impl ItemRarity {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Normal => "Normal",
            Self::Magic => "Magic",
            Self::Rare => "Rare",
            Self::Unique => "Unique",
            Self::Currency => "Currency",
            Self::Gem => "Gem",
            Self::Unknown => "Unknown",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ItemKind {
    Currency,
    RuneOrSoulCore,
    Essence,
    Omen,
    Catalyst,
    DistilledEmotion,
    FragmentOrTablet,
    Gem,
    Waystone,
    UniqueGear,
    Gear,
    Jewel,
    FlaskOrCharm,
    Relic,
    Other,
}

impl ItemKind {
    pub fn is_commodity(&self) -> bool {
        matches!(
            self,
            Self::Currency
                | Self::RuneOrSoulCore
                | Self::Essence
                | Self::Omen
                | Self::Catalyst
                | Self::DistilledEmotion
                | Self::FragmentOrTablet
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModKind {
    Implicit,
    Enchant,
    Rune,
    Fractured,
    Desecrated,
    Explicit,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ModLine {
    pub kind: ModKind,
    /// Normalized display text without trailing `(implicit)` / `(fractured)` tag.
    pub text: String,
    /// Template with numeric values replaced by `#` for trade2 stat matching.
    pub template: String,
    /// Numeric values extracted in order of appearance.
    pub values: Vec<f64>,
    /// Optional tier parsed from `Ctrl+Alt+C` advanced descriptions.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tier: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ItemStats {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pdps: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub edps: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dps: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub aps: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub crit_chance: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub armour: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub evasion: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub energy_shield: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub spirit: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub block_chance: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ParsedItem {
    pub item_class: String,
    pub rarity: ItemRarity,
    pub kind: ItemKind,
    /// Unique/Rare title (None for Normal/Magic/Currency/Gem).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Base type name (e.g. "Divine Orb", "Breach Ring", "Expert Gothic Quarterstaff").
    pub base_type: String,
    /// True when `base_type` is known to be a canonical base type suitable for exact `trade2` `type` matching.
    /// False for affixed Magic items whose base could not be resolved against known bases.
    #[serde(default = "default_true")]
    pub base_type_exact: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub item_level: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quality: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stack_size: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stack_max: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gem_level: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub waystone_tier: Option<u32>,
    pub sockets: u32,
    pub corrupted: bool,
    pub unidentified: bool,
    pub mirrored: bool,
    pub stats: ItemStats,
    pub mods: Vec<ModLine>,
    /// Deterministic SHA-256 hash used as cache key.
    pub hash: String,
}

impl ParsedItem {
    pub fn display_title(&self) -> String {
        match &self.name {
            Some(name) if !name.is_empty() && name != &self.base_type => {
                format!("{name} — {}", self.base_type)
            }
            _ => self.base_type.clone(),
        }
    }

    pub fn compute_hash(raw_normalized: &str) -> String {
        let mut hasher = Sha256::new();
        hasher.update(raw_normalized.as_bytes());
        let bytes = hasher.finalize();
        let mut hex = String::with_capacity(64);
        for b in bytes {
            use std::fmt::Write;
            let _ = write!(&mut hex, "{b:02x}");
        }
        hex
    }
}

pub use parser::{ParseError, is_poe_item_text, parse_item};

fn default_true() -> bool {
    true
}
