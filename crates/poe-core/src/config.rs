use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::PathBuf;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    /// PoE 2 league name, or "auto" to auto-detect the active trade2 league.
    pub league: String,
    /// Realm identifier for official trade2 API.
    pub realm: String,
    /// Optional POESESSID cookie for higher rate limits (never logged).
    pub poesessid: Option<String>,
    /// Contact/project User-Agent sent to GGG and community APIs.
    pub user_agent: String,
    /// Allowed Hyprland window classes for focus guard and sendshortcut.
    pub game_window_classes: Vec<String>,
    /// Ignore focus guard (useful for testing outside the game).
    pub ignore_focus_guard: bool,
    pub clipboard: ClipboardConfig,
    pub overlay: OverlayConfig,
    pub cache: CacheConfig,
    pub pricing: PricingConfig,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            league: "auto".to_string(),
            realm: "poe2".to_string(),
            poesessid: None,
            user_agent: "poe-overlay/0.1.0 (+https://github.com/pechatov/poe-overlay-2.0)"
                .to_string(),
            game_window_classes: vec![
                "steam_app_2694490".to_string(),
                "pathofexilesteam.exe".to_string(),
                "PathOfExileSteam.exe".to_string(),
                "PathOfExile.exe".to_string(),
            ],
            ignore_focus_guard: false,
            clipboard: ClipboardConfig::default(),
            overlay: OverlayConfig::default(),
            cache: CacheConfig::default(),
            pricing: PricingConfig::default(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CopyMode {
    /// Inject Ctrl+C via `hyprctl dispatch sendshortcut` and wait for fresh clipboard selection.
    SendShortcut,
    /// Read current clipboard directly (user presses Ctrl+C themselves).
    Manual,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ClipboardConfig {
    pub copy_mode: CopyMode,
    /// Max wait for fresh clipboard event after sendshortcut (ms).
    pub copy_timeout_ms: u64,
    /// Debounce between consecutive hotkeys (ms).
    pub debounce_ms: u64,
    /// If sendshortcut sees no new selection, fall back to current clipboard if it is a valid item.
    pub fallback_to_existing_item: bool,
}

impl Default for ClipboardConfig {
    fn default() -> Self {
        Self {
            copy_mode: CopyMode::SendShortcut,
            copy_timeout_ms: 350,
            debounce_ms: 50,
            fallback_to_existing_item: false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Corner {
    TopRight,
    TopLeft,
    BottomRight,
    BottomLeft,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct OverlayConfig {
    /// GSK_RENDERER override for poe-overlay-ui: "cairo", "gl", "vulkan", or "auto".
    pub renderer: String,
    /// Auto-hide panel after N seconds (0 disables auto-hide).
    pub auto_hide_secs: u64,
    /// Estimated logical panel width for edge clamping.
    pub panel_width: i32,
    /// Estimated logical panel height for edge clamping.
    pub panel_height: i32,
    /// Horizontal offset from cursor (logical pixels).
    pub offset_x: i32,
    /// Vertical offset from cursor (logical pixels).
    pub offset_y: i32,
    /// Panel background opacity (0.2..=1.0).
    pub opacity: f64,
    /// Fallback corner when cursor cannot be matched to a monitor.
    pub fallback_corner: Corner,
}

impl Default for OverlayConfig {
    fn default() -> Self {
        Self {
            renderer: "cairo".to_string(),
            auto_hide_secs: 15,
            panel_width: 420,
            panel_height: 460,
            offset_x: 18,
            offset_y: 18,
            opacity: 0.94,
            fallback_corner: Corner::TopRight,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct CacheConfig {
    pub currency_ttl_secs: u64,
    pub gear_ttl_secs: u64,
    pub stats_ttl_secs: u64,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            currency_ttl_secs: 60,
            gear_ttl_secs: 300,
            stats_ttl_secs: 86_400,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchMode {
    Narrow,
    Wide,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct PricingConfig {
    pub default_mode: SearchMode,
    /// Lower bound multiplier for numeric mods in Narrow mode (e.g. 0.85 = >= 85% of item roll).
    pub narrow_stat_factor: f64,
    /// Lower bound multiplier for numeric mods in Wide mode.
    pub wide_stat_factor: f64,
    /// Number of cheapest listings to fetch from trade2.
    pub max_listings: usize,
    /// Auto-widen from Narrow to Wide when fewer than N listings match.
    pub min_listings_before_widen: usize,
    /// HTTP request timeout (seconds).
    pub http_timeout_secs: u64,
}

impl Default for PricingConfig {
    fn default() -> Self {
        Self {
            default_mode: SearchMode::Narrow,
            narrow_stat_factor: 0.85,
            wide_stat_factor: 0.70,
            max_listings: 10,
            min_listings_before_widen: 3,
            http_timeout_secs: 10,
        }
    }
}

impl Config {
    pub fn config_dir() -> PathBuf {
        dirs::config_dir()
            .unwrap_or_else(|| PathBuf::from("."))
            .join("poe-overlay")
    }

    pub fn config_path() -> PathBuf {
        Self::config_dir().join("config.toml")
    }

    pub fn cache_dir() -> PathBuf {
        dirs::cache_dir()
            .unwrap_or_else(|| PathBuf::from("/tmp"))
            .join("poe-overlay")
    }

    pub fn runtime_dir() -> PathBuf {
        if let Ok(dir) = std::env::var("XDG_RUNTIME_DIR")
            && !dir.is_empty()
        {
            return PathBuf::from(dir).join("poe-overlay");
        }
        PathBuf::from("/tmp").join("poe-overlay")
    }

    pub fn control_socket_path() -> PathBuf {
        Self::runtime_dir().join("ctl.sock")
    }

    pub fn ui_socket_path() -> PathBuf {
        Self::runtime_dir().join("ui.sock")
    }

    pub fn load() -> Result<Self> {
        let path = Self::config_path();
        if !path.exists() {
            return Ok(Self::default());
        }
        let raw = fs::read_to_string(&path)
            .with_context(|| format!("failed to read config at {}", path.display()))?;
        let cfg: Self = toml::from_str(&raw)
            .with_context(|| format!("failed to parse TOML config at {}", path.display()))?;
        Ok(cfg)
    }

    pub fn save_default_if_missing(&self) -> Result<PathBuf> {
        let path = Self::config_path();
        if !path.exists() {
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent)?;
            }
            let rendered = toml::to_string_pretty(self)?;
            fs::write(&path, rendered)?;
        }
        Ok(path)
    }
}
