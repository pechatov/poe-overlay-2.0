use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use std::fs::{self, DirBuilder, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use tracing::warn;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    /// PoE 2 league name, or "auto" to auto-detect the active trade2 league.
    pub league: String,
    /// Realm identifier for official trade2 API.
    pub realm: String,
    /// Optional POESESSID cookie for higher rate limits on pathofexile.com (never logged or sent to 3rd parties).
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
            // Match only the unambiguous Path of Exile 2 Steam AppID by default so Path of Exile 1
            // windows (`steam_app_238960`, `PathOfExile.exe`, `PathOfExileSteam.exe`) are never
            // mistaken for PoE 2. Standalone/Wine users can add their exact class in config.toml.
            game_window_classes: vec!["steam_app_2694490".to_string()],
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
    /// Opt-in: inject Ctrl+C via `hyprctl dispatch sendshortcut` and wait for a fresh clipboard
    /// selection. Best-effort only: Wayland cannot attribute a selection to its source, so a
    /// clipboard manager re-publishing older text right after dispatch can be priced instead.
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
            // Safe default: user presses Ctrl+C in-game, then triggers hotkey (no Wayland
            // selection-provenance ambiguity). Opt in to `send_shortcut` for one-key convenience.
            copy_mode: CopyMode::Manual,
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

    /// Per-user cache directory, created/verified private (`0700`, owned by us, not a symlink) so
    /// quotes and rate-limit deadlines cannot be planted or redirected by other users. Without an
    /// XDG cache dir it falls back to `$XDG_RUNTIME_DIR/poe-overlay/cache` (user-wide, NOT
    /// per-Hyprland-session, so GGG rate-limit deadlines survive compositor restarts).
    pub fn cache_dir() -> Result<PathBuf> {
        let dir = match dirs::cache_dir() {
            Some(base) => base.join("poe-overlay"),
            None => {
                let base = Self::runtime_root_dir()?;
                ensure_private_dir(&base)?;
                base.join("cache")
            }
        };
        ensure_private_dir(&dir)?;
        Ok(dir)
    }

    /// User-private base directory under `XDG_RUNTIME_DIR` (`$XDG_RUNTIME_DIR/poe-overlay`).
    fn runtime_root_dir() -> Result<PathBuf> {
        let base = std::env::var("XDG_RUNTIME_DIR")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "XDG_RUNTIME_DIR is not set; refusing to use an unisolated shared /tmp directory for IPC sockets"
                )
            })?;
        let base_path = PathBuf::from(&base);
        if !base_path.is_absolute() {
            bail!("XDG_RUNTIME_DIR must be an absolute path, got {base:?}");
        }
        Ok(base_path.join("poe-overlay"))
    }

    /// Resolve a user-private, session-scoped runtime directory for IPC sockets and lockfiles.
    /// Scopes to `HYPRLAND_INSTANCE_SIGNATURE` (or `WAYLAND_DISPLAY` when running outside Hyprland)
    /// via a fixed-width hex hash so separate graphical sessions sharing `XDG_RUNTIME_DIR` never
    /// cross-connect IPC sockets, while keeping Unix socket paths well below Linux's 108-byte limit.
    pub fn runtime_dir() -> Result<PathBuf> {
        let root = Self::runtime_root_dir()?;
        let hypr_sig = std::env::var("HYPRLAND_INSTANCE_SIGNATURE").ok();
        let wl_display = std::env::var("WAYLAND_DISPLAY").ok();
        Ok(session_scoped_runtime_dir(
            &root,
            hypr_sig.as_deref(),
            wl_display.as_deref(),
        ))
    }

    /// Ensure the runtime directory (and its user-private parent) exists, is not a symlink,
    /// is owned by the current user, and has private `0700` permissions.
    pub fn ensure_secure_runtime_dir() -> Result<PathBuf> {
        let root = Self::runtime_root_dir()?;
        ensure_private_dir(&root)?;
        let dir = Self::runtime_dir()?;
        if dir != root {
            ensure_private_dir(&dir)?;
        }
        Ok(dir)
    }

    pub fn control_socket_path() -> Result<PathBuf> {
        Ok(Self::runtime_dir()?.join("ctl.sock"))
    }

    pub fn ui_socket_path() -> Result<PathBuf> {
        Ok(Self::runtime_dir()?.join("ui.sock"))
    }

    /// User-wide exclusive daemon lock (`$XDG_RUNTIME_DIR/poe-overlay/daemon.lock`), shared across
    /// all graphical sessions of this Linux user so at most one `RateLimiter` writes
    /// `ratelimit_deadlines.json` and enforces GGG's IP/account rate limits at any time.
    /// IPC sockets (`ctl.sock`, `ui.sock`) remain session-scoped so another session's CLI can never
    /// connect to this session's daemon.
    pub fn daemon_lock_path() -> Result<PathBuf> {
        Ok(Self::runtime_root_dir()?.join("daemon.lock"))
    }

    pub fn load() -> Result<Self> {
        let path = Self::config_path();
        Self::load_from(&path)
    }

    pub fn load_from(path: &Path) -> Result<Self> {
        let mut file = match fs::File::open(path) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(e) => {
                return Err(e)
                    .with_context(|| format!("failed to open config at {}", path.display()));
            }
        };
        // Inspect owner & permissions on the ALREADY-OPEN file descriptor (avoids TOCTOU).
        let meta = file
            .metadata()
            .with_context(|| format!("failed to stat open config at {}", path.display()))?;
        let mut raw = String::new();
        file.read_to_string(&mut raw)
            .with_context(|| format!("failed to read config at {}", path.display()))?;
        let mut cfg: Self = toml::from_str(&raw).map_err(|e| {
            // Never include `e.to_string()` or source snippets because they can echo `poesessid`.
            let loc = e
                .span()
                .map(|span| line_col_of_offset(&raw, span.start))
                .map(|(l, c)| format!(" at line {l}, column {c}"))
                .unwrap_or_default();
            anyhow::anyhow!(
                "failed to parse TOML config at {}{}: {}",
                path.display(),
                loc,
                e.message()
            )
        })?;

        if cfg
            .poesessid
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
        {
            let mode = meta.permissions().mode() & 0o777;
            let expected_uid = current_euid().ok();
            let owner_ok = expected_uid.is_some_and(|uid| meta.uid() == uid);
            if !owner_ok || (mode & 0o077 != 0) {
                warn!(
                    path = %path.display(),
                    owner_uid = meta.uid(),
                    mode = format_args!("{mode:04o}"),
                    "refusing to use POESESSID from config.toml with unsafe owner/permissions; run `chmod 600 {}`",
                    path.display()
                );
                cfg.poesessid = None;
            }
        }
        Ok(cfg)
    }

    pub fn save_default_if_missing(&self) -> Result<PathBuf> {
        let path = Self::config_path();
        self.save_default_if_missing_at(&path)?;
        Ok(path)
    }

    pub fn save_default_if_missing_at(&self, path: &Path) -> Result<()> {
        if path.exists() {
            return Ok(());
        }
        let parent = path
            .parent()
            .ok_or_else(|| anyhow::anyhow!("config path {} has no parent dir", path.display()))?;
        ensure_private_dir(parent)?;

        let rendered = toml::to_string_pretty(self)?;
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let tmp_name = format!(".config.toml.tmp.{}.{nanos}", std::process::id());
        let tmp_path = parent.join(tmp_name);

        let write_res = (|| -> std::io::Result<()> {
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&tmp_path)?;
            file.write_all(rendered.as_bytes())?;
            file.sync_all()?;
            Ok(())
        })();

        if let Err(e) = write_res {
            let _ = fs::remove_file(&tmp_path);
            return Err(e)
                .with_context(|| format!("failed to write temp config {}", tmp_path.display()));
        }

        // Publish atomically without clobbering any config created concurrently.
        let link_res = fs::hard_link(&tmp_path, path);
        let _ = fs::remove_file(&tmp_path);
        match link_res {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
            Err(e) => Err(e).with_context(|| format!("failed to publish {}", path.display())),
        }
    }
}

/// Create `dir` with `0700` if absent, and verify it is a real directory owned by the
/// current effective UID with no group/other access bits.
pub fn ensure_private_dir(dir: &Path) -> Result<()> {
    if !dir.exists() && fs::symlink_metadata(dir).is_err() {
        let mut builder = DirBuilder::new();
        builder.recursive(true).mode(0o700);
        builder
            .create(dir)
            .with_context(|| format!("failed to create private dir {}", dir.display()))?;
    }

    let meta = fs::symlink_metadata(dir)
        .with_context(|| format!("failed to stat {}", dir.display()))?;
    if meta.file_type().is_symlink() {
        bail!(
            "refusing to use symlink {} as private directory",
            dir.display()
        );
    }
    if !meta.is_dir() {
        bail!("{} exists but is not a directory", dir.display());
    }

    let expected_uid = current_euid()?;
    if meta.uid() != expected_uid {
        bail!(
            "refusing to use {} owned by uid {} (expected uid {})",
            dir.display(),
            meta.uid(),
            expected_uid
        );
    }

    let mode = meta.permissions().mode() & 0o777;
    if mode & 0o077 != 0 {
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).with_context(|| {
            format!(
                "refusing to use {} with mode {:04o} and failed to tighten to 0700",
                dir.display(),
                mode
            )
        })?;
    }

    Ok(())
}

fn line_col_of_offset(text: &str, byte_offset: usize) -> (usize, usize) {
    let clamped = byte_offset.min(text.len());
    let prefix = &text[..text.floor_char_boundary(clamped)];
    let line = prefix.bytes().filter(|&b| b == b'\n').count() + 1;
    let col = prefix
        .rsplit('\n')
        .next()
        .map(|s| s.chars().count() + 1)
        .unwrap_or(1);
    (line, col)
}

fn current_euid() -> Result<u32> {
    let status = fs::read_to_string("/proc/self/status")
        .context("failed to read /proc/self/status for euid")?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("Uid:") {
            // Format: real effective saved fs
            if let Some(eff) = rest.split_whitespace().nth(1) {
                return eff.parse::<u32>().context("invalid euid in /proc/self/status");
            }
        }
    }
    bail!("Uid line missing from /proc/self/status")
}

fn session_scoped_runtime_dir(
    root: &Path,
    hypr_instance_sig: Option<&str>,
    wayland_display: Option<&str>,
) -> PathBuf {
    if let Some(sig) = hypr_instance_sig.map(str::trim).filter(|s| !s.is_empty()) {
        return root.join(format!("hypr-{}", session_id_hash_hex(sig)));
    }
    if let Some(disp) = wayland_display.map(str::trim).filter(|s| !s.is_empty()) {
        return root.join(format!("wl-{}", session_id_hash_hex(disp)));
    }
    root.to_path_buf()
}

/// Deterministic 128-bit hex digest (two independent 64-bit FNV-1a lanes) for bounding session
/// directory names to 32 safe `[0-9a-f]` characters (preventing path traversal and `SUN_LEN` overflow).
fn session_id_hash_hex(input: &str) -> String {
    let mut h1: u64 = 0xcbf2_9ce4_8422_2325;
    let mut h2: u64 = 0x8422_2325_cbf2_9ce4;
    for (i, &b) in input.as_bytes().iter().enumerate() {
        h1 ^= u64::from(b);
        h1 = h1.wrapping_mul(0x0000_0100_0000_01b3);
        h2 ^= u64::from(b).wrapping_add((i as u64).wrapping_mul(0x9e37_79b9));
        h2 = h2.wrapping_mul(0x0000_0100_0000_01b3);
        h2 = h2.rotate_left(13);
    }
    format!("{h1:016x}{h2:016x}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    #[test]
    fn private_dir_enforces_0700_and_rejects_symlink() {
        let base = std::env::temp_dir().join(format!(
            "poe-overlay-sec-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(&base).unwrap();

        let priv_dir = base.join("runtime");
        ensure_private_dir(&priv_dir).unwrap();
        let mode = fs::symlink_metadata(&priv_dir).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o700);

        let link_path = base.join("evil-link");
        symlink(&priv_dir, &link_path).unwrap();
        assert!(ensure_private_dir(&link_path).is_err());

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn toml_parse_error_does_not_leak_poesessid() {
        let base = std::env::temp_dir().join(format!(
            "poe-overlay-redact-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(&base).unwrap();
        let cfg_path = base.join("config.toml");
        fs::write(&cfg_path, "poesessid = \"TOP_SECRET_SESS_999\n").unwrap();

        let err = Config::load_from(&cfg_path).unwrap_err();
        let rendered = format!("{err:#}");
        assert!(
            !rendered.contains("TOP_SECRET_SESS_999"),
            "secret leaked in parse error: {rendered}"
        );
        assert!(rendered.contains("line 1"));

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn config_created_with_0600_permissions() {
        let base = std::env::temp_dir().join(format!(
            "poe-overlay-cfg-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&base);
        let cfg_path = base.join("cfg").join("config.toml");

        let cfg = Config::default();
        cfg.save_default_if_missing_at(&cfg_path).unwrap();

        let mode = fs::metadata(&cfg_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);

        // Must leave no leftover temp files and must never clobber an existing config.
        let cfg_dir = cfg_path.parent().unwrap();
        let entries: Vec<_> = fs::read_dir(cfg_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(entries.len(), 1);
        fs::write(&cfg_path, "league = \"Custom\"\n").unwrap();
        cfg.save_default_if_missing_at(&cfg_path).unwrap();
        assert_eq!(
            fs::read_to_string(&cfg_path).unwrap(),
            "league = \"Custom\"\n"
        );

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn load_from_ignores_poesessid_when_file_is_group_or_world_readable() {
        let base = std::env::temp_dir().join(format!(
            "poe-overlay-sess-perm-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(&base).unwrap();
        let cfg_path = base.join("config.toml");

        fs::write(&cfg_path, "poesessid = \"SECRET_TOKEN_XYZ\"\n").unwrap();
        fs::set_permissions(&cfg_path, fs::Permissions::from_mode(0o644)).unwrap();

        let insecure_cfg = Config::load_from(&cfg_path).unwrap();
        assert!(
            insecure_cfg.poesessid.is_none(),
            "POESESSID must not be used when config.toml is readable by group/others (0644)"
        );

        fs::set_permissions(&cfg_path, fs::Permissions::from_mode(0o600)).unwrap();
        let secure_cfg = Config::load_from(&cfg_path).unwrap();
        assert_eq!(secure_cfg.poesessid.as_deref(), Some("SECRET_TOKEN_XYZ"));

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn runtime_dir_isolates_distinct_hyprland_sessions_and_stays_under_sun_path_limit() {
        let root = PathBuf::from("/run/user/1000/poe-overlay");
        let s1 = session_scoped_runtime_dir(&root, Some("sig_session_one_123456"), Some("wayland-1"));
        let s2 = session_scoped_runtime_dir(&root, Some("sig_session_two_789012"), Some("wayland-1"));
        assert_ne!(
            s1, s2,
            "separate Hyprland sessions sharing XDG_RUNTIME_DIR must use separate IPC directories"
        );
        assert!(s1.starts_with(&root));
        assert!(s2.starts_with(&root));
        // Meanwhile the user-wide daemon lock lives at `root/daemon.lock` (shared across sessions
        // so two concurrent daemons cannot bypass GGG's shared IP rate limits).
        assert_eq!(s1.parent(), Some(root.as_path()));
        assert_eq!(s2.parent(), Some(root.as_path()));

        // Even an adversarial 200-char signature with path traversal stays safe and < 108 bytes.
        let long_sig = format!("../../{}", "a".repeat(200));
        let s_long = session_scoped_runtime_dir(&root, Some(&long_sig), None);
        assert!(s_long.starts_with(&root));
        let ctl_sock = s_long.join("ctl.sock");
        assert!(
            ctl_sock.to_string_lossy().len() < 100,
            "ctl.sock path must stay well under Linux's 108-byte SUN_LEN: {}",
            ctl_sock.display()
        );
    }

    #[test]
    fn default_game_window_classes_do_not_match_poe1_windows() {
        let cfg = Config::default();
        let has_class = |cls: &str| {
            cfg.game_window_classes
                .iter()
                .any(|c| c.eq_ignore_ascii_case(cls))
        };
        assert!(has_class("steam_app_2694490"), "PoE 2 Steam AppID must match");
        assert!(!has_class("steam_app_238960"), "PoE 1 Steam AppID must not match");
        assert!(
            !has_class("PathOfExile.exe"),
            "shared Wine class PathOfExile.exe must not match PoE 1 by default"
        );
        assert!(
            !has_class("PathOfExileSteam.exe"),
            "shared Wine class PathOfExileSteam.exe must not match PoE 1 by default"
        );
    }
}
