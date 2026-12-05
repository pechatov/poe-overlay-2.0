use crate::config::Corner;
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::process::Stdio;
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::process::Command;
use tokio::time::timeout;

const HYPRCTL_TIMEOUT: Duration = Duration::from_millis(800);
const MAX_HYPRCTL_BYTES: usize = 256 * 1024;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ActiveWindow {
    #[serde(default)]
    pub address: String,
    #[serde(default)]
    pub class: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub monitor: i64,
    #[serde(default)]
    pub fullscreen: i32,
    #[serde(rename = "fullscreenClient", default)]
    pub fullscreen_client: i32,
    #[serde(default)]
    pub xwayland: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Monitor {
    pub id: i64,
    pub name: String,
    pub width: i32,
    pub height: i32,
    pub x: i32,
    pub y: i32,
    pub scale: f64,
    #[serde(default)]
    pub transform: i32,
    #[serde(default)]
    pub focused: bool,
    #[serde(rename = "dpmsStatus", default)]
    pub dpms_status: bool,
    #[serde(default)]
    pub vrr: bool,
    #[serde(rename = "solitaryBlockedBy", default)]
    pub solitary_blocked_by: Vec<String>,
    #[serde(rename = "activelyTearing", default)]
    pub actively_tearing: bool,
    #[serde(rename = "directScanoutTo", default)]
    pub direct_scanout_to: String,
    #[serde(rename = "directScanoutBlockedBy", default)]
    pub direct_scanout_blocked_by: Vec<String>,
}

impl Monitor {
    /// Logical width/height in Hyprland compositor coordinates (accounting for scale and rotation).
    pub fn logical_size(&self) -> (i32, i32) {
        let scale = if self.scale > 0.0 { self.scale } else { 1.0 };
        let (phys_w, phys_h) = if matches!(self.transform, 1 | 3 | 5 | 7) {
            (self.height, self.width)
        } else {
            (self.width, self.height)
        };
        let lw = ((phys_w as f64) / scale).round() as i32;
        let lh = ((phys_h as f64) / scale).round() as i32;
        (lw.max(1), lh.max(1))
    }

    pub fn contains_logical_point(&self, x: i32, y: i32) -> bool {
        let (lw, lh) = self.logical_size();
        x >= self.x && x < self.x + lw && y >= self.y && y < self.y + lh
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CursorPos {
    pub x: i32,
    pub y: i32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OverlayPlacement {
    /// Connector name matching `GdkMonitor::connector()` (e.g. "DP-1", "HDMI-A-1").
    pub monitor_name: String,
    /// Margin from left edge of `monitor_name` in logical pixels.
    pub margin_left: i32,
    /// Margin from top edge of `monitor_name` in logical pixels.
    pub margin_top: i32,
    /// True if placed via fallback corner rather than cursor position.
    pub is_fallback: bool,
    /// Corner a fallback card must hug. The margins above are computed from the configured
    /// panel size estimate; the UI re-derives them from the measured card so a smaller card
    /// still touches the bottom/right edge.
    #[serde(default)]
    pub anchor_corner: Option<Corner>,
}

pub fn is_game_focused(active: &ActiveWindow, allowed_classes: &[String]) -> bool {
    if active.class.is_empty() {
        return false;
    }
    allowed_classes
        .iter()
        .any(|c| c.eq_ignore_ascii_case(&active.class))
}

/// Compute clamped monitor-local logical placement for a layer-shell panel anchored `TOP | LEFT`.
#[allow(clippy::too_many_arguments)]
pub fn compute_placement(
    monitors: &[Monitor],
    cursor: Option<CursorPos>,
    active_window: Option<&ActiveWindow>,
    panel_width: i32,
    panel_height: i32,
    offset_x: i32,
    offset_y: i32,
    fallback_corner: Corner,
) -> Option<OverlayPlacement> {
    if monitors.is_empty() {
        return None;
    }

    const EDGE_PAD: i32 = 12;

    if let Some(pos) = cursor
        && let Some(mon) = monitors
            .iter()
            .find(|m| m.contains_logical_point(pos.x, pos.y))
    {
        let (lw, lh) = mon.logical_size();
        let local_x = pos.x - mon.x;
        let local_y = pos.y - mon.y;

        let mut left = local_x + offset_x;
        if left + panel_width + EDGE_PAD > lw {
            left = local_x - panel_width - offset_x;
        }
        let max_left = (lw - panel_width - EDGE_PAD).max(EDGE_PAD);
        left = left.clamp(EDGE_PAD, max_left);

        let mut top = local_y + offset_y;
        if top + panel_height + EDGE_PAD > lh {
            top = local_y - panel_height - offset_y;
        }
        let max_top = (lh - panel_height - EDGE_PAD).max(EDGE_PAD);
        top = top.clamp(EDGE_PAD, max_top);

        return Some(OverlayPlacement {
            monitor_name: mon.name.clone(),
            margin_left: left,
            margin_top: top,
            is_fallback: false,
            anchor_corner: None,
        });
    }

    // Fallback: prefer game monitor, then focused monitor, then first available monitor.
    let target = active_window
        .and_then(|w| monitors.iter().find(|m| m.id == w.monitor))
        .or_else(|| monitors.iter().find(|m| m.focused))
        .unwrap_or(&monitors[0]);

    let (lw, lh) = target.logical_size();
    let max_left = (lw - panel_width - EDGE_PAD).max(EDGE_PAD);
    let max_top = (lh - panel_height - EDGE_PAD).max(EDGE_PAD);

    let (left, top) = match fallback_corner {
        Corner::TopLeft => (EDGE_PAD, EDGE_PAD),
        Corner::TopRight => (max_left, EDGE_PAD),
        Corner::BottomLeft => (EDGE_PAD, max_top),
        Corner::BottomRight => (max_left, max_top),
    };

    Some(OverlayPlacement {
        monitor_name: target.name.clone(),
        margin_left: left,
        margin_top: top,
        is_fallback: true,
        anchor_corner: Some(fallback_corner),
    })
}

async fn run_hyprctl(args: &[&str]) -> Result<Vec<u8>> {
    let mut child = Command::new("hyprctl")
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .with_context(|| format!("failed to spawn hyprctl {:?}", args))?;

    let mut stdout = child
        .stdout
        .take()
        .ok_or_else(|| anyhow::anyhow!("hyprctl stdout missing"))?;
    let mut stderr = child
        .stderr
        .take()
        .ok_or_else(|| anyhow::anyhow!("hyprctl stderr missing"))?;

    let work = async move {
        let mut out_buf = Vec::new();
        let mut err_buf = Vec::new();
        let mut lim_out = (&mut stdout).take(MAX_HYPRCTL_BYTES as u64);
        let mut lim_err = (&mut stderr).take(4096);
        let (o, e, status) = tokio::join!(
            lim_out.read_to_end(&mut out_buf),
            lim_err.read_to_end(&mut err_buf),
            child.wait()
        );
        o?;
        e?;
        let status = status?;
        if !status.success() {
            anyhow::bail!(
                "hyprctl {:?} failed: {}",
                args,
                String::from_utf8_lossy(&err_buf).trim()
            );
        }
        Ok(out_buf)
    };

    timeout(HYPRCTL_TIMEOUT, work).await.map_err(|_| {
        anyhow::anyhow!(
            "hyprctl {:?} timed out after {}ms",
            args,
            HYPRCTL_TIMEOUT.as_millis()
        )
    })?
}

pub async fn get_active_window() -> Result<ActiveWindow> {
    let stdout = run_hyprctl(&["activewindow", "-j"]).await?;
    let text = String::from_utf8_lossy(&stdout);
    if text.trim().is_empty() || text.trim() == "{}" {
        return Ok(ActiveWindow::default());
    }
    let parsed: ActiveWindow = serde_json::from_str(&text)
        .with_context(|| format!("failed to parse activewindow JSON: {text}"))?;
    Ok(parsed)
}

pub async fn get_monitors() -> Result<Vec<Monitor>> {
    let stdout = run_hyprctl(&["monitors", "-j"]).await?;
    let parsed: Vec<Monitor> =
        serde_json::from_slice(&stdout).context("failed to parse monitors JSON")?;
    Ok(parsed)
}

pub async fn get_cursor_pos() -> Result<CursorPos> {
    let stdout = run_hyprctl(&["cursorpos", "-j"]).await?;
    let parsed: CursorPos =
        serde_json::from_slice(&stdout).context("failed to parse cursorpos JSON")?;
    Ok(parsed)
}

#[derive(Debug)]
pub enum SendShortcutError {
    /// Hyprland explicitly rejected the dispatch (e.g. window disappeared or invalid address),
    /// so no synthetic `Ctrl+C` was sent to the game.
    Rejected(String),
    /// Transport/timeout/process error where `Ctrl+C` may or may not have reached the game.
    Uncertain(anyhow::Error),
}

impl std::fmt::Display for SendShortcutError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Rejected(msg) => write!(f, "hyprctl rejected sendshortcut: {msg}"),
            Self::Uncertain(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for SendShortcutError {}

/// Classify `hyprctl dispatch sendshortcut` stdout:
/// - Explicit `"ok"` confirms delivery.
/// - Recognized Hyprland dispatcher errors prove no keystroke was sent (`Rejected`).
/// - Empty or unrecognized stdout cannot prove whether Ctrl+C was delivered (`Uncertain`),
///   so the daemon conservatively engages `SendShortcutGuard`.
fn parse_dispatch_reply(stdout: &[u8]) -> std::result::Result<(), SendShortcutError> {
    let text = String::from_utf8_lossy(stdout).trim().to_string();
    if text.eq_ignore_ascii_case("ok") {
        return Ok(());
    }
    if text.is_empty() {
        return Err(SendShortcutError::Uncertain(anyhow::anyhow!(
            "empty hyprctl dispatch reply"
        )));
    }
    let lower = text.to_ascii_lowercase();
    let explicit_rejection = lower.contains("window not found")
        || lower.contains("no window")
        || lower.contains("no active window")
        || lower.contains("invalid dispatcher")
        || lower.contains("invalid arg")
        || lower.contains("not enough args")
        || lower.contains("unknown request")
        || lower.contains("couldn't find");
    if explicit_rejection {
        Err(SendShortcutError::Rejected(text))
    } else {
        Err(SendShortcutError::Uncertain(anyhow::anyhow!(
            "unrecognized hyprctl dispatch reply: {text}"
        )))
    }
}

/// Send `Ctrl+C` directly to a specific verified window address (`address:0x...`) so
/// focus changes cannot accidentally dispatch to a different window of the same class.
///
/// Verifies that Hyprland explicitly confirmed `"ok"` (since `hyprctl dispatch` can exit 0 while
/// printing a dispatcher error such as `"Window not found"`), distinguishing explicit rejection
/// (`Rejected`) from transport/timeout/empty/unrecognized outcomes (`Uncertain`).
pub async fn send_copy_shortcut_to_address(
    window_address: &str,
) -> std::result::Result<(), SendShortcutError> {
    let addr = window_address.trim();
    if addr.is_empty()
        || !addr.starts_with("0x")
        || !addr[2..].chars().all(|c| c.is_ascii_hexdigit())
    {
        return Err(SendShortcutError::Rejected(format!(
            "invalid Hyprland window address: {window_address:?}"
        )));
    }
    let arg = format!("CTRL, C, address:{addr}");
    let stdout = run_hyprctl(&["dispatch", "sendshortcut", &arg])
        .await
        .map_err(SendShortcutError::Uncertain)?;
    parse_dispatch_reply(&stdout)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_monitors() -> Vec<Monitor> {
        vec![
            Monitor {
                id: 0,
                name: "HDMI-A-1".into(),
                width: 3440,
                height: 1440,
                x: 0,
                y: -1152,
                scale: 1.25,
                transform: 0,
                focused: false,
                dpms_status: true,
                vrr: false,
                solitary_blocked_by: vec![],
                actively_tearing: false,
                direct_scanout_to: "0".into(),
                direct_scanout_blocked_by: vec![],
            },
            Monitor {
                id: 1,
                name: "DP-1".into(),
                width: 3440,
                height: 1440,
                x: 0,
                y: 0,
                scale: 1.25,
                transform: 0,
                focused: true,
                dpms_status: true,
                vrr: false,
                solitary_blocked_by: vec![],
                actively_tearing: false,
                direct_scanout_to: "0".into(),
                direct_scanout_blocked_by: vec![],
            },
        ]
    }

    #[test]
    fn logical_size_at_125_scale() {
        let mons = sample_monitors();
        assert_eq!(mons[0].logical_size(), (2752, 1152));
        assert_eq!(mons[1].logical_size(), (2752, 1152));
    }

    #[test]
    fn upper_monitor_boundary_uses_logical_height() {
        let mons = sample_monitors();
        // y = -1 is bottom row of upper monitor (HDMI-A-1: [-1152, 0))
        let p_upper = compute_placement(
            &mons,
            Some(CursorPos { x: 100, y: -1 }),
            None,
            420,
            460,
            18,
            18,
            Corner::TopRight,
        )
        .unwrap();
        assert_eq!(p_upper.monitor_name, "HDMI-A-1");
        assert!(!p_upper.is_fallback);
        assert!(p_upper.margin_top >= 12 && p_upper.margin_top + 460 <= 1152 - 12);

        // y = 0 is top row of lower monitor (DP-1: [0, 1152))
        let p_lower = compute_placement(
            &mons,
            Some(CursorPos { x: 100, y: 0 }),
            None,
            420,
            460,
            18,
            18,
            Corner::TopRight,
        )
        .unwrap();
        assert_eq!(p_lower.monitor_name, "DP-1");
        assert_eq!(p_lower.margin_top, 18);
        assert_eq!(p_lower.margin_left, 118);
    }

    #[test]
    fn clamps_near_bottom_right_corner() {
        let mons = sample_monitors();
        let p = compute_placement(
            &mons,
            Some(CursorPos { x: 2740, y: 1140 }),
            None,
            420,
            460,
            18,
            18,
            Corner::TopRight,
        )
        .unwrap();
        assert_eq!(p.monitor_name, "DP-1");
        // Should flip to the left & above cursor so entire panel stays on DP-1.
        assert!(p.margin_left + 420 <= 2752 - 12);
        assert!(p.margin_top + 460 <= 1152 - 12);
        assert!(p.margin_left >= 12);
        assert!(p.margin_top >= 12);
    }

    #[test]
    fn fallback_uses_game_monitor_when_cursor_out_of_bounds() {
        let mons = sample_monitors();
        let game = ActiveWindow {
            class: "steam_app_2694490".into(),
            monitor: 0,
            ..Default::default()
        };
        let p = compute_placement(
            &mons,
            Some(CursorPos { x: -500, y: -5000 }),
            Some(&game),
            420,
            460,
            18,
            18,
            Corner::TopRight,
        )
        .unwrap();
        assert!(p.is_fallback);
        assert_eq!(p.monitor_name, "HDMI-A-1");
        assert_eq!(p.margin_left, 2752 - 420 - 12);
        assert_eq!(p.margin_top, 12);
    }

    #[test]
    fn parse_dispatch_reply_requires_explicit_ok_confirmation() {
        assert!(parse_dispatch_reply(b"ok\n").is_ok());
        assert!(parse_dispatch_reply(b"OK").is_ok());
        assert!(matches!(
            parse_dispatch_reply(b"Window not found\n"),
            Err(SendShortcutError::Rejected(ref s)) if s == "Window not found"
        ));
        assert!(
            matches!(
                parse_dispatch_reply(b"   \n"),
                Err(SendShortcutError::Uncertain(_))
            ),
            "empty stdout cannot prove Hyprland rejected input and must be Uncertain"
        );
        assert!(
            matches!(
                parse_dispatch_reply(b"unexpected status\n"),
                Err(SendShortcutError::Uncertain(_))
            ),
            "unrecognized stdout must conservatively be Uncertain"
        );
    }

    #[tokio::test]
    async fn send_copy_shortcut_rejects_invalid_address_as_explicit_rejection() {
        let err = send_copy_shortcut_to_address("not-an-address")
            .await
            .unwrap_err();
        assert!(matches!(err, SendShortcutError::Rejected(_)));
    }
}
