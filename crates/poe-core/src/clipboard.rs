use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::process::Command;
use tokio::sync::watch;
use tokio::time::{Duration, timeout};
use tracing::{debug, warn};

const READ_CLIPBOARD_TIMEOUT: Duration = Duration::from_millis(1200);
const MAX_CLIPBOARD_BYTES: usize = 64 * 1024;

/// Atomic snapshot captured directly from a Wayland `wl-paste --watch` selection event.
#[derive(Debug, Clone, Default)]
pub struct ClipboardEvent {
    pub seq: u64,
    /// Wall-clock timestamp (ms since epoch) captured by `clip-frame` BEFORE reading payload.
    pub triggered_unix_ms: u64,
    pub text: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ClipboardFrame {
    #[serde(default)]
    pub triggered_unix_ms: u64,
    pub text: String,
}

pub fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Tracks Wayland clipboard selection events via `wl-paste --watch <exe> clip-frame`,
/// binding each monotonic `seq` and selection-arrival timestamp to the exact UTF-8 payload.
#[derive(Clone)]
pub struct ClipboardWatcher {
    rx: watch::Receiver<ClipboardEvent>,
}

impl ClipboardWatcher {
    pub fn spawn() -> Self {
        let (tx, rx) = watch::channel(ClipboardEvent::default());
        tokio::spawn(async move {
            let mut seq = 0u64;
            let exe = std::env::current_exe().ok();

            loop {
                let mut cmd = Command::new("wl-paste");
                cmd.args(["--type", "text/plain", "--watch"]);
                if let Some(ref exe_path) = exe {
                    cmd.arg(exe_path).arg("clip-frame");
                } else {
                    cmd.args(["printf", "1\\n"]);
                }

                let child = cmd
                    .stdout(Stdio::piped())
                    .stderr(Stdio::null())
                    .kill_on_drop(true)
                    .spawn();

                let mut child = match child {
                    Ok(c) => c,
                    Err(e) => {
                        warn!(error = %e, "wl-paste --watch failed to spawn; retrying in 2s");
                        tokio::time::sleep(Duration::from_secs(2)).await;
                        continue;
                    }
                };

                if let Some(stdout) = child.stdout.take() {
                    let mut lines = BufReader::new(stdout).lines();
                    while let Ok(Some(line)) = lines.next_line().await {
                        let (triggered_unix_ms, text) =
                            match serde_json::from_str::<ClipboardFrame>(&line) {
                                Ok(frame) => (frame.triggered_unix_ms, frame.text),
                                Err(_) => (now_unix_ms(), String::new()),
                            };
                        seq = seq.saturating_add(1);
                        let _ = tx.send(ClipboardEvent {
                            seq,
                            triggered_unix_ms,
                            text,
                        });
                        debug!(seq, triggered_unix_ms, "clipboard selection captured atomically");
                    }
                }

                let _ = child.wait().await;
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        });

        Self { rx }
    }

    pub fn current_seq(&self) -> u64 {
        self.rx.borrow().seq
    }

    /// Wait for a selection event with `seq > since_seq` AND `triggered_unix_ms >= min_triggered_ms`
    /// so a delayed frame from an earlier timed-out attempt cannot satisfy a newer check.
    pub async fn wait_for_fresh_event(
        &self,
        since_seq: u64,
        min_triggered_ms: u64,
        max_wait: Duration,
    ) -> Option<ClipboardEvent> {
        let mut rx = self.rx.clone();
        {
            let cur = rx.borrow_and_update().clone();
            if cur.seq > since_seq && cur.triggered_unix_ms >= min_triggered_ms {
                return Some(cur);
            }
        }
        let fut = async {
            loop {
                if rx.changed().await.is_err() {
                    return None;
                }
                let cur = rx.borrow().clone();
                if cur.seq > since_seq && cur.triggered_unix_ms >= min_triggered_ms {
                    return Some(cur);
                }
            }
        };
        timeout(max_wait, fut).await.ok().flatten()
    }
}

/// Read current UTF-8 text from Wayland clipboard with a strict deadline and child kill on timeout
/// so a hung clipboard owner can never deadlock the daemon.
pub async fn read_clipboard_text() -> Result<String> {
    if let Ok(text) = run_wl_paste_with_timeout(&["--no-newline", "--type", "text/plain"]).await {
        return Ok(text);
    }
    run_wl_paste_with_timeout(&["--no-newline"]).await
}

async fn run_wl_paste_with_timeout(args: &[&str]) -> Result<String> {
    let mut child = Command::new("wl-paste")
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .context("failed to spawn wl-paste")?;

    let mut stdout = child
        .stdout
        .take()
        .ok_or_else(|| anyhow::anyhow!("wl-paste stdout missing"))?;
    let mut stderr = child
        .stderr
        .take()
        .ok_or_else(|| anyhow::anyhow!("wl-paste stderr missing"))?;

    let work = async move {
        let mut out_buf = Vec::new();
        let mut err_buf = Vec::new();
        let mut limited_out = (&mut stdout).take(MAX_CLIPBOARD_BYTES as u64);
        let mut limited_err = (&mut stderr).take(4096);
        let (o, e, status) = tokio::join!(
            limited_out.read_to_end(&mut out_buf),
            limited_err.read_to_end(&mut err_buf),
            child.wait()
        );
        o?;
        e?;
        let status = status?;
        if !status.success() {
            anyhow::bail!(
                "wl-paste failed: {}",
                String::from_utf8_lossy(&err_buf).trim()
            );
        }
        Ok(String::from_utf8_lossy(&out_buf).into_owned())
    };

    timeout(READ_CLIPBOARD_TIMEOUT, work)
        .await
        .map_err(|_| anyhow::anyhow!("wl-paste timed out after {}ms", READ_CLIPBOARD_TIMEOUT.as_millis()))?
}

pub type SharedClipboardWatcher = Arc<ClipboardWatcher>;
