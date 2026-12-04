use anyhow::{Context, Result};
use std::process::Stdio;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio::sync::watch;
use tokio::time::{Duration, timeout};
use tracing::{debug, warn};

/// Tracks Wayland clipboard selection events via `wl-paste --watch`.
/// Increments `seq` on every compositor selection event—even when the user copies
/// the exact same item twice in a row.
#[derive(Clone)]
pub struct ClipboardWatcher {
    rx: watch::Receiver<u64>,
}

impl ClipboardWatcher {
    pub fn spawn() -> Self {
        let (tx, rx) = watch::channel(0u64);
        tokio::spawn(async move {
            let mut seq = 0u64;
            loop {
                let child = Command::new("wl-paste")
                    .args(["--type", "text/plain", "--watch", "printf", "1\\n"])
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
                    while let Ok(Some(_line)) = lines.next_line().await {
                        seq = seq.saturating_add(1);
                        let _ = tx.send(seq);
                        debug!(seq, "clipboard selection updated");
                    }
                }

                let _ = child.wait().await;
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        });

        Self { rx }
    }

    pub fn current_seq(&self) -> u64 {
        *self.rx.borrow()
    }

    /// Wait until the clipboard selection sequence advances past `since_seq`.
    pub async fn wait_for_change(&self, since_seq: u64, max_wait: Duration) -> bool {
        let mut rx = self.rx.clone();
        if *rx.borrow_and_update() > since_seq {
            return true;
        }
        let fut = async {
            loop {
                if rx.changed().await.is_err() {
                    return false;
                }
                if *rx.borrow() > since_seq {
                    return true;
                }
            }
        };
        timeout(max_wait, fut).await.unwrap_or(false)
    }
}

/// Read current UTF-8 text from Wayland clipboard using `wl-paste --no-newline`.
pub async fn read_clipboard_text() -> Result<String> {
    let out = Command::new("wl-paste")
        .args(["--no-newline", "--type", "text/plain"])
        .output()
        .await
        .context("failed to execute wl-paste")?;

    if !out.status.success() {
        // Fallback without explicit MIME type (some XWayland apps advertise UTF8_STRING).
        let fallback = Command::new("wl-paste")
            .args(["--no-newline"])
            .output()
            .await
            .context("failed to execute wl-paste fallback")?;
        if !fallback.status.success() {
            anyhow::bail!(
                "wl-paste failed: {}",
                String::from_utf8_lossy(&fallback.stderr).trim()
            );
        }
        return Ok(String::from_utf8_lossy(&fallback.stdout).into_owned());
    }

    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

pub type SharedClipboardWatcher = Arc<ClipboardWatcher>;
