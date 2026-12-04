use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::process::Stdio;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio::sync::watch;
use tokio::time::{Duration, timeout};
use tracing::{debug, warn};

/// Atomic snapshot captured directly from a Wayland `wl-paste --watch` selection event.
#[derive(Debug, Clone, Default)]
pub struct ClipboardEvent {
    pub seq: u64,
    pub text: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ClipboardFrame {
    pub text: String,
}

/// Tracks Wayland clipboard selection events via `wl-paste --watch <exe> clip-frame`,
/// binding each monotonic `seq` to the exact UTF-8 payload delivered by that selection event.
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
                        let text = match serde_json::from_str::<ClipboardFrame>(&line) {
                            Ok(frame) => frame.text,
                            Err(_) => String::new(),
                        };
                        seq = seq.saturating_add(1);
                        let _ = tx.send(ClipboardEvent { seq, text });
                        debug!(seq, "clipboard selection captured atomically");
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

    /// Wait until a new selection event advances past `since_seq`, returning that event's
    /// atomic `(seq, text)` snapshot.
    pub async fn wait_for_event(
        &self,
        since_seq: u64,
        max_wait: Duration,
    ) -> Option<ClipboardEvent> {
        let mut rx = self.rx.clone();
        {
            let cur = rx.borrow_and_update().clone();
            if cur.seq > since_seq {
                return Some(cur);
            }
        }
        let fut = async {
            loop {
                if rx.changed().await.is_err() {
                    return None;
                }
                let cur = rx.borrow().clone();
                if cur.seq > since_seq {
                    return Some(cur);
                }
            }
        };
        timeout(max_wait, fut).await.ok().flatten()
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
