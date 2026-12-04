use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::process::Command;
use tokio::sync::{Mutex, watch};
use tokio::task::JoinHandle;
use tokio::time::{Duration, timeout};
use tracing::{debug, info, warn};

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

struct WatcherTask {
    stop_tx: watch::Sender<bool>,
    handle: JoinHandle<()>,
}

/// Manages an optional background `wl-paste --watch` listener.
/// Kept disabled in `CopyMode::Manual` so one-shot selections (`wl-copy --paste-once`)
/// from other applications are never consumed in the background.
#[derive(Clone)]
pub struct ClipboardWatcher {
    tx: Arc<watch::Sender<ClipboardEvent>>,
    rx: watch::Receiver<ClipboardEvent>,
    task: Arc<Mutex<Option<WatcherTask>>>,
}

impl Default for ClipboardWatcher {
    fn default() -> Self {
        Self::new()
    }
}

impl ClipboardWatcher {
    pub fn new() -> Self {
        let (tx, rx) = watch::channel(ClipboardEvent::default());
        Self {
            tx: Arc::new(tx),
            rx,
            task: Arc::new(Mutex::new(None)),
        }
    }

    /// Enable the background `wl-paste --watch` task (idempotent).
    pub async fn enable(&self) {
        let mut guard = self.task.lock().await;
        if guard.is_some() {
            return;
        }
        let (stop_tx, mut stop_rx) = watch::channel(false);
        let event_tx = self.tx.clone();
        let initial_seq = event_tx.borrow().seq;

        let handle = tokio::spawn(async move {
            let mut seq = initial_seq;
            let exe = std::env::current_exe().ok();
            info!("starting wl-paste --watch clipboard listener (send_shortcut mode)");

            loop {
                if *stop_rx.borrow() {
                    break;
                }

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
                        tokio::select! {
                            _ = stop_rx.changed() => break,
                            _ = tokio::time::sleep(Duration::from_secs(2)) => continue,
                        }
                    }
                };

                if let Some(stdout) = child.stdout.take() {
                    let mut lines = BufReader::new(stdout).lines();
                    loop {
                        tokio::select! {
                            biased;
                            _ = stop_rx.changed() => {
                                let _ = child.kill().await;
                                let _ = child.wait().await;
                                return;
                            }
                            line_res = lines.next_line() => {
                                match line_res {
                                    Ok(Some(line)) => {
                                        let (triggered_unix_ms, text) =
                                            match serde_json::from_str::<ClipboardFrame>(&line) {
                                                Ok(frame) => (frame.triggered_unix_ms, frame.text),
                                                Err(_) => (now_unix_ms(), String::new()),
                                            };
                                        seq = seq.saturating_add(1);
                                        let _ = event_tx.send(ClipboardEvent {
                                            seq,
                                            triggered_unix_ms,
                                            text,
                                        });
                                        debug!(seq, triggered_unix_ms, "clipboard selection captured");
                                    }
                                    Ok(None) | Err(_) => break,
                                }
                            }
                        }
                    }
                }

                let _ = child.wait().await;
                tokio::select! {
                    _ = stop_rx.changed() => break,
                    _ = tokio::time::sleep(Duration::from_millis(500)) => {}
                }
            }
            info!("stopped wl-paste --watch clipboard listener");
        });

        *guard = Some(WatcherTask { stop_tx, handle });
    }

    /// Stop the background `wl-paste --watch` task and wait for its child process to exit.
    pub async fn disable(&self) {
        let existing = { self.task.lock().await.take() };
        if let Some(w) = existing {
            let _ = w.stop_tx.send(true);
            let _ = timeout(Duration::from_millis(800), w.handle).await;
        }
    }

    pub fn current_seq(&self) -> u64 {
        self.rx.borrow().seq
    }

    /// Wait for a selection event with `seq > since_seq` AND `triggered_unix_ms >= min_triggered_ms`.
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
        .map_err(|_| {
            anyhow::anyhow!(
                "wl-paste timed out after {}ms",
                READ_CLIPBOARD_TIMEOUT.as_millis()
            )
        })?
}

pub type SharedClipboardWatcher = Arc<ClipboardWatcher>;
