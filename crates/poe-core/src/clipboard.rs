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
const INITIAL_SNAPSHOT_SETTLE: Duration = Duration::from_millis(120);
const MAX_CLIPBOARD_BYTES: usize = 64 * 1024;

/// Atomic snapshot captured directly from a Wayland `wl-paste --watch` selection change event.
#[derive(Debug, Clone, Default)]
pub struct ClipboardEvent {
    pub epoch: u64,
    pub seq: u64,
    /// Wall-clock timestamp (ms since epoch) captured by `clip-frame` BEFORE reading payload.
    pub triggered_unix_ms: u64,
    pub text: String,
}

#[derive(Debug, Clone, Default)]
struct WatcherState {
    epoch: u64,
    ready: bool,
    event: ClipboardEvent,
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
/// Separates the initial clipboard snapshot emitted at `wl-paste --watch` startup from genuine
/// subsequent selection change events, and bumps `epoch` on every spawn/restart so waiters
/// abort cleanly if the watcher restarts.
#[derive(Clone)]
pub struct ClipboardWatcher {
    tx: Arc<watch::Sender<WatcherState>>,
    rx: watch::Receiver<WatcherState>,
    task: Arc<Mutex<Option<WatcherTask>>>,
}

impl Default for ClipboardWatcher {
    fn default() -> Self {
        Self::new()
    }
}

impl ClipboardWatcher {
    pub fn new() -> Self {
        let (tx, rx) = watch::channel(WatcherState::default());
        Self {
            tx: Arc::new(tx),
            rx,
            task: Arc::new(Mutex::new(None)),
        }
    }

    /// Enable the background `wl-paste --watch` task and wait briefly for its initial snapshot
    /// to settle so the first hotkey cannot mistake pre-existing clipboard contents for Ctrl+C.
    pub async fn enable(&self) {
        let mut guard = self.task.lock().await;
        if guard.is_some() {
            return;
        }
        let (stop_tx, mut stop_rx) = watch::channel(false);
        let state_tx = self.tx.clone();

        let handle = tokio::spawn(async move {
            let mut seq = state_tx.borrow().event.seq;
            let mut epoch = state_tx.borrow().epoch;
            let exe = std::env::current_exe().ok();
            info!("starting wl-paste --watch clipboard listener (send_shortcut mode)");

            loop {
                if *stop_rx.borrow() {
                    break;
                }

                // Mark not-ready and bump epoch on every spawn/restart.
                epoch = epoch.saturating_add(1);
                state_tx.send_modify(|s| {
                    s.epoch = epoch;
                    s.ready = false;
                });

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

                    // Consume and discard the initial snapshot emitted immediately on startup
                    // (or mark ready after INITIAL_SNAPSHOT_SETTLE if the clipboard is empty).
                    tokio::select! {
                        biased;
                        _ = stop_rx.changed() => {
                            let _ = child.kill().await;
                            let _ = child.wait().await;
                            state_tx.send_modify(|s| s.ready = false);
                            return;
                        }
                        first = lines.next_line() => {
                            match first {
                                Ok(Some(_initial)) => {
                                    debug!(epoch, "discarded initial wl-paste --watch snapshot");
                                    state_tx.send_modify(|s| {
                                        s.epoch = epoch;
                                        s.ready = true;
                                    });
                                }
                                Ok(None) | Err(_) => {
                                    let _ = child.wait().await;
                                    tokio::select! {
                                        _ = stop_rx.changed() => break,
                                        _ = tokio::time::sleep(Duration::from_millis(500)) => continue,
                                    }
                                }
                            }
                        }
                        _ = tokio::time::sleep(INITIAL_SNAPSHOT_SETTLE) => {
                            debug!(epoch, "wl-paste --watch ready (no initial text selection)");
                            state_tx.send_modify(|s| {
                                s.epoch = epoch;
                                s.ready = true;
                            });
                        }
                    }

                    // All subsequent lines represent genuine selection change events.
                    loop {
                        tokio::select! {
                            biased;
                            _ = stop_rx.changed() => {
                                let _ = child.kill().await;
                                let _ = child.wait().await;
                                state_tx.send_modify(|s| s.ready = false);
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
                                        state_tx.send_modify(|s| {
                                            s.epoch = epoch;
                                            s.ready = true;
                                            s.event = ClipboardEvent {
                                                epoch,
                                                seq,
                                                triggered_unix_ms,
                                                text,
                                            };
                                        });
                                        debug!(epoch, seq, triggered_unix_ms, "clipboard change captured");
                                    }
                                    Ok(None) | Err(_) => break,
                                }
                            }
                        }
                    }
                }

                state_tx.send_modify(|s| s.ready = false);
                let _ = child.wait().await;
                tokio::select! {
                    _ = stop_rx.changed() => break,
                    _ = tokio::time::sleep(Duration::from_millis(500)) => {}
                }
            }
            state_tx.send_modify(|s| s.ready = false);
            info!("stopped wl-paste --watch clipboard listener");
        });

        *guard = Some(WatcherTask { stop_tx, handle });
        drop(guard);

        // Wait briefly for the initial snapshot to be discarded before returning.
        let mut rx = self.rx.clone();
        let _ = timeout(Duration::from_millis(300), async move {
            while !rx.borrow().ready {
                if rx.changed().await.is_err() {
                    break;
                }
            }
        })
        .await;
    }

    /// Stop the background `wl-paste --watch` task and wait for its child process to exit.
    pub async fn disable(&self) {
        let existing = { self.task.lock().await.take() };
        if let Some(w) = existing {
            let _ = w.stop_tx.send(true);
            let _ = timeout(Duration::from_millis(800), w.handle).await;
        }
        self.tx.send_modify(|s| s.ready = false);
    }

    pub fn current_seq(&self) -> u64 {
        self.rx.borrow().event.seq
    }

    /// Returns `Some((epoch, seq))` only when the watcher is active and past its initial snapshot.
    pub fn ready_checkpoint(&self) -> Option<(u64, u64)> {
        let s = self.rx.borrow();
        if s.ready {
            Some((s.epoch, s.event.seq))
        } else {
            None
        }
    }

    /// Wait for a genuine post-startup selection change in the SAME `expected_epoch`.
    /// Immediately returns `None` if the watcher restarts or becomes unready.
    pub async fn wait_for_fresh_event(
        &self,
        expected_epoch: u64,
        since_seq: u64,
        min_triggered_ms: u64,
        max_wait: Duration,
    ) -> Option<ClipboardEvent> {
        let mut rx = self.rx.clone();
        {
            let cur = rx.borrow_and_update().clone();
            if !cur.ready || cur.epoch != expected_epoch {
                return None;
            }
            if cur.event.seq > since_seq
                && cur.event.epoch == expected_epoch
                && cur.event.triggered_unix_ms >= min_triggered_ms
            {
                return Some(cur.event);
            }
        }
        let fut = async {
            loop {
                if rx.changed().await.is_err() {
                    return None;
                }
                let cur = rx.borrow().clone();
                if !cur.ready || cur.epoch != expected_epoch {
                    return None;
                }
                if cur.event.seq > since_seq
                    && cur.event.epoch == expected_epoch
                    && cur.event.triggered_unix_ms >= min_triggered_ms
                {
                    return Some(cur.event);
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

#[cfg(test)]
mod tests {
    use super::*;

    impl ClipboardWatcher {
        fn set_ready_for_test(&self, epoch: u64, seq: u64, triggered_unix_ms: u64, text: &str) {
            self.tx.send_modify(|s| {
                s.epoch = epoch;
                s.ready = true;
                s.event = ClipboardEvent {
                    epoch,
                    seq,
                    triggered_unix_ms,
                    text: text.to_string(),
                };
            });
        }
    }

    #[tokio::test]
    async fn wait_for_fresh_event_accepts_fast_event_delivered_before_dispatch_returns() {
        let watcher = ClipboardWatcher::new();
        watcher.set_ready_for_test(1, 10, 1000, "old item");

        let (epoch, seq_before) = watcher.ready_checkpoint().expect("watcher ready");
        let dispatch_start_ms = 2000;

        // Simulate PoE 2 updating clipboard at t=2003ms BEFORE `hyprctl sendshortcut` returns
        // and before `wait_for_fresh_event` is even awaited.
        watcher.set_ready_for_test(epoch, seq_before + 1, 2003, "new hovered item");

        let ev = watcher
            .wait_for_fresh_event(epoch, seq_before, dispatch_start_ms, Duration::from_millis(100))
            .await
            .expect("fast Ctrl+C event delivered before hyprctl returns must be accepted");
        assert_eq!(ev.seq, seq_before + 1);
        assert_eq!(ev.text, "new hovered item");
    }

    #[tokio::test]
    async fn wait_for_fresh_event_rejects_event_triggered_before_dispatch_start() {
        let watcher = ClipboardWatcher::new();
        watcher.set_ready_for_test(1, 10, 1000, "old item");

        let (epoch, seq_before) = watcher.ready_checkpoint().expect("watcher ready");
        let dispatch_start_ms = 2000;

        // Pre-dispatch clipboard manager event triggered before dispatch_start_ms must be ignored.
        watcher.set_ready_for_test(epoch, seq_before + 1, 1995, "stale clipboard manager item");

        let ev = watcher
            .wait_for_fresh_event(epoch, seq_before, dispatch_start_ms, Duration::from_millis(40))
            .await;
        assert!(ev.is_none());
    }
}
