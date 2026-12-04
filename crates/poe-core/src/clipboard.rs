use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::io::{BufRead, BufReader as StdBufReader};
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Arc, Mutex as StdMutex};
use tokio::io::AsyncReadExt;
use tokio::process::Command;
use tokio::sync::{Mutex, mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::{Duration, timeout};
use tracing::{debug, info, warn};

const READ_CLIPBOARD_TIMEOUT: Duration = Duration::from_millis(1200);
const INITIAL_SNAPSHOT_PROBE_INTERVAL: Duration = Duration::from_millis(120);
const LIST_TYPES_TIMEOUT: Duration = Duration::from_millis(500);
const MAX_CLIPBOARD_BYTES: usize = 64 * 1024;

/// Atomic snapshot captured directly from a Wayland `wl-paste --watch` selection change event.
#[derive(Debug, Clone, Default)]
pub struct ClipboardEvent {
    pub epoch: u64,
    pub seq: u64,
    /// Monotonic clock timestamp (`CLOCK_MONOTONIC` ms) captured at `clip-frame` process entry
    /// BEFORE reading stdin payload.
    pub triggered_mono_ms: u64,
    /// Monotonic clock timestamp (`CLOCK_MONOTONIC` ms) captured in the watcher OS thread
    /// when the frame arrived from `wl-paste`.
    pub received_mono_ms: u64,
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
    pub triggered_mono_ms: u64,
    pub text: String,
}

/// Process-wide monotonic timestamp in milliseconds (`CLOCK_MONOTONIC`), immune to wall-clock
/// adjustments and comparable across `poe-overlay` daemon and `clip-frame` child processes.
pub fn now_monotonic_ms() -> u64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) };
    if rc == 0 && ts.tv_sec >= 0 && ts.tv_nsec >= 0 {
        (ts.tv_sec as u64)
            .saturating_mul(1000)
            .saturating_add((ts.tv_nsec as u64) / 1_000_000)
    } else {
        0
    }
}

/// Synchronous `clip-frame` fast-path (runs BEFORE Tokio/clap startup so `triggered_mono_ms`
/// is captured immediately at process entry with sub-millisecond overhead).
/// Reads up to 64 KiB from stdin within a strict 1000ms monotonic deadline.
pub fn run_clip_frame_blocking(triggered_mono_ms: u64) -> Result<bool> {
    let deadline = triggered_mono_ms.saturating_add(1000);
    let mut bytes = Vec::new();
    let mut buf = [0u8; 4096];

    while bytes.len() < MAX_CLIPBOARD_BYTES {
        let now = now_monotonic_ms();
        if now >= deadline {
            return Ok(false);
        }
        let rem_ms = (deadline - now).min(i32::MAX as u64) as i32;
        let mut pfd = libc::pollfd {
            fd: libc::STDIN_FILENO,
            events: libc::POLLIN,
            revents: 0,
        };
        let prc = unsafe { libc::poll(&mut pfd, 1, rem_ms) };
        if prc == 0 {
            return Ok(false);
        }
        if prc < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err.into());
        }
        let to_read = (MAX_CLIPBOARD_BYTES - bytes.len()).min(buf.len());
        let n = unsafe {
            libc::read(
                libc::STDIN_FILENO,
                buf.as_mut_ptr().cast::<libc::c_void>(),
                to_read,
            )
        };
        if n == 0 {
            break;
        }
        if n < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err.into());
        }
        bytes.extend_from_slice(&buf[..n as usize]);
    }

    let frame = ClipboardFrame {
        triggered_mono_ms,
        text: String::from_utf8_lossy(&bytes).into_owned(),
    };
    println!("{}", serde_json::to_string(&frame)?);
    Ok(true)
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

                let mut watch_proc = match spawn_pdeathsig_wl_paste(exe.clone()) {
                    Ok(p) => p,
                    Err(e) => {
                        warn!(error = %e, "wl-paste --watch failed to spawn; retrying in 2s");
                        tokio::select! {
                            _ = stop_rx.changed() => break,
                            _ = tokio::time::sleep(Duration::from_secs(2)) => continue,
                        }
                    }
                };

                // Confirm readiness ONLY via an explicit discarded initial frame OR an explicit
                // `wl-paste --list-types` confirmation that no plain-text selection is offered.
                // Never treat a bare timeout as proof that the clipboard is empty.
                let mut initialized = false;
                while !initialized {
                    tokio::select! {
                        biased;
                        _ = stop_rx.changed() => {
                            watch_proc.terminate();
                            state_tx.send_modify(|s| s.ready = false);
                            return;
                        }
                        first = watch_proc.line_rx.recv() => {
                            match first {
                                Some(_initial) => {
                                    debug!(epoch, "discarded initial wl-paste --watch snapshot");
                                    state_tx.send_modify(|s| {
                                        s.epoch = epoch;
                                        s.ready = true;
                                    });
                                    initialized = true;
                                }
                                None => break,
                            }
                        }
                        _ = tokio::time::sleep(INITIAL_SNAPSHOT_PROBE_INTERVAL) => {
                            match probe_clipboard_plain_text_offer().await {
                                ClipboardOfferProbe::NoPlainText => {
                                    debug!(epoch, "wl-paste --watch ready (confirmed no text/plain clipboard offer)");
                                    state_tx.send_modify(|s| {
                                        s.epoch = epoch;
                                        s.ready = true;
                                    });
                                    initialized = true;
                                }
                                ClipboardOfferProbe::HasPlainText => {
                                    debug!(epoch, "text/plain clipboard offer present; awaiting initial snapshot frame");
                                }
                                ClipboardOfferProbe::Unknown => {
                                    debug!(epoch, "clipboard MIME probe inconclusive; keeping watcher not-ready");
                                }
                            }
                        }
                    }
                }

                if initialized {
                    // All subsequent lines represent genuine selection change events.
                    loop {
                        tokio::select! {
                            biased;
                            _ = stop_rx.changed() => {
                                watch_proc.terminate();
                                state_tx.send_modify(|s| s.ready = false);
                                return;
                            }
                            line_opt = watch_proc.line_rx.recv() => {
                                match line_opt {
                                    Some((received_mono_ms, line)) => {
                                        let (triggered_mono_ms, text) =
                                            match serde_json::from_str::<ClipboardFrame>(&line) {
                                                Ok(frame) if frame.triggered_mono_ms > 0 => {
                                                    (frame.triggered_mono_ms, frame.text)
                                                }
                                                Ok(frame) => (received_mono_ms, frame.text),
                                                Err(_) => (received_mono_ms, String::new()),
                                            };
                                        seq = seq.saturating_add(1);
                                        state_tx.send_modify(|s| {
                                            s.epoch = epoch;
                                            s.ready = true;
                                            s.event = ClipboardEvent {
                                                epoch,
                                                seq,
                                                triggered_mono_ms,
                                                received_mono_ms,
                                                text,
                                            };
                                        });
                                        debug!(
                                            epoch,
                                            seq,
                                            triggered_mono_ms,
                                            received_mono_ms,
                                            "clipboard change captured"
                                        );
                                    }
                                    None => break,
                                }
                            }
                        }
                    }
                }

                watch_proc.terminate();
                state_tx.send_modify(|s| s.ready = false);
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

    /// Wait for a genuine post-startup selection change in the SAME `expected_epoch`, requiring
    /// both the hook entry timestamp (`triggered_mono_ms`) and watcher arrival timestamp
    /// (`received_mono_ms`) to be at or after `min_triggered_mono_ms`.
    /// Immediately returns `None` if the watcher restarts or becomes unready.
    pub async fn wait_for_fresh_event(
        &self,
        expected_epoch: u64,
        since_seq: u64,
        min_triggered_mono_ms: u64,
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
                && cur.event.triggered_mono_ms >= min_triggered_mono_ms
                && cur.event.received_mono_ms >= min_triggered_mono_ms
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
                    && cur.event.triggered_mono_ms >= min_triggered_mono_ms
                    && cur.event.received_mono_ms >= min_triggered_mono_ms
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClipboardOfferProbe {
    HasPlainText,
    NoPlainText,
    Unknown,
}

fn classify_list_types_probe(success: bool, stdout: &str, stderr: &str) -> ClipboardOfferProbe {
    if success {
        let has_text = stdout.lines().any(|line| {
            let t = line.trim().to_ascii_lowercase();
            t == "text/plain"
                || t.starts_with("text/plain;")
                || t == "utf8_string"
                || t == "text"
                || t == "string"
        });
        if has_text {
            ClipboardOfferProbe::HasPlainText
        } else {
            ClipboardOfferProbe::NoPlainText
        }
    } else {
        let err = stderr.to_ascii_lowercase();
        if err.contains("nothing is copied") || err.contains("no selection") {
            ClipboardOfferProbe::NoPlainText
        } else {
            ClipboardOfferProbe::Unknown
        }
    }
}

/// Non-destructive MIME offer probe via `wl-paste --list-types` (never consumes one-shot data).
async fn probe_clipboard_plain_text_offer() -> ClipboardOfferProbe {
    let mut child = match Command::new("wl-paste")
        .arg("--list-types")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
    {
        Ok(c) => c,
        Err(_) => return ClipboardOfferProbe::Unknown,
    };

    let mut stdout = match child.stdout.take() {
        Some(s) => s,
        None => return ClipboardOfferProbe::Unknown,
    };
    let mut stderr = match child.stderr.take() {
        Some(s) => s,
        None => return ClipboardOfferProbe::Unknown,
    };

    let work = async move {
        let mut out = Vec::new();
        let mut err = Vec::new();
        let mut limited_out = (&mut stdout).take(8192);
        let mut limited_err = (&mut stderr).take(4096);
        let (o, e, status) = tokio::join!(
            limited_out.read_to_end(&mut out),
            limited_err.read_to_end(&mut err),
            child.wait()
        );
        if o.is_err() || e.is_err() {
            return ClipboardOfferProbe::Unknown;
        }
        match status {
            Ok(st) => classify_list_types_probe(
                st.success(),
                &String::from_utf8_lossy(&out),
                &String::from_utf8_lossy(&err),
            ),
            Err(_) => ClipboardOfferProbe::Unknown,
        }
    };

    timeout(LIST_TYPES_TIMEOUT, work)
        .await
        .unwrap_or(ClipboardOfferProbe::Unknown)
}

struct WatchedProcess {
    line_rx: mpsc::UnboundedReceiver<(u64, String)>,
    child_pid: Arc<StdMutex<Option<libc::pid_t>>>,
}

impl WatchedProcess {
    fn terminate(&self) {
        // Hold the PID mutex across `kill` so the supervisor thread cannot reap the child
        // (risking PID reuse) until the signal has been delivered.
        let guard = self.child_pid.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(pid) = *guard {
            unsafe {
                libc::kill(pid, libc::SIGTERM);
            }
        }
    }
}

impl Drop for WatchedProcess {
    fn drop(&mut self) {
        self.terminate();
    }
}

/// Spawn `wl-paste --type text/plain --watch` on a dedicated OS thread with Linux
/// `PR_SET_PDEATHSIG(SIGTERM)`. Because the spawning OS thread stays alive for the child's
/// full lifetime, `PR_SET_PDEATHSIG` will not fire early on thread-pool churn, and if the daemon
/// crashes or receives `SIGKILL`, the kernel immediately terminates `wl-paste`.
fn spawn_pdeathsig_wl_paste(exe: Option<PathBuf>) -> Result<WatchedProcess> {
    let (line_tx, line_rx) = mpsc::unbounded_channel();
    let (init_tx, init_rx) = std::sync::mpsc::sync_channel::<Result<()>>(1);
    let child_pid: Arc<StdMutex<Option<libc::pid_t>>> = Arc::new(StdMutex::new(None));
    let child_pid_bg = child_pid.clone();

    std::thread::Builder::new()
        .name("poe-wl-paste-watch".into())
        .spawn(move || {
            let parent_pid = unsafe { libc::getpid() };
            let mut cmd = std::process::Command::new("wl-paste");
            cmd.args(["--type", "text/plain", "--watch"]);
            if let Some(ref exe_path) = exe {
                cmd.arg(exe_path).arg("clip-frame");
            } else {
                cmd.args(["printf", "1\\n"]);
            }
            cmd.stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::null());

            unsafe {
                cmd.pre_exec(move || {
                    if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGTERM) != 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                    // Close fork/prctl race window if the parent already died before prctl ran.
                    if libc::getppid() != parent_pid {
                        libc::_exit(0);
                    }
                    Ok(())
                });
            }

            let mut child = match cmd.spawn() {
                Ok(c) => c,
                Err(e) => {
                    let _ = init_tx.send(Err(anyhow::Error::new(e)));
                    return;
                }
            };

            {
                let mut guard = child_pid_bg.lock().unwrap_or_else(|e| e.into_inner());
                *guard = Some(child.id() as libc::pid_t);
            }
            let _ = init_tx.send(Ok(()));

            if let Some(stdout) = child.stdout.take() {
                let reader = StdBufReader::new(stdout);
                for line in reader.lines() {
                    match line {
                        Ok(l) => {
                            let recv_mono_ms = now_monotonic_ms();
                            if line_tx.send((recv_mono_ms, l)).is_err() {
                                break;
                            }
                        }
                        Err(_) => break,
                    }
                }
            }

            // Clear PID before reaping so `terminate()` can never signal a recycled PID.
            {
                let mut guard = child_pid_bg.lock().unwrap_or_else(|e| e.into_inner());
                *guard = None;
            }
            let _ = child.kill();
            let _ = child.wait();
        })
        .context("failed to spawn wl-paste supervisor thread")?;

    init_rx
        .recv()
        .context("wl-paste supervisor thread exited before spawn")??;

    Ok(WatchedProcess { line_rx, child_pid })
}

pub type SharedClipboardWatcher = Arc<ClipboardWatcher>;

#[cfg(test)]
mod tests {
    use super::*;

    impl ClipboardWatcher {
        fn set_ready_for_test(&self, epoch: u64, seq: u64, triggered_mono_ms: u64, text: &str) {
            self.tx.send_modify(|s| {
                s.epoch = epoch;
                s.ready = true;
                s.event = ClipboardEvent {
                    epoch,
                    seq,
                    triggered_mono_ms,
                    received_mono_ms: triggered_mono_ms,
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

    #[test]
    fn list_types_probe_distinguishes_text_offer_empty_and_error() {
        assert_eq!(
            classify_list_types_probe(true, "text/plain;charset=utf-8\nUTF8_STRING\n", ""),
            ClipboardOfferProbe::HasPlainText
        );
        assert_eq!(
            classify_list_types_probe(true, "image/png\n", ""),
            ClipboardOfferProbe::NoPlainText
        );
        assert_eq!(
            classify_list_types_probe(false, "", "Nothing is copied\n"),
            ClipboardOfferProbe::NoPlainText
        );
        assert_eq!(
            classify_list_types_probe(false, "", "Failed to connect to a compositor\n"),
            ClipboardOfferProbe::Unknown
        );
    }

    #[test]
    fn ready_checkpoint_rejects_same_seq_after_watcher_restart() {
        let watcher = ClipboardWatcher::new();
        watcher.set_ready_for_test(1, 42, 2000, "item A");
        assert_eq!(watcher.ready_checkpoint(), Some((1, 42)));

        // Simulate watcher restart: epoch bumps to 2 while seq remains 42.
        watcher.set_ready_for_test(2, 42, 2000, "item A");
        assert_ne!(watcher.ready_checkpoint(), Some((1, 42)));
        assert_eq!(watcher.ready_checkpoint(), Some((2, 42)));
    }
}
