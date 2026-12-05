use anyhow::{Context, Result, bail};
use std::collections::HashMap;
use std::io::Write;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Instant;
use tokio::io::AsyncReadExt;
use tokio::process::Command;
use tokio::sync::{Mutex, oneshot, watch};
use tokio::time::{Duration, timeout};
use tracing::{debug, info, warn};

const READ_CLIPBOARD_TIMEOUT: Duration = Duration::from_millis(1200);
const SYNC_BARRIER_TIMEOUT: Duration = Duration::from_millis(500);
const WAYLAND_IO_TIMEOUT: Duration = Duration::from_secs(2);
/// Upper bound for `disable()`/drop to wait for the subscriber thread before detaching it.
const WATCHER_STOP_TIMEOUT: Duration = Duration::from_millis(1500);
const OFFER_RECEIVE_TIMEOUT_MS: u64 = 1000;
const MAX_CLIPBOARD_BYTES: usize = 64 * 1024;

// Wayland protocol object IDs allocated by our lightweight client.
const WL_DISPLAY_ID: u32 = 1;
const WL_REGISTRY_ID: u32 = 2;
const INITIAL_REG_SYNC_ID: u32 = 3;
const WL_SEAT_ID: u32 = 4;
const DATA_CONTROL_MGR_ID: u32 = 5;
const DATA_CONTROL_DEV_ID: u32 = 6;
const INITIAL_DEV_SYNC_ID: u32 = 7;
const FIRST_DYNAMIC_ID: u32 = 8;

/// Atomic clipboard snapshot captured directly from Wayland `zwlr_data_control_device_v1::selection`
/// (or `ext_data_control_device_v1::selection`).
/// Freshness is established strictly by Wayland FIFO `wl_display::sync` sequence ordering (`seq`),
/// never by local read timestamps.
#[derive(Debug, Clone, Default)]
pub struct ClipboardEvent {
    pub epoch: u64,
    pub seq: u64,
    pub text: String,
}

/// Identity `(epoch, seq)` of the newest post-handshake text clipboard offer observed on Wayland
/// (even while capture is disarmed; `selection(NULL)` and non-text offers do not update this stamp).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TextOfferStamp {
    pub epoch: u64,
    pub seq: u64,
}

#[derive(Debug, Clone, Default)]
struct WatcherState {
    epoch: u64,
    ready: bool,
    event: ClipboardEvent,
}

type SyncReply = oneshot::Sender<Option<(u64, u64)>>;

struct ArmDrainRequest {
    expected_epoch: u64,
    arm_id: u64,
    reply: oneshot::Sender<Option<u64>>,
}

#[derive(Debug, Default)]
struct CaptureGate {
    /// Sequence number of the last Wayland `selection` event processed by the subscriber thread.
    assigned_seq: u64,
    /// Current Wayland session epoch.
    epoch: u64,
    /// When `Some((arm_id, epoch, min_seq))`, `offer.receive` is allowed ONLY for selections in
    /// `epoch` whose assigned `seq > min_seq` AND whose wire message became readable AFTER
    /// `arm_id` was armed.
    armed: Option<(u64, u64, u64)>,
}

struct WatcherControl {
    stop: Arc<AtomicBool>,
    /// Shared with the subscriber thread so the write end stays open exactly until both this
    /// handle and a possibly detached thread are gone (no leak, no POLLHUP spin meanwhile).
    wake_write: Arc<OwnedFd>,
    sync_queue: Arc<StdMutex<Vec<SyncReply>>>,
    arm_queue: Arc<StdMutex<Vec<ArmDrainRequest>>>,
    thread: Option<std::thread::JoinHandle<()>>,
    /// Disconnects (or receives) when the subscriber thread exits.
    done_rx: std::sync::mpsc::Receiver<()>,
}

impl WatcherControl {
    fn wake(&self) {
        let byte: u8 = 1;
        let _ = unsafe {
            libc::write(
                self.wake_write.as_raw_fd(),
                (&byte as *const u8).cast::<libc::c_void>(),
                1,
            )
        };
    }

    fn request_sync(&self) -> oneshot::Receiver<Option<(u64, u64)>> {
        let (tx, rx) = oneshot::channel();
        {
            let mut q = self.sync_queue.lock().unwrap_or_else(|e| e.into_inner());
            q.push(tx);
        }
        self.wake();
        rx
    }

    fn request_arm_drain(&self, expected_epoch: u64, arm_id: u64) -> oneshot::Receiver<Option<u64>> {
        let (tx, rx) = oneshot::channel();
        {
            let mut q = self.arm_queue.lock().unwrap_or_else(|e| e.into_inner());
            q.push(ArmDrainRequest {
                expected_epoch,
                arm_id,
                reply: tx,
            });
        }
        self.wake();
        rx
    }
}

impl Drop for WatcherControl {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        self.wake();
        let Some(handle) = self.thread.take() else {
            return;
        };
        match self.done_rx.recv_timeout(WATCHER_STOP_TIMEOUT) {
            Ok(()) | Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                let _ = handle.join();
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                // Never block reload/shutdown on a hung compositor. The detached thread exits on
                // its own once a socket timeout fires and it observes `stop`, releasing its share
                // of the wake pipe write end.
                warn!("Wayland clipboard subscriber did not stop in time; detaching thread");
            }
        }
    }
}

/// RAII guard for a dispatch-gated capture window armed via
/// `ClipboardWatcher::arm_capture_at_dispatch`. Only `selection` events whose wire bytes became
/// readable AFTER arming (excluding both pre-barrier events and any offer processed between
/// `wl_callback::done` and dispatch, as well as partial messages started while disarmed) trigger
/// `offer.receive`; dropping this guard immediately disarms capture.
pub struct CaptureArmGuard {
    gate: Arc<StdMutex<CaptureGate>>,
    active_arm_id: Arc<AtomicU64>,
    arm_id: u64,
}

impl Drop for CaptureArmGuard {
    fn drop(&mut self) {
        let _ = self.active_arm_id.compare_exchange(
            self.arm_id,
            0,
            Ordering::SeqCst,
            Ordering::SeqCst,
        );
        let mut g = self.gate.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((id, _, _)) = g.armed
            && id == self.arm_id
        {
            g.armed = None;
        }
    }
}

/// Native Wayland `zwlr_data_control_manager_v1` / `ext_data_control_manager_v1` clipboard
/// subscriber.
///
/// Compared to spawning `wl-paste --watch`:
/// - Zero child processes (no `fork+exec` latency, no orphan processes on `SIGKILL`).
/// - Never calls `offer.receive` outside a dispatch-gated capture window, preserving one-shot
///   clipboards (`wl-copy --paste-once`) and rejecting pre-barrier offers, offers already buffered
///   in the kernel Wayland socket at dispatch time, and partial/split messages started while disarmed.
/// - Exact FIFO ordering via `wl_display::sync` barriers plus subscriber-side non-blocking socket
///   draining (`MSG_DONTWAIT`) before arming `CaptureGate`.
#[derive(Clone)]
pub struct ClipboardWatcher {
    tx: Arc<watch::Sender<WatcherState>>,
    rx: watch::Receiver<WatcherState>,
    /// Atomic sequence / epoch / arm-window gate shared with the Wayland subscriber thread.
    gate: Arc<StdMutex<CaptureGate>>,
    /// Newest post-handshake text selection offer `(epoch, seq)` so timeout-recovery guards apply
    /// the exact same dispatch sequence boundary as `wait_for_fresh_event`.
    latest_text_offer: Arc<StdMutex<Option<TextOfferStamp>>>,
    active_arm_id: Arc<AtomicU64>,
    next_arm_id: Arc<AtomicU64>,
    control: Arc<Mutex<Option<WatcherControl>>>,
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
            gate: Arc::new(StdMutex::new(CaptureGate::default())),
            latest_text_offer: Arc::new(StdMutex::new(None)),
            active_arm_id: Arc::new(AtomicU64::new(0)),
            next_arm_id: Arc::new(AtomicU64::new(0)),
            control: Arc::new(Mutex::new(None)),
        }
    }

    /// Wake the local Wayland subscriber thread to drain ALL events already readable in the kernel
    /// Wayland socket buffer (non-blocking `MSG_DONTWAIT`, zero compositor roundtrip) while still
    /// disarmed, destroy any buffered pre-dispatch offers without calling `offer.receive`, and
    /// ONLY THEN arm `offer.receive` and return the post-drain `seq_before_dispatch`.
    ///
    /// Returns `None` if the subscriber is not running, reconnected (`epoch != expected_epoch`),
    /// or failed to respond within `max_wait`.
    pub async fn arm_capture_at_dispatch(
        &self,
        expected_epoch: u64,
        max_wait: Duration,
    ) -> Option<(CaptureArmGuard, u64)> {
        let arm_id = self.next_arm_id.fetch_add(1, Ordering::SeqCst) + 1;
        self.active_arm_id.store(arm_id, Ordering::SeqCst);
        let guard = CaptureArmGuard {
            gate: self.gate.clone(),
            active_arm_id: self.active_arm_id.clone(),
            arm_id,
        };
        let rx = {
            let ctrl_guard = self.control.lock().await;
            let ctrl = ctrl_guard.as_ref()?;
            ctrl.request_arm_drain(expected_epoch, arm_id)
        };
        let seq_before_dispatch = timeout(max_wait, rx).await.ok()?.ok()??;
        Some((guard, seq_before_dispatch))
    }

    /// Synchronously advance the armed capture window's minimum sequence boundary to the latest
    /// `assigned_seq` already observed by the Wayland subscriber thread (zero `.await`, zero
    /// compositor roundtrip).
    ///
    /// Called right after the final post-arm focus verification and immediately before
    /// `sendshortcut`, so any unrelated selection that arrived during that focus check is excluded
    /// from `wait_for_fresh_event`. Returns `None` if the subscriber reconnected or the arm was
    /// superseded.
    pub fn advance_arm_min_seq(&self, guard: &CaptureArmGuard) -> Option<u64> {
        let mut g = self.gate.lock().unwrap_or_else(|e| e.into_inner());
        let (armed_id, armed_epoch, min_seq) = g.armed?;
        if armed_id != guard.arm_id || armed_epoch != g.epoch {
            return None;
        }
        let next_seq = g.assigned_seq.max(min_seq);
        g.armed = Some((armed_id, armed_epoch, next_seq));
        Some(next_seq)
    }

    /// Start the native Wayland clipboard subscriber and wait briefly for its initial
    /// `wl_display::sync` handshake to complete.
    pub async fn enable(&self) {
        let mut guard = self.control.lock().await;
        if guard.is_some() {
            return;
        }

        let mut pipe_fds = [0i32; 2];
        let rc = unsafe { libc::pipe2(pipe_fds.as_mut_ptr(), libc::O_CLOEXEC | libc::O_NONBLOCK) };
        if rc != 0 {
            warn!(
                error = %std::io::Error::last_os_error(),
                "failed to create clipboard watcher wake pipe"
            );
            return;
        }
        let wake_read_fd = pipe_fds[0];
        // SAFETY: `pipe2` just returned this descriptor and nothing else owns it.
        let wake_write = Arc::new(unsafe { OwnedFd::from_raw_fd(pipe_fds[1]) });
        let wake_write_bg = wake_write.clone();

        let stop = Arc::new(AtomicBool::new(false));
        let sync_queue: Arc<StdMutex<Vec<SyncReply>>> = Arc::new(StdMutex::new(Vec::new()));
        let arm_queue: Arc<StdMutex<Vec<ArmDrainRequest>>> = Arc::new(StdMutex::new(Vec::new()));

        let state_tx = self.tx.clone();
        let gate = self.gate.clone();
        let latest_text_offer = self.latest_text_offer.clone();
        let active_arm_id = self.active_arm_id.clone();
        let stop_bg = stop.clone();
        let sync_queue_bg = sync_queue.clone();
        let arm_queue_bg = arm_queue.clone();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();

        let thread = match std::thread::Builder::new()
            .name("poe-wl-clipboard".into())
            .spawn(move || {
                let _done = done_tx;
                let _wake_write = wake_write_bg;
                run_wayland_watcher_loop(
                    wake_read_fd,
                    stop_bg,
                    sync_queue_bg,
                    arm_queue_bg,
                    state_tx,
                    gate,
                    latest_text_offer,
                    active_arm_id,
                );
                unsafe {
                    libc::close(wake_read_fd);
                }
            }) {
            Ok(h) => h,
            Err(e) => {
                unsafe {
                    libc::close(wake_read_fd);
                }
                warn!(error = %e, "failed to spawn Wayland clipboard watcher thread");
                return;
            }
        };

        *guard = Some(WatcherControl {
            stop,
            wake_write,
            sync_queue,
            arm_queue,
            thread: Some(thread),
            done_rx,
        });
        drop(guard);

        let mut rx = self.rx.clone();
        let _ = timeout(Duration::from_millis(500), async move {
            while !rx.borrow().ready {
                if rx.changed().await.is_err() {
                    break;
                }
            }
        })
        .await;
    }

    /// Stop the native Wayland clipboard subscriber cleanly.
    pub async fn disable(&self) {
        let existing = { self.control.lock().await.take() };
        if let Some(ctrl) = existing {
            let _ = tokio::task::spawn_blocking(move || drop(ctrl)).await;
        }
        self.tx.send_modify(|s| s.ready = false);
    }

    pub fn current_seq(&self) -> u64 {
        self.gate.lock().unwrap_or_else(|e| e.into_inner()).assigned_seq
    }

    /// Stamp `(epoch, seq)` of the newest post-handshake text selection offer.
    pub fn latest_text_offer(&self) -> Option<TextOfferStamp> {
        *self
            .latest_text_offer
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    /// Returns `Some((epoch, seq))` only when the subscriber is connected and past its initial
    /// Wayland `sync` handshake. Uses `gate.assigned_seq` so even an in-flight newer `selection`
    /// whose pipe is still transferring immediately invalidates an older checkpoint.
    pub fn ready_checkpoint(&self) -> Option<(u64, u64)> {
        let s = self.rx.borrow();
        if s.ready {
            let g = self.gate.lock().unwrap_or_else(|e| e.into_inner());
            if g.epoch == s.epoch {
                return Some((s.epoch, g.assigned_seq));
            }
        }
        None
    }

    /// Perform an unarmed Wayland `wl_display::sync` roundtrip on the subscriber socket and return
    /// `(epoch, seq)` strictly AFTER the compositor has flushed all prior `selection` events.
    pub async fn sync_checkpoint(&self) -> Option<(u64, u64)> {
        self.sync_checkpoint_within(SYNC_BARRIER_TIMEOUT).await
    }

    /// Like `sync_checkpoint`, bounded by `max_wait`.
    pub async fn sync_checkpoint_within(&self, max_wait: Duration) -> Option<(u64, u64)> {
        let rx = {
            let guard = self.control.lock().await;
            let ctrl = guard.as_ref()?;
            ctrl.request_sync()
        };
        timeout(max_wait, rx).await.ok()?.ok()?
    }

    /// Wait for a genuine post-dispatch `selection` event with text in the SAME `expected_epoch`.
    /// Events without text (cleared selection, non-text offers) are skipped so a following text
    /// offer within `max_wait` is still captured.
    /// Immediately returns `None` if the subscriber disconnects/restarts or becomes unready.
    pub async fn wait_for_fresh_event(
        &self,
        expected_epoch: u64,
        since_seq: u64,
        max_wait: Duration,
    ) -> Option<ClipboardEvent> {
        let mut rx = self.rx.clone();
        {
            let cur = rx.borrow_and_update().clone();
            let latest = self.gate.lock().unwrap_or_else(|e| e.into_inner()).assigned_seq;
            match classify_wait_state(&cur, expected_epoch, since_seq, latest) {
                WaitStep::Abort => return None,
                WaitStep::Accept => return Some(cur.event),
                WaitStep::Skip => {}
            }
        }
        let fut = async {
            loop {
                if rx.changed().await.is_err() {
                    return None;
                }
                let cur = rx.borrow().clone();
                let latest = self.gate.lock().unwrap_or_else(|e| e.into_inner()).assigned_seq;
                match classify_wait_state(&cur, expected_epoch, since_seq, latest) {
                    WaitStep::Abort => return None,
                    WaitStep::Accept => return Some(cur.event),
                    WaitStep::Skip => {}
                }
            }
        };
        timeout(max_wait, fut).await.ok().flatten()
    }
}

#[derive(Debug, PartialEq, Eq)]
enum WaitStep {
    Abort,
    Accept,
    Skip,
}

/// `latest_assigned` is the newest selection number already handed out: when it is ahead of the
/// published event, a fresher payload is still being read, so the published one is stale and the
/// wait continues (within the caller's timeout) instead of returning it.
fn classify_wait_state(
    cur: &WatcherState,
    expected_epoch: u64,
    since_seq: u64,
    latest_assigned: u64,
) -> WaitStep {
    if !cur.ready || cur.epoch != expected_epoch {
        return WaitStep::Abort;
    }
    if cur.event.seq > since_seq
        && cur.event.seq == latest_assigned
        && cur.event.epoch == expected_epoch
        && !cur.event.text.trim().is_empty()
    {
        WaitStep::Accept
    } else {
        WaitStep::Skip
    }
}

#[allow(clippy::too_many_arguments)]
fn run_wayland_watcher_loop(
    wake_read_fd: RawFd,
    stop: Arc<AtomicBool>,
    sync_queue: Arc<StdMutex<Vec<SyncReply>>>,
    arm_queue: Arc<StdMutex<Vec<ArmDrainRequest>>>,
    state_tx: Arc<watch::Sender<WatcherState>>,
    gate: Arc<StdMutex<CaptureGate>>,
    latest_text_offer: Arc<StdMutex<Option<TextOfferStamp>>>,
    active_arm_id: Arc<AtomicU64>,
) {
    info!("starting native Wayland data-control clipboard subscriber (send_shortcut mode)");

    let mut last_epoch = None;
    while !stop.load(Ordering::SeqCst) {
        let epoch = {
            let mut g = gate.lock().unwrap_or_else(|e| e.into_inner());
            g.epoch = g.epoch.saturating_add(1);
            g.armed = None;
            g.epoch
        };
        last_epoch = Some(epoch);
        state_tx.send_modify(|s| {
            s.epoch = epoch;
            s.ready = false;
        });

        match run_wayland_session(
            epoch,
            wake_read_fd,
            &stop,
            &sync_queue,
            &arm_queue,
            &state_tx,
            &gate,
            &latest_text_offer,
            &active_arm_id,
        ) {
            Ok(()) => break,
            Err(e) => {
                // Fail any pending sync_checkpoint / arm_drain callers immediately on disconnect.
                drain_sync_queue_as_none(&sync_queue);
                drain_arm_queue_as_none(&arm_queue);
                mark_unready_if_current(&state_tx, epoch);
                if stop.load(Ordering::SeqCst) {
                    break;
                }
                warn!(epoch, error = %e, "Wayland clipboard subscriber disconnected; retrying in 1s");
                let mut pfd = libc::pollfd {
                    fd: wake_read_fd,
                    events: libc::POLLIN,
                    revents: 0,
                };
                let _ = unsafe { libc::poll(&mut pfd, 1, 1000) };
                drain_wake_pipe(wake_read_fd);
            }
        }
    }

    drain_sync_queue_as_none(&sync_queue);
    drain_arm_queue_as_none(&arm_queue);
    if let Some(epoch) = last_epoch {
        mark_unready_if_current(&state_tx, epoch);
    }
    info!("stopped native Wayland clipboard subscriber");
}

/// A detached subscriber that finishes late must not clear the readiness of a newer one.
fn mark_unready_if_current(state_tx: &watch::Sender<WatcherState>, epoch: u64) {
    state_tx.send_if_modified(|s| {
        if s.epoch == epoch && s.ready {
            s.ready = false;
            true
        } else {
            false
        }
    });
}

#[allow(clippy::too_many_arguments)]
fn run_wayland_session(
    epoch: u64,
    wake_read_fd: RawFd,
    stop: &Arc<AtomicBool>,
    sync_queue: &Arc<StdMutex<Vec<SyncReply>>>,
    arm_queue: &Arc<StdMutex<Vec<ArmDrainRequest>>>,
    state_tx: &Arc<watch::Sender<WatcherState>>,
    gate: &Arc<StdMutex<CaptureGate>>,
    latest_text_offer: &Arc<StdMutex<Option<TextOfferStamp>>>,
    active_arm_id: &Arc<AtomicU64>,
) -> Result<()> {
    let sock_path = resolve_wayland_socket_path()?;
    run_wayland_session_at(
        &sock_path,
        WAYLAND_IO_TIMEOUT,
        SYNC_BARRIER_TIMEOUT,
        epoch,
        wake_read_fd,
        stop,
        sync_queue,
        arm_queue,
        state_tx,
        gate,
        latest_text_offer,
        active_arm_id,
    )
}

#[allow(clippy::too_many_arguments)]
fn run_wayland_session_at(
    sock_path: &Path,
    dev_sync_timeout: Duration,
    sync_reply_timeout: Duration,
    epoch: u64,
    wake_read_fd: RawFd,
    stop: &Arc<AtomicBool>,
    sync_queue: &Arc<StdMutex<Vec<SyncReply>>>,
    arm_queue: &Arc<StdMutex<Vec<ArmDrainRequest>>>,
    state_tx: &Arc<watch::Sender<WatcherState>>,
    gate: &Arc<StdMutex<CaptureGate>>,
    latest_text_offer: &Arc<StdMutex<Option<TextOfferStamp>>>,
    active_arm_id: &Arc<AtomicU64>,
) -> Result<()> {
    let mut stream = connect_unix_with_deadline(sock_path, wake_read_fd, stop, WAYLAND_IO_TIMEOUT)
        .with_context(|| format!("failed to connect to Wayland socket {}", sock_path.display()))?;
    // A hung compositor must surface as an error (and a reconnect that re-checks `stop`) instead
    // of blocking this thread forever inside `recv`/`write_all`.
    stream.set_read_timeout(Some(WAYLAND_IO_TIMEOUT))?;
    stream.set_write_timeout(Some(WAYLAND_IO_TIMEOUT))?;
    let sock_fd = stream.as_raw_fd();

    // 1. Request global registry and perform initial roundtrip to discover seat & data-control manager.
    write_wl_msg(&mut stream, WL_DISPLAY_ID, 1, &WL_REGISTRY_ID.to_ne_bytes())?; // get_registry
    write_wl_msg(
        &mut stream,
        WL_DISPLAY_ID,
        0,
        &INITIAL_REG_SYNC_ID.to_ne_bytes(),
    )?; // sync

    let mut read_buf: Vec<u8> = Vec::with_capacity(4096);
    let mut seat_global: Option<(u32, u32)> = None;
    let mut dc_global: Option<(u32, u32, String)> = None;
    let mut reg_done = false;

    while !reg_done {
        if stop.load(Ordering::SeqCst) {
            return Ok(());
        }
        let (sock_readable, wake_ready) = poll_readable_pair(sock_fd, wake_read_fd, 2000)?;
        if wake_ready {
            // Queued sync requests are picked up at the top of the main event loop.
            drain_wake_pipe(wake_read_fd);
        }
        if stop.load(Ordering::SeqCst) {
            return Ok(());
        }
        if !sock_readable {
            continue;
        }
        recv_into_buf(sock_fd, &mut read_buf)?;
        while let Some((obj_id, opcode, payload)) = next_wl_msg(&mut read_buf) {
            if obj_id == WL_DISPLAY_ID && opcode == 0 {
                bail!("Wayland protocol error during registry sync");
            }
            if obj_id == WL_REGISTRY_ID && opcode == 0 {
                if let Some((name, iface, ver)) = parse_registry_global(&payload) {
                    if iface == "wl_seat" && seat_global.is_none() {
                        seat_global = Some((name, ver.min(1)));
                    } else if iface == "zwlr_data_control_manager_v1" {
                        dc_global = Some((name, ver.min(1), iface));
                    } else if iface == "ext_data_control_manager_v1" && dc_global.is_none() {
                        dc_global = Some((name, ver.min(1), iface));
                    }
                }
            } else if obj_id == INITIAL_REG_SYNC_ID && opcode == 0 {
                reg_done = true;
            }
        }
    }

    let (seat_name, seat_ver) = seat_global.context("compositor did not advertise wl_seat")?;
    let (dc_name, dc_ver, dc_iface) = dc_global.context(
        "compositor advertised neither zwlr_data_control_manager_v1 nor ext_data_control_manager_v1",
    )?;

    // 2. Bind wl_seat + data-control manager, create data device, and issue startup sync barrier.
    send_registry_bind(&mut stream, seat_name, "wl_seat", seat_ver, WL_SEAT_ID)?;
    send_registry_bind(&mut stream, dc_name, &dc_iface, dc_ver, DATA_CONTROL_MGR_ID)?;
    // get_data_device (opcode 1 on both zwlr_data_control_manager_v1 and ext_data_control_manager_v1)
    let mut dev_args = Vec::with_capacity(8);
    dev_args.extend_from_slice(&DATA_CONTROL_DEV_ID.to_ne_bytes());
    dev_args.extend_from_slice(&WL_SEAT_ID.to_ne_bytes());
    write_wl_msg(&mut stream, DATA_CONTROL_MGR_ID, 1, &dev_args)?;
    write_wl_msg(
        &mut stream,
        WL_DISPLAY_ID,
        0,
        &INITIAL_DEV_SYNC_ID.to_ne_bytes(),
    )?;

    let mut offers: HashMap<u32, Vec<String>> = HashMap::new();
    let mut pending_syncs: HashMap<u32, (SyncReply, Instant)> = HashMap::new();
    let mut free_client_ids: Vec<u32> = Vec::new();
    let mut next_cb_id: u32 = FIRST_DYNAMIC_ID;
    let mut ready = false;
    // Tracks the active `arm_id` at the moment the FIRST bytes of an incomplete/split wire
    // message became readable, so a message already partially buffered before
    // `arm_capture_at_dispatch` can NEVER pass as a post-dispatch selection.
    let mut has_partial = false;
    let mut partial_origin_arm_id: Option<u64> = None;
    let dev_sync_deadline = Instant::now() + dev_sync_timeout;

    loop {
        if stop.load(Ordering::SeqCst) {
            let _ = write_wl_msg(&mut stream, DATA_CONTROL_DEV_ID, 1, &[]); // destroy
            return Ok(());
        }

        // Flush any sync_checkpoint AND arm-drain requests queued while ready.
        if ready {
            let queued_sync: Vec<SyncReply> = {
                let mut q = sync_queue.lock().unwrap_or_else(|e| e.into_inner());
                std::mem::take(&mut *q)
            };
            let reply_deadline = Instant::now() + sync_reply_timeout;
            for reply_tx in queued_sync {
                let cb_id = free_client_ids.pop().unwrap_or_else(|| {
                    let id = next_cb_id;
                    next_cb_id = next_cb_id.saturating_add(1);
                    id
                });
                write_wl_msg(&mut stream, WL_DISPLAY_ID, 0, &cb_id.to_ne_bytes())?;
                pending_syncs.insert(cb_id, (reply_tx, reply_deadline));
            }

            let queued_arms: Vec<ArmDrainRequest> = {
                let mut q = arm_queue.lock().unwrap_or_else(|e| e.into_inner());
                std::mem::take(&mut *q)
            };
            for req in queued_arms {
                if req.expected_epoch != epoch
                    || active_arm_id.load(Ordering::SeqCst) != req.arm_id
                {
                    let _ = req.reply.send(None);
                    continue;
                }
                let seq_opt = arm_after_draining_socket(
                    sock_fd,
                    &mut stream,
                    &mut read_buf,
                    &mut offers,
                    &mut pending_syncs,
                    &mut free_client_ids,
                    &mut ready,
                    &mut has_partial,
                    &mut partial_origin_arm_id,
                    epoch,
                    req.arm_id,
                    &dc_iface,
                    stop,
                    state_tx,
                    gate,
                    latest_text_offer,
                    active_arm_id,
                )?;
                let _ = req.reply.send(seq_opt);
                if stop.load(Ordering::SeqCst)
                    || gate.lock().unwrap_or_else(|e| e.into_inner()).epoch != epoch
                {
                    return Ok(());
                }
            }
        }

        // Bound waiting for BOTH the initial data-control `wl_callback::done` AND any pending
        // post-handshake `sync_checkpoint` callbacks: if the compositor stops answering callbacks,
        // terminate this session so `run_wayland_watcher_loop` marks `ready = false` and reconnects.
        let earliest_deadline = (!ready)
            .then_some(dev_sync_deadline)
            .into_iter()
            .chain(pending_syncs.values().map(|(_, dl)| *dl))
            .min();
        let poll_timeout_ms = match earliest_deadline {
            None => -1,
            Some(dl) => {
                let Some(rem) = dl.checked_duration_since(Instant::now()) else {
                    bail!("Wayland sync callback timed out");
                };
                rem.as_millis().clamp(1, i32::MAX as u128) as i32
            }
        };

        let (wl_ready, wake_ready) = poll_readable_pair(sock_fd, wake_read_fd, poll_timeout_ms)?;
        if wake_ready {
            drain_wake_pipe(wake_read_fd);
        }
        if stop.load(Ordering::SeqCst) {
            let _ = write_wl_msg(&mut stream, DATA_CONTROL_DEV_ID, 1, &[]);
            return Ok(());
        }
        if !wl_ready {
            let now = Instant::now();
            if (!ready && now >= dev_sync_deadline)
                || pending_syncs.values().any(|(_, dl)| now >= *dl)
            {
                bail!("Wayland sync callback timed out");
            }
            continue;
        }

        // Snapshot which `arm_id` (if any) was active BEFORE reading bytes that are ALREADY
        // readable on the Wayland socket.
        let readable_arm_id = gate
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .armed
            .filter(|&(_, ep, _)| ep == epoch)
            .map(|(id, _, _)| id);
        recv_into_buf(sock_fd, &mut read_buf)?;
        // A detached (timed-out) subscriber must never publish over a newer one.
        if stop.load(Ordering::SeqCst)
            || gate.lock().unwrap_or_else(|e| e.into_inner()).epoch != epoch
        {
            return Ok(());
        }
        process_buffered_wayland_messages(
            sock_fd,
            &mut stream,
            &mut read_buf,
            &mut offers,
            &mut pending_syncs,
            &mut free_client_ids,
            &mut ready,
            &mut has_partial,
            &mut partial_origin_arm_id,
            readable_arm_id,
            epoch,
            &dc_iface,
            state_tx,
            gate,
            latest_text_offer,
        )?;
    }
}

/// Clear any prior armed window, then repeatedly drain EVERY byte already sitting in the kernel
/// Wayland socket receive buffer (`MSG_DONTWAIT`, zero compositor roundtrip) and process all
/// complete pre-arm messages unarmed until a fresh `recv(MSG_DONTWAIT)` immediately returns
/// `WouldBlock` with 0 bytes read. Only then open `g.armed` and return `Some(seq_before_dispatch)`.
///
/// Returns `Ok(None)` without arming if the drain cap/round/time budget is exhausted or the arm
/// request is superseded/stopped.
#[allow(clippy::too_many_arguments)]
fn arm_after_draining_socket(
    sock_fd: RawFd,
    stream: &mut UnixStream,
    read_buf: &mut Vec<u8>,
    offers: &mut HashMap<u32, Vec<String>>,
    pending_syncs: &mut HashMap<u32, (SyncReply, Instant)>,
    free_client_ids: &mut Vec<u32>,
    ready: &mut bool,
    has_partial: &mut bool,
    partial_origin_arm_id: &mut Option<u64>,
    epoch: u64,
    arm_id: u64,
    dc_iface: &str,
    stop: &AtomicBool,
    state_tx: &Arc<watch::Sender<WatcherState>>,
    gate: &Arc<StdMutex<CaptureGate>>,
    latest_text_offer: &Arc<StdMutex<Option<TextOfferStamp>>>,
    active_arm_id: &AtomicU64,
) -> Result<Option<u64>> {
    const MAX_ARM_DRAIN_ROUNDS: usize = 16;
    const MAX_ARM_DRAIN_DURATION: Duration = Duration::from_millis(40);
    gate.lock().unwrap_or_else(|e| e.into_inner()).armed = None;
    let drain_deadline = Instant::now() + MAX_ARM_DRAIN_DURATION;

    for _round in 0..MAX_ARM_DRAIN_ROUNDS {
        if Instant::now() >= drain_deadline {
            return Ok(None);
        }
        let outcome = drain_socket_nonblocking(sock_fd, read_buf)?;
        if stop.load(Ordering::SeqCst)
            || gate.lock().unwrap_or_else(|e| e.into_inner()).epoch != epoch
        {
            return Ok(None);
        }
        if outcome.hit_cap {
            process_buffered_wayland_messages(
                sock_fd,
                stream,
                read_buf,
                offers,
                pending_syncs,
                free_client_ids,
                ready,
                has_partial,
                partial_origin_arm_id,
                None,
                epoch,
                dc_iface,
                state_tx,
                gate,
                latest_text_offer,
            )?;
            return Ok(None);
        }
        if outcome.read_any {
            process_buffered_wayland_messages(
                sock_fd,
                stream,
                read_buf,
                offers,
                pending_syncs,
                free_client_ids,
                ready,
                has_partial,
                partial_origin_arm_id,
                None,
                epoch,
                dc_iface,
                state_tx,
                gate,
                latest_text_offer,
            )?;
            continue;
        }
        if !read_buf.is_empty() {
            let before_len = read_buf.len();
            process_buffered_wayland_messages(
                sock_fd,
                stream,
                read_buf,
                offers,
                pending_syncs,
                free_client_ids,
                ready,
                has_partial,
                partial_origin_arm_id,
                None,
                epoch,
                dc_iface,
                state_tx,
                gate,
                latest_text_offer,
            )?;
            if read_buf.len() < before_len {
                continue;
            }
        }
        let mut g = gate.lock().unwrap_or_else(|e| e.into_inner());
        if g.epoch == epoch && active_arm_id.load(Ordering::SeqCst) == arm_id {
            let seq_before_dispatch = g.assigned_seq;
            g.armed = Some((arm_id, epoch, seq_before_dispatch));
            return Ok(Some(seq_before_dispatch));
        }
        return Ok(None);
    }
    Ok(None)
}

#[allow(clippy::too_many_arguments)]
fn process_buffered_wayland_messages(
    sock_fd: RawFd,
    stream: &mut UnixStream,
    read_buf: &mut Vec<u8>,
    offers: &mut HashMap<u32, Vec<String>>,
    pending_syncs: &mut HashMap<u32, (SyncReply, Instant)>,
    free_client_ids: &mut Vec<u32>,
    ready: &mut bool,
    has_partial: &mut bool,
    partial_origin_arm_id: &mut Option<u64>,
    readable_arm_id: Option<u64>,
    epoch: u64,
    dc_iface: &str,
    state_tx: &Arc<watch::Sender<WatcherState>>,
    gate: &Arc<StdMutex<CaptureGate>>,
    latest_text_offer: &Arc<StdMutex<Option<TextOfferStamp>>>,
) -> Result<()> {
    while let Some((obj_id, opcode, payload)) = next_wl_msg(read_buf) {
        let msg_arm_id = if *has_partial {
            *has_partial = false;
            partial_origin_arm_id.take()
        } else {
            readable_arm_id
        };
        if obj_id == WL_DISPLAY_ID && opcode == 0 {
            let err_msg = parse_display_error(&payload);
            bail!("Wayland display error: {err_msg}");
        }
        if obj_id == WL_DISPLAY_ID && opcode == 1 {
            // wl_display::delete_id — recycle freed client object IDs per libwayland rules.
            if let Some(freed) = read_u32(&payload, 0)
                && freed >= FIRST_DYNAMIC_ID
            {
                free_client_ids.push(freed);
            }
            continue;
        }
        if obj_id == INITIAL_DEV_SYNC_ID && opcode == 0 {
            *ready = true;
            state_tx.send_modify(|s| {
                s.epoch = epoch;
                s.ready = true;
            });
            debug!(epoch, iface = %dc_iface, "Wayland clipboard subscriber ready");
            continue;
        }
        if opcode == 0
            && let Some((reply_tx, _deadline)) = pending_syncs.remove(&obj_id)
        {
            let seq_at_done = gate.lock().unwrap_or_else(|e| e.into_inner()).assigned_seq;
            let _ = reply_tx.send(Some((epoch, seq_at_done)));
            continue;
        }
        if obj_id == DATA_CONTROL_DEV_ID {
            match opcode {
                0 => {
                    // data_offer(new_id)
                    if let Some(offer_id) = read_u32(&payload, 0) {
                        offers.insert(offer_id, Vec::new());
                    }
                }
                1 => {
                    // selection(offer_id)
                    let offer_id = read_u32(&payload, 0).unwrap_or(0);
                    let mimes = if offer_id != 0 {
                        offers.remove(&offer_id).unwrap_or_default()
                    } else {
                        Vec::new()
                    };

                    if !*ready {
                        // Startup pre-existing selection: destroy offer without calling
                        // `receive` so one-shot clipboards are never consumed.
                        if offer_id != 0 {
                            let _ = write_wl_msg(stream, offer_id, 1, &[]);
                        }
                        debug!(epoch, offer_id, "discarded initial Wayland selection offer");
                        continue;
                    }

                    // Atomically advance `assigned_seq` and verify BOTH sequence ordering AND
                    // that this selection message became readable strictly after the current
                    // `arm_capture_at_dispatch` window opened (never pre-dispatch or split).
                    let (this_seq, is_armed_for_selection) = {
                        let mut g = gate.lock().unwrap_or_else(|e| e.into_inner());
                        g.assigned_seq = g.assigned_seq.saturating_add(1);
                        let seq = g.assigned_seq;
                        let armed = match g.armed {
                            Some((id, ep, min_seq)) => {
                                ep == epoch && seq > min_seq && msg_arm_id == Some(id)
                            }
                            None => false,
                        };
                        (seq, armed)
                    };

                    if offer_id == 0 {
                        state_tx.send_modify(|s| {
                            s.epoch = epoch;
                            s.ready = true;
                            s.event = ClipboardEvent {
                                epoch,
                                seq: this_seq,
                                text: String::new(),
                            };
                        });
                        continue;
                    }

                    // Record `(epoch, seq)` for every genuine non-null text selection offer
                    // (even while unarmed, e.g. manual Ctrl+C or delayed game Ctrl+C) so the
                    // daemon applies the exact same sequence boundary as capture.
                    let text_mime = select_best_text_mime(&mimes);
                    if text_mime.is_some() {
                        *latest_text_offer
                            .lock()
                            .unwrap_or_else(|e| e.into_inner()) = Some(TextOfferStamp {
                            epoch,
                            seq: this_seq,
                        });
                    }

                    // Outside an active post-dispatch capture window (or for any message that
                    // was already buffered / started before `arm_capture_at_dispatch`), track the
                    // sequence change but destroy the offer WITHOUT calling `receive` so one-shot
                    // clipboards (`wl-copy --paste-once`) are never consumed.
                    if !is_armed_for_selection {
                        let _ = write_wl_msg(stream, offer_id, 1, &[]);
                        state_tx.send_modify(|s| {
                            s.epoch = epoch;
                            s.ready = true;
                            s.event = ClipboardEvent {
                                epoch,
                                seq: this_seq,
                                text: String::new(),
                            };
                        });
                        debug!(
                            epoch,
                            seq = this_seq,
                            "observed selection change outside armed dispatch window; skipped receive"
                        );
                        continue;
                    }

                    if let Some(mime) = text_mime {
                        match new_offer_pipe() {
                            Ok((read_end, write_end)) => {
                                let send_res = send_offer_receive(
                                    sock_fd,
                                    offer_id,
                                    mime,
                                    write_end.as_raw_fd(),
                                );
                                drop(write_end);
                                let _ = write_wl_msg(stream, offer_id, 1, &[]); // destroy offer
                                if send_res.is_ok() {
                                    let st_tx = state_tx.clone();
                                    let gate_ref = gate.clone();
                                    // `read_end` is owned by the closure: it is closed when the
                                    // reader finishes, or when `spawn` fails and drops it.
                                    let spawned = std::thread::Builder::new()
                                        .name("poe-wl-offer-read".into())
                                        .spawn(move || {
                                            let text = read_fd_with_deadline(
                                                read_end.as_raw_fd(),
                                                Duration::from_millis(OFFER_RECEIVE_TIMEOUT_MS),
                                            );
                                            drop(read_end);
                                            if let Some(text) = text {
                                                let still_current = {
                                                    let g = gate_ref
                                                        .lock()
                                                        .unwrap_or_else(|e| e.into_inner());
                                                    g.epoch == epoch && g.assigned_seq == this_seq
                                                };
                                                if still_current {
                                                    // Re-checked inside the publication (the
                                                    // watch lock orders publishers): a reader
                                                    // that stalled after its pre-check must
                                                    // never replace an already published newer
                                                    // event.
                                                    st_tx.send_if_modified(|s| {
                                                        let g = gate_ref
                                                            .lock()
                                                            .unwrap_or_else(|e| e.into_inner());
                                                        let current = s.epoch == epoch
                                                            && s.event.seq < this_seq
                                                            && g.epoch == epoch
                                                            && g.assigned_seq == this_seq;
                                                        if current {
                                                            s.event = ClipboardEvent {
                                                                epoch,
                                                                seq: this_seq,
                                                                text,
                                                            };
                                                        }
                                                        current
                                                    });
                                                    debug!(
                                                        epoch,
                                                        seq = this_seq,
                                                        "Wayland selection payload captured"
                                                    );
                                                }
                                            }
                                        });
                                    if let Err(e) = spawned {
                                        warn!(error = %e, "failed to spawn clipboard payload reader");
                                    }
                                }
                            }
                            Err(e) => {
                                warn!(error = %e, "failed to create clipboard payload pipe");
                                let _ = write_wl_msg(stream, offer_id, 1, &[]);
                            }
                        }
                    } else {
                        // Non-text selection (e.g. image): destroy offer and advance seq.
                        let _ = write_wl_msg(stream, offer_id, 1, &[]);
                        state_tx.send_modify(|s| {
                            s.epoch = epoch;
                            s.ready = true;
                            s.event = ClipboardEvent {
                                epoch,
                                seq: this_seq,
                                text: String::new(),
                            };
                        });
                    }
                }
                2 => {
                    // finished
                    bail!("Wayland data-control device finished");
                }
                3 => {
                    // primary_selection(offer_id) — unused; destroy to avoid leaking offer IDs.
                    let offer_id = read_u32(&payload, 0).unwrap_or(0);
                    if offer_id != 0 {
                        offers.remove(&offer_id);
                        let _ = write_wl_msg(stream, offer_id, 1, &[]);
                    }
                }
                _ => {}
            }
            continue;
        }
        if opcode == 0
            && let Some(mime_list) = offers.get_mut(&obj_id)
        {
            let mut off = 0usize;
            if let Some(mime) = decode_wl_str(&payload, &mut off) {
                mime_list.push(mime);
            }
        }
    }
    if read_buf.is_empty() {
        *has_partial = false;
        *partial_origin_arm_id = None;
    } else if !*has_partial {
        *has_partial = true;
        *partial_origin_arm_id = readable_arm_id;
    }
    Ok(())
}

fn select_best_text_mime(mimes: &[String]) -> Option<&str> {
    const PREFERRED: &[&str] = &[
        "text/plain;charset=utf-8",
        "text/plain",
        "UTF8_STRING",
        "TEXT",
        "STRING",
    ];
    for &pref in PREFERRED {
        if let Some(found) = mimes.iter().find(|m| m.eq_ignore_ascii_case(pref)) {
            return Some(found.as_str());
        }
    }
    mimes
        .iter()
        .find(|m| m.to_ascii_lowercase().starts_with("text/plain;"))
        .map(String::as_str)
}

fn resolve_wayland_socket_path() -> Result<PathBuf> {
    let display = std::env::var("WAYLAND_DISPLAY").unwrap_or_else(|_| "wayland-0".to_string());
    let path = PathBuf::from(&display);
    if path.is_absolute() {
        return Ok(path);
    }
    let runtime_dir =
        std::env::var("XDG_RUNTIME_DIR").context("XDG_RUNTIME_DIR is not set for Wayland")?;
    Ok(PathBuf::from(runtime_dir).join(display))
}

fn encode_wl_str(buf: &mut Vec<u8>, s: &str) {
    let len_with_nul = (s.len() + 1) as u32;
    buf.extend_from_slice(&len_with_nul.to_ne_bytes());
    buf.extend_from_slice(s.as_bytes());
    buf.push(0);
    while !buf.len().is_multiple_of(4) {
        buf.push(0);
    }
}

fn decode_wl_str(payload: &[u8], offset: &mut usize) -> Option<String> {
    let len_with_nul = read_u32(payload, *offset)? as usize;
    *offset += 4;
    let padded = (len_with_nul + 3) & !3;
    if len_with_nul == 0 || *offset + padded > payload.len() {
        return None;
    }
    let slice = &payload[*offset..*offset + len_with_nul - 1];
    *offset += padded;
    Some(String::from_utf8_lossy(slice).into_owned())
}

fn read_u32(payload: &[u8], offset: usize) -> Option<u32> {
    let bytes: [u8; 4] = payload.get(offset..offset + 4)?.try_into().ok()?;
    Some(u32::from_ne_bytes(bytes))
}

fn build_wl_msg(obj_id: u32, opcode: u16, payload: &[u8]) -> Vec<u8> {
    let total = 8 + payload.len();
    let header_word = ((total as u32) << 16) | (opcode as u32);
    let mut out = Vec::with_capacity(total);
    out.extend_from_slice(&obj_id.to_ne_bytes());
    out.extend_from_slice(&header_word.to_ne_bytes());
    out.extend_from_slice(payload);
    out
}

fn write_wl_msg(stream: &mut UnixStream, obj_id: u32, opcode: u16, payload: &[u8]) -> Result<()> {
    let bytes = build_wl_msg(obj_id, opcode, payload);
    stream.write_all(&bytes)?;
    Ok(())
}

fn send_registry_bind(
    stream: &mut UnixStream,
    name: u32,
    iface: &str,
    version: u32,
    new_id: u32,
) -> Result<()> {
    let mut payload = Vec::new();
    payload.extend_from_slice(&name.to_ne_bytes());
    encode_wl_str(&mut payload, iface);
    payload.extend_from_slice(&version.to_ne_bytes());
    payload.extend_from_slice(&new_id.to_ne_bytes());
    write_wl_msg(stream, WL_REGISTRY_ID, 0, &payload)
}

fn send_offer_receive(sock_fd: RawFd, offer_id: u32, mime: &str, pass_fd: RawFd) -> Result<()> {
    let mut payload = Vec::new();
    encode_wl_str(&mut payload, mime);
    let msg_bytes = build_wl_msg(offer_id, 0, &payload);

    let mut iov = libc::iovec {
        iov_base: msg_bytes.as_ptr() as *mut libc::c_void,
        iov_len: msg_bytes.len(),
    };

    #[repr(C)]
    union CmsgSpace {
        buf: [u8; 64],
        _align: libc::cmsghdr,
    }
    let mut cmsg_space = CmsgSpace { buf: [0u8; 64] };
    let cmsg_len = unsafe { libc::CMSG_SPACE(std::mem::size_of::<RawFd>() as u32) as usize };

    let mut hdr: libc::msghdr = unsafe { std::mem::zeroed() };
    hdr.msg_iov = &mut iov;
    hdr.msg_iovlen = 1;
    hdr.msg_control = unsafe { cmsg_space.buf.as_mut_ptr().cast::<libc::c_void>() };
    hdr.msg_controllen = cmsg_len;

    unsafe {
        let cmsg = libc::CMSG_FIRSTHDR(&hdr);
        (*cmsg).cmsg_level = libc::SOL_SOCKET;
        (*cmsg).cmsg_type = libc::SCM_RIGHTS;
        (*cmsg).cmsg_len = libc::CMSG_LEN(std::mem::size_of::<RawFd>() as u32) as usize;
        std::ptr::copy_nonoverlapping(
            (&pass_fd as *const RawFd).cast::<u8>(),
            libc::CMSG_DATA(cmsg),
            std::mem::size_of::<RawFd>(),
        );
    }

    loop {
        let rc = unsafe { libc::sendmsg(sock_fd, &hdr, libc::MSG_NOSIGNAL) };
        if rc >= 0 {
            return Ok(());
        }
        let err = std::io::Error::last_os_error();
        if err.kind() == std::io::ErrorKind::Interrupted {
            continue;
        }
        return Err(err.into());
    }
}

/// Connect without ever blocking indefinitely: a hung compositor with a full accept backlog makes
/// a non-blocking AF_UNIX `connect` fail with `EAGAIN` (it cannot be polled for completion), so
/// retry until `deadline`, waking early on the stop pipe. Returns a blocking stream on success.
fn connect_unix_with_deadline(
    path: &std::path::Path,
    wake_fd: RawFd,
    stop: &AtomicBool,
    deadline: Duration,
) -> Result<UnixStream> {
    use std::os::unix::ffi::OsStrExt;

    let bytes = path.as_os_str().as_bytes();
    let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
    if bytes.len() >= addr.sun_path.len() {
        bail!("Wayland socket path too long");
    }
    addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
    for (dst, &src) in addr.sun_path.iter_mut().zip(bytes) {
        *dst = src as libc::c_char;
    }
    let addr_len = (std::mem::size_of::<libc::sa_family_t>() + bytes.len() + 1) as libc::socklen_t;

    let fd = unsafe {
        libc::socket(
            libc::AF_UNIX,
            libc::SOCK_STREAM | libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC,
            0,
        )
    };
    if fd < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    // SAFETY: `socket` just returned this descriptor; `owned` closes it on every error path.
    let owned = unsafe { OwnedFd::from_raw_fd(fd) };

    let started = std::time::Instant::now();
    loop {
        let rc = unsafe {
            libc::connect(
                owned.as_raw_fd(),
                (&addr as *const libc::sockaddr_un).cast::<libc::sockaddr>(),
                addr_len,
            )
        };
        if rc == 0 {
            break;
        }
        let err = std::io::Error::last_os_error();
        match err.raw_os_error() {
            Some(libc::EINTR) => continue,
            Some(libc::EAGAIN) | Some(libc::EINPROGRESS) => {}
            _ => return Err(err.into()),
        }
        if stop.load(Ordering::SeqCst) {
            bail!("clipboard subscriber stopping");
        }
        if started.elapsed() >= deadline {
            bail!("timed out connecting to Wayland socket");
        }
        let mut pfd = libc::pollfd {
            fd: wake_fd,
            events: libc::POLLIN,
            revents: 0,
        };
        let _ = unsafe { libc::poll(&mut pfd, 1, 50) };
    }

    let flags = unsafe { libc::fcntl(owned.as_raw_fd(), libc::F_GETFL) };
    if flags < 0
        || unsafe { libc::fcntl(owned.as_raw_fd(), libc::F_SETFL, flags & !libc::O_NONBLOCK) } < 0
    {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(UnixStream::from(owned))
}

fn poll_readable_pair(
    sock_fd: RawFd,
    wake_fd: RawFd,
    timeout_ms: i32,
) -> Result<(bool, bool)> {
    let mut pfds = [
        libc::pollfd {
            fd: sock_fd,
            events: libc::POLLIN,
            revents: 0,
        },
        libc::pollfd {
            fd: wake_fd,
            events: libc::POLLIN,
            revents: 0,
        },
    ];
    loop {
        let rc = unsafe { libc::poll(pfds.as_mut_ptr(), 2, timeout_ms) };
        if rc == 0 {
            bail!("timed out waiting for Wayland socket");
        }
        if rc < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err.into());
        }
        if (pfds[0].revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL)) != 0 {
            bail!("Wayland socket closed");
        }
        return Ok((
            (pfds[0].revents & libc::POLLIN) != 0,
            (pfds[1].revents & libc::POLLIN) != 0,
        ));
    }
}

struct DrainOutcome {
    read_any: bool,
    hit_cap: bool,
}

fn drain_socket_nonblocking(sock_fd: RawFd, buf: &mut Vec<u8>) -> Result<DrainOutcome> {
    const MAX_DRAIN_BYTES: usize = 1024 * 1024;
    let mut chunk = [0u8; 4096];
    let mut total = 0usize;
    let mut hit_cap = false;
    loop {
        if total >= MAX_DRAIN_BYTES {
            hit_cap = true;
            break;
        }
        let n = unsafe {
            libc::recv(
                sock_fd,
                chunk.as_mut_ptr().cast::<libc::c_void>(),
                chunk.len(),
                libc::MSG_DONTWAIT,
            )
        };
        if n > 0 {
            let n = n as usize;
            buf.extend_from_slice(&chunk[..n]);
            total += n;
            continue;
        }
        if n == 0 {
            bail!("Wayland compositor closed connection");
        }
        let err = std::io::Error::last_os_error();
        match err.kind() {
            std::io::ErrorKind::Interrupted => continue,
            std::io::ErrorKind::WouldBlock => break,
            _ => return Err(err.into()),
        }
    }
    Ok(DrainOutcome {
        read_any: total > 0,
        hit_cap,
    })
}

fn recv_into_buf(sock_fd: RawFd, buf: &mut Vec<u8>) -> Result<()> {
    let mut chunk = [0u8; 4096];
    loop {
        let n = unsafe {
            libc::recv(
                sock_fd,
                chunk.as_mut_ptr().cast::<libc::c_void>(),
                chunk.len(),
                0,
            )
        };
        if n > 0 {
            buf.extend_from_slice(&chunk[..n as usize]);
            return Ok(());
        }
        if n == 0 {
            bail!("Wayland compositor closed connection");
        }
        let err = std::io::Error::last_os_error();
        if err.kind() == std::io::ErrorKind::Interrupted {
            continue;
        }
        return Err(err.into());
    }
}

fn next_wl_msg(buf: &mut Vec<u8>) -> Option<(u32, u16, Vec<u8>)> {
    if buf.len() < 8 {
        return None;
    }
    let obj_id = read_u32(buf, 0)?;
    let word = read_u32(buf, 4)?;
    let size = (word >> 16) as usize;
    let opcode = (word & 0xffff) as u16;
    if size < 8 || buf.len() < size {
        return None;
    }
    let payload = buf[8..size].to_vec();
    buf.drain(0..size);
    Some((obj_id, opcode, payload))
}

fn parse_registry_global(payload: &[u8]) -> Option<(u32, String, u32)> {
    let name = read_u32(payload, 0)?;
    let mut off = 4usize;
    let iface = decode_wl_str(payload, &mut off)?;
    let version = read_u32(payload, off)?;
    Some((name, iface, version))
}

fn parse_display_error(payload: &[u8]) -> String {
    let obj = read_u32(payload, 0).unwrap_or(0);
    let code = read_u32(payload, 4).unwrap_or(0);
    let mut off = 8usize;
    let msg = decode_wl_str(payload, &mut off).unwrap_or_else(|| "unknown".into());
    format!("object={obj} code={code}: {msg}")
}

/// Pipe for one `offer.receive`: only OUR read end is non-blocking (polled with a deadline); the
/// write end handed to the clipboard owner via `SCM_RIGHTS` stays blocking, as sources expect,
/// so large payloads are never cut short by `EAGAIN`.
fn new_offer_pipe() -> std::io::Result<(OwnedFd, OwnedFd)> {
    let mut fds = [0i32; 2];
    if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `pipe2` just returned both descriptors; nothing else owns them.
    let (read_end, write_end) = unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) };
    let flags = unsafe { libc::fcntl(read_end.as_raw_fd(), libc::F_GETFL) };
    if flags < 0
        || unsafe { libc::fcntl(read_end.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0
    {
        return Err(std::io::Error::last_os_error());
    }
    Ok((read_end, write_end))
}

fn read_fd_with_deadline(fd: RawFd, max_wait: Duration) -> Option<String> {
    let deadline = Instant::now() + max_wait;
    let mut out = Vec::new();
    let mut tmp = [0u8; 4096];

    while out.len() < MAX_CLIPBOARD_BYTES {
        let Some(rem_dur) = deadline.checked_duration_since(Instant::now()) else {
            return None;
        };
        let rem = rem_dur.as_millis().clamp(1, i32::MAX as u128) as i32;
        let mut pfd = libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        let prc = unsafe { libc::poll(&mut pfd, 1, rem) };
        if prc == 0 {
            return None;
        }
        if prc < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return None;
        }
        let to_read = (MAX_CLIPBOARD_BYTES - out.len()).min(tmp.len());
        let n = unsafe { libc::read(fd, tmp.as_mut_ptr().cast::<libc::c_void>(), to_read) };
        if n == 0 {
            break;
        }
        if n < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted
                || err.kind() == std::io::ErrorKind::WouldBlock
            {
                continue;
            }
            return None;
        }
        out.extend_from_slice(&tmp[..n as usize]);
    }
    Some(String::from_utf8_lossy(&out).into_owned())
}

fn drain_wake_pipe(fd: RawFd) {
    let mut buf = [0u8; 64];
    loop {
        let n = unsafe { libc::read(fd, buf.as_mut_ptr().cast::<libc::c_void>(), buf.len()) };
        if n <= 0 {
            break;
        }
    }
}

fn drain_sync_queue_as_none(sync_queue: &Arc<StdMutex<Vec<SyncReply>>>) {
    let pending: Vec<SyncReply> = {
        let mut q = sync_queue.lock().unwrap_or_else(|e| e.into_inner());
        std::mem::take(&mut *q)
    };
    for tx in pending {
        let _ = tx.send(None);
    }
}

fn drain_arm_queue_as_none(arm_queue: &Arc<StdMutex<Vec<ArmDrainRequest>>>) {
    let pending: Vec<ArmDrainRequest> = {
        let mut q = arm_queue.lock().unwrap_or_else(|e| e.into_inner());
        std::mem::take(&mut *q)
    };
    for req in pending {
        let _ = req.reply.send(None);
    }
}

/// Read current UTF-8 text from Wayland clipboard with a strict deadline and child kill on timeout
/// so a hung clipboard owner can never deadlock the daemon. Used in Manual mode and `parse --clipboard`.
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
        fn set_ready_for_test(&self, epoch: u64, seq: u64, text: &str) {
            {
                let mut g = self.gate.lock().unwrap();
                g.epoch = epoch;
                g.assigned_seq = seq;
            }
            self.tx.send_modify(|s| {
                s.epoch = epoch;
                s.ready = true;
                s.event = ClipboardEvent {
                    epoch,
                    seq,
                    text: text.to_string(),
                };
            });
        }
    }

    #[tokio::test]
    async fn wait_for_fresh_event_accepts_fast_event_delivered_before_dispatch_returns() {
        let watcher = ClipboardWatcher::new();
        watcher.set_ready_for_test(1, 10, "old item");

        let (epoch, seq_before) = watcher.ready_checkpoint().expect("watcher ready");

        // Simulate PoE 2 updating clipboard right after the sync barrier BEFORE `hyprctl` returns.
        watcher.set_ready_for_test(epoch, seq_before + 1, "new hovered item");

        let ev = watcher
            .wait_for_fresh_event(epoch, seq_before, Duration::from_millis(100))
            .await
            .expect("fast Ctrl+C event delivered before hyprctl returns must be accepted");
        assert_eq!(ev.seq, seq_before + 1);
        assert_eq!(ev.text, "new hovered item");
    }

    #[tokio::test]
    async fn wait_for_fresh_event_rejects_event_at_or_before_sync_barrier() {
        let watcher = ClipboardWatcher::new();
        watcher.set_ready_for_test(1, 10, "old item");

        let (epoch, seq_before) = watcher.ready_checkpoint().expect("watcher ready");

        // Any event with `seq <= seq_before` must be rejected.
        let ev = watcher
            .wait_for_fresh_event(epoch, seq_before, Duration::from_millis(40))
            .await;
        assert!(ev.is_none());
    }

    #[test]
    fn connect_with_deadline_gives_up_on_unaccepting_socket_and_honors_stop() {
        let dir = std::env::temp_dir().join(format!("poe-overlay-wl-connect-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("wayland-test");

        // Bound + listening with a zero backlog, never accepting: once the tiny queue fills,
        // a non-blocking connect returns EAGAIN.
        let listener = {
            use std::os::unix::ffi::OsStrExt;
            let fd = unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0) };
            assert!(fd >= 0);
            let owned = unsafe { OwnedFd::from_raw_fd(fd) };
            let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
            addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
            for (dst, &src) in addr.sun_path.iter_mut().zip(path.as_os_str().as_bytes()) {
                *dst = src as libc::c_char;
            }
            let rc = unsafe {
                libc::bind(
                    fd,
                    (&addr as *const libc::sockaddr_un).cast::<libc::sockaddr>(),
                    std::mem::size_of::<libc::sockaddr_un>() as libc::socklen_t,
                )
            };
            assert_eq!(rc, 0);
            assert_eq!(unsafe { libc::listen(fd, 0) }, 0);
            owned
        };
        let mut held = Vec::new();
        let stop = AtomicBool::new(false);
        let mut pipe_fds = [0i32; 2];
        assert_eq!(unsafe { libc::pipe2(pipe_fds.as_mut_ptr(), libc::O_CLOEXEC) }, 0);

        let started = std::time::Instant::now();
        let mut timed_out = false;
        for _ in 0..64 {
            match connect_unix_with_deadline(&path, pipe_fds[0], &stop, Duration::from_millis(200)) {
                Ok(s) => held.push(s),
                Err(e) => {
                    assert!(e.to_string().contains("timed out"), "unexpected error: {e}");
                    timed_out = true;
                    break;
                }
            }
        }
        assert!(timed_out, "full backlog must time out instead of blocking");
        assert!(started.elapsed() < Duration::from_secs(5));

        stop.store(true, Ordering::SeqCst);
        let err = connect_unix_with_deadline(&path, pipe_fds[0], &stop, Duration::from_secs(10))
            .unwrap_err();
        assert!(err.to_string().contains("stopping"));

        drop(listener);
        unsafe {
            libc::close(pipe_fds[0]);
            libc::close(pipe_fds[1]);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn offer_pipe_write_end_stays_blocking_for_the_clipboard_source() {
        let (read_end, write_end) = new_offer_pipe().unwrap();
        let read_flags = unsafe { libc::fcntl(read_end.as_raw_fd(), libc::F_GETFL) };
        let write_flags = unsafe { libc::fcntl(write_end.as_raw_fd(), libc::F_GETFL) };
        assert_ne!(read_flags & libc::O_NONBLOCK, 0, "our read end is polled with a deadline");
        assert_eq!(write_flags & libc::O_NONBLOCK, 0, "the source's write end must block");
        let cloexec = unsafe { libc::fcntl(write_end.as_raw_fd(), libc::F_GETFD) };
        assert_ne!(cloexec & libc::FD_CLOEXEC, 0);
    }

    #[tokio::test]
    async fn wait_skips_published_event_while_a_newer_one_is_still_being_read() {
        let watcher = ClipboardWatcher::new();
        watcher.set_ready_for_test(1, 10, "old item");
        let (epoch, seq_before) = watcher.ready_checkpoint().unwrap();

        // Event A (seq 11) is published, but event B (seq 12) was already assigned and its
        // payload is still being read.
        watcher.set_ready_for_test(epoch, seq_before + 1, "item A");
        watcher.gate.lock().unwrap().assigned_seq = seq_before + 2;

        let waiter = {
            let watcher = watcher.clone();
            tokio::spawn(async move {
                watcher
                    .wait_for_fresh_event(epoch, seq_before, Duration::from_millis(500))
                    .await
            })
        };
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!waiter.is_finished(), "stale A must not be returned while B is in flight");

        watcher.set_ready_for_test(epoch, seq_before + 2, "item B");
        let ev = waiter.await.unwrap().expect("B is captured once its payload is published");
        assert_eq!(ev.text, "item B");
        assert_eq!(watcher.ready_checkpoint(), Some((ev.epoch, ev.seq)));
    }

    #[test]
    fn stale_subscriber_shutdown_does_not_clear_newer_readiness() {
        let watcher = ClipboardWatcher::new();
        watcher.set_ready_for_test(5, 1, "item");

        mark_unready_if_current(&watcher.tx, 4);
        assert_eq!(watcher.ready_checkpoint(), Some((5, 1)));

        mark_unready_if_current(&watcher.tx, 5);
        assert_eq!(watcher.ready_checkpoint(), None);
    }

    #[tokio::test]
    async fn wait_for_fresh_event_skips_cleared_selection_and_captures_following_text() {
        let watcher = ClipboardWatcher::new();
        watcher.set_ready_for_test(1, 10, "old item");

        let (epoch, seq_before) = watcher.ready_checkpoint().expect("watcher ready");

        // `selection(NULL)` right after Ctrl+C publishes an empty event first.
        watcher.set_ready_for_test(epoch, seq_before + 1, "");

        let waiter = {
            let watcher = watcher.clone();
            tokio::spawn(async move {
                watcher
                    .wait_for_fresh_event(epoch, seq_before, Duration::from_millis(500))
                    .await
            })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        watcher.set_ready_for_test(epoch, seq_before + 2, "hovered item");

        let ev = waiter
            .await
            .unwrap()
            .expect("text offer following a cleared selection must be captured");
        assert_eq!(ev.seq, seq_before + 2);
        assert_eq!(ev.text, "hovered item");
        assert_eq!(watcher.ready_checkpoint(), Some((ev.epoch, ev.seq)));
    }

    #[test]
    fn ready_checkpoint_rejects_same_seq_after_watcher_restart() {
        let watcher = ClipboardWatcher::new();
        watcher.set_ready_for_test(1, 42, "item A");
        assert_eq!(watcher.ready_checkpoint(), Some((1, 42)));

        // Simulate watcher restart: epoch bumps to 2 while seq remains 42.
        watcher.set_ready_for_test(2, 42, "item A");
        assert_ne!(watcher.ready_checkpoint(), Some((1, 42)));
        assert_eq!(watcher.ready_checkpoint(), Some((2, 42)));
    }

    #[test]
    fn wayland_wire_encoding_roundtrips_strings_and_globals() {
        let mut payload = Vec::new();
        payload.extend_from_slice(&38u32.to_ne_bytes());
        encode_wl_str(&mut payload, "zwlr_data_control_manager_v1");
        payload.extend_from_slice(&2u32.to_ne_bytes());

        let mut wire = build_wl_msg(WL_REGISTRY_ID, 0, &payload);
        let (obj_id, opcode, decoded_payload) = next_wl_msg(&mut wire).unwrap();
        assert_eq!(obj_id, WL_REGISTRY_ID);
        assert_eq!(opcode, 0);
        let (name, iface, ver) = parse_registry_global(&decoded_payload).unwrap();
        assert_eq!(name, 38);
        assert_eq!(iface, "zwlr_data_control_manager_v1");
        assert_eq!(ver, 2);

        assert_eq!(
            select_best_text_mime(&[
                "image/png".into(),
                "text/plain".into(),
                "text/plain;charset=utf-8".into(),
            ]),
            Some("text/plain;charset=utf-8")
        );
        assert_eq!(select_best_text_mime(&["image/png".into()]), None);
    }

    #[test]
    fn capture_arm_guard_disarms_matching_arm_id_on_drop() {
        let gate = Arc::new(StdMutex::new(CaptureGate {
            assigned_seq: 10,
            epoch: 3,
            armed: Some((7, 3, 10)),
        }));
        let active_arm_id = Arc::new(AtomicU64::new(7));
        {
            let _guard = CaptureArmGuard {
                gate: gate.clone(),
                active_arm_id: active_arm_id.clone(),
                arm_id: 7,
            };
            assert!(gate.lock().unwrap().armed.is_some());
            assert_eq!(active_arm_id.load(Ordering::SeqCst), 7);
        }
        assert!(gate.lock().unwrap().armed.is_none());
        assert_eq!(active_arm_id.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn buffered_socket_selection_before_arm_is_drained_and_rejected_without_game_reply() {
        use std::io::Read;
        use std::os::unix::net::UnixListener;

        let sock_path = std::env::temp_dir().join(format!(
            "poe-overlay-wl-buffered-arm-{}.sock",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&sock_path);
        let listener = UnixListener::bind(&sock_path).unwrap();

        let stray_offer: u32 = 0xff00_0009;
        let (seen_tx, seen_rx) = std::sync::mpsc::channel::<Vec<(u32, u16)>>();
        let (offer_written_tx, offer_written_rx) = std::sync::mpsc::channel::<()>();
        let srv = std::thread::spawn(move || {
            let (mut conn, _) = listener.accept().unwrap();
            let _ = conn.set_read_timeout(Some(Duration::from_secs(2)));
            let mut buf = [0u8; 512];
            let mut wire = Vec::new();
            let mut got_reg_sync = false;
            while !got_reg_sync {
                let n = conn.read(&mut buf).unwrap();
                assert!(n > 0);
                wire.extend_from_slice(&buf[..n]);
                while let Some((obj, opcode, payload)) = next_wl_msg(&mut wire) {
                    if obj == WL_DISPLAY_ID
                        && opcode == 0
                        && read_u32(&payload, 0) == Some(INITIAL_REG_SYNC_ID)
                    {
                        got_reg_sync = true;
                    }
                }
            }

            let mut seat_payload = Vec::new();
            seat_payload.extend_from_slice(&1u32.to_ne_bytes());
            encode_wl_str(&mut seat_payload, "wl_seat");
            seat_payload.extend_from_slice(&1u32.to_ne_bytes());
            let _ = conn.write_all(&build_wl_msg(WL_REGISTRY_ID, 0, &seat_payload));

            let mut dc_payload = Vec::new();
            dc_payload.extend_from_slice(&2u32.to_ne_bytes());
            encode_wl_str(&mut dc_payload, "zwlr_data_control_manager_v1");
            dc_payload.extend_from_slice(&1u32.to_ne_bytes());
            let _ = conn.write_all(&build_wl_msg(WL_REGISTRY_ID, 0, &dc_payload));
            let _ = conn.write_all(&build_wl_msg(
                INITIAL_REG_SYNC_ID,
                0,
                &0u32.to_ne_bytes(),
            ));
            let _ = conn.flush();

            let mut got_dev_sync = false;
            while !got_dev_sync {
                let n = conn.read(&mut buf).unwrap();
                assert!(n > 0);
                wire.extend_from_slice(&buf[..n]);
                while let Some((obj, opcode, payload)) = next_wl_msg(&mut wire) {
                    if obj == WL_DISPLAY_ID
                        && opcode == 0
                        && read_u32(&payload, 0) == Some(INITIAL_DEV_SYNC_ID)
                    {
                        got_dev_sync = true;
                    }
                }
            }

            // Deliver INITIAL_DEV_SYNC_ID done + a COMPLETE stray `selection(stray_offer)` into
            // the Wayland socket BEFORE arming opens, then stay completely silent (game does NOT
            // reply to Ctrl+C).
            let mut combined = Vec::new();
            combined.extend_from_slice(&build_wl_msg(
                INITIAL_DEV_SYNC_ID,
                0,
                &0u32.to_ne_bytes(),
            ));
            combined.extend_from_slice(&build_wl_msg(
                DATA_CONTROL_DEV_ID,
                0,
                &stray_offer.to_ne_bytes(),
            ));
            let mut mime_payload = Vec::new();
            encode_wl_str(&mut mime_payload, "text/plain;charset=utf-8");
            combined.extend_from_slice(&build_wl_msg(stray_offer, 0, &mime_payload));
            combined.extend_from_slice(&build_wl_msg(
                DATA_CONTROL_DEV_ID,
                1,
                &stray_offer.to_ne_bytes(),
            ));
            let _ = conn.write_all(&combined);
            let _ = conn.flush();
            let _ = offer_written_tx.send(());

            // Read client operations on `stray_offer` and hold socket open without any new offer.
            let mut ops = Vec::new();
            let _ = conn.set_read_timeout(Some(Duration::from_millis(300)));
            while let Ok(n) = conn.read(&mut buf) {
                if n == 0 {
                    break;
                }
                wire.extend_from_slice(&buf[..n]);
                while let Some((obj, opcode, _)) = next_wl_msg(&mut wire) {
                    if obj == stray_offer {
                        ops.push((obj, opcode));
                    }
                }
                if !ops.is_empty() {
                    break;
                }
            }
            let _ = seen_tx.send(ops);
            std::thread::sleep(Duration::from_millis(150));
        });

        let mut pipe_fds = [0i32; 2];
        assert_eq!(
            unsafe { libc::pipe2(pipe_fds.as_mut_ptr(), libc::O_CLOEXEC | libc::O_NONBLOCK) },
            0
        );
        let watcher = ClipboardWatcher::new();
        {
            let mut g = watcher.gate.lock().unwrap();
            g.epoch = 1;
        }
        let stop = Arc::new(AtomicBool::new(false));
        let sync_queue: Arc<StdMutex<Vec<SyncReply>>> = Arc::new(StdMutex::new(Vec::new()));
        let arm_queue: Arc<StdMutex<Vec<ArmDrainRequest>>> = Arc::new(StdMutex::new(Vec::new()));

        let sock_bg = sock_path.clone();
        let stop_bg = stop.clone();
        let sync_bg = sync_queue.clone();
        let arm_bg = arm_queue.clone();
        let tx_bg = watcher.tx.clone();
        let gate_bg = watcher.gate.clone();
        let latest_bg = watcher.latest_text_offer.clone();
        let active_arm_bg = watcher.active_arm_id.clone();
        let wake_read_fd = pipe_fds[0];
        let wake_write_fd = pipe_fds[1];

        let client_thread = std::thread::spawn(move || {
            let _ = run_wayland_session_at(
                &sock_bg,
                Duration::from_secs(1),
                Duration::from_millis(400),
                1,
                wake_read_fd,
                &stop_bg,
                &sync_bg,
                &arm_bg,
                &tx_bg,
                &gate_bg,
                &latest_bg,
                &active_arm_bg,
            );
        });

        // Wait until the stray selection is definitely written into the Wayland socket.
        offer_written_rx.recv_timeout(Duration::from_secs(1)).unwrap();

        // Issue arm-drain request right now (simulating dispatch right while stray offer is in
        // the Wayland socket buffer!).
        watcher.active_arm_id.store(1, Ordering::SeqCst);
        let (arm_tx, arm_rx) = oneshot::channel();
        arm_queue.lock().unwrap().push(ArmDrainRequest {
            expected_epoch: 1,
            arm_id: 1,
            reply: arm_tx,
        });
        let byte: u8 = 1;
        let _ = unsafe {
            libc::write(
                wake_write_fd,
                (&byte as *const u8).cast::<libc::c_void>(),
                1,
            )
        };

        let seq_before_dispatch = tokio::time::timeout(Duration::from_secs(1), arm_rx)
            .await
            .expect("arm-drain should reply promptly")
            .unwrap()
            .expect("arm-drain should succeed for epoch 1");
        assert!(
            seq_before_dispatch >= 1,
            "buffered stray selection in socket must be drained BEFORE arming (got seq {seq_before_dispatch})"
        );

        // Game does NOT reply to Ctrl+C: wait_for_fresh_event MUST return None!
        let ev = watcher
            .wait_for_fresh_event(1, seq_before_dispatch, Duration::from_millis(60))
            .await;
        assert!(
            ev.is_none(),
            "buffered stray selection must never be returned when game does not reply: got {:?}",
            ev
        );

        stop.store(true, Ordering::SeqCst);
        let _ = unsafe {
            libc::write(
                wake_write_fd,
                (&byte as *const u8).cast::<libc::c_void>(),
                1,
            )
        };
        let _ = client_thread.join();
        let _ = srv.join();
        unsafe {
            libc::close(wake_read_fd);
            libc::close(wake_write_fd);
        }
        let _ = std::fs::remove_file(&sock_path);

        let ops = seen_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        assert_eq!(
            ops,
            vec![(stray_offer, 1)],
            "buffered stray selection must ONLY be destroyed (opcode 1), never received (opcode 0)"
        );
    }

    #[tokio::test]
    #[ignore = "requires live Wayland compositor with zwlr/ext_data_control_manager_v1"]
    async fn live_wayland_data_control_handshake_and_sync_barrier() {
        let watcher = ClipboardWatcher::new();
        watcher.enable().await;
        let cp = watcher
            .ready_checkpoint()
            .expect("native Wayland clipboard subscriber should reach ready state");
        let synced = watcher
            .sync_checkpoint()
            .await
            .expect("wl_display::sync barrier should succeed");
        assert_eq!(synced.0, cp.0);
        assert!(synced.1 >= cp.1);
        let (arm_guard, arm_seq) = watcher
            .arm_capture_at_dispatch(synced.0, Duration::from_millis(200))
            .await
            .expect("arm_capture_at_dispatch should succeed for live epoch");
        assert!(arm_seq >= synced.1);
        drop(arm_guard);
        watcher.disable().await;
        assert!(watcher.ready_checkpoint().is_none());
    }

    #[test]
    fn initial_dev_sync_timeout_terminates_session_for_reconnect() {
        use std::io::Read;
        use std::os::unix::net::UnixListener;

        let sock_path = std::env::temp_dir().join(format!(
            "poe-overlay-wl-dev-sync-timeout-{}.sock",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&sock_path);
        let listener = UnixListener::bind(&sock_path).unwrap();

        // Mock compositor: advertises wl_seat + zwlr_data_control_manager_v1 and completes
        // `INITIAL_REG_SYNC_ID`, then intentionally stays silent on `INITIAL_DEV_SYNC_ID`.
        let srv = std::thread::spawn(move || {
            let (mut conn, _) = listener.accept().unwrap();
            let _ = conn.set_read_timeout(Some(Duration::from_secs(2)));
            let mut buf = [0u8; 256];
            let _ = conn.read(&mut buf);

            let mut seat_payload = Vec::new();
            seat_payload.extend_from_slice(&1u32.to_ne_bytes());
            encode_wl_str(&mut seat_payload, "wl_seat");
            seat_payload.extend_from_slice(&1u32.to_ne_bytes());
            let _ = conn.write_all(&build_wl_msg(WL_REGISTRY_ID, 0, &seat_payload));

            let mut dc_payload = Vec::new();
            dc_payload.extend_from_slice(&2u32.to_ne_bytes());
            encode_wl_str(&mut dc_payload, "zwlr_data_control_manager_v1");
            dc_payload.extend_from_slice(&1u32.to_ne_bytes());
            let _ = conn.write_all(&build_wl_msg(WL_REGISTRY_ID, 0, &dc_payload));

            // Reply wl_callback::done (opcode 0) to INITIAL_REG_SYNC_ID only.
            let _ = conn.write_all(&build_wl_msg(
                INITIAL_REG_SYNC_ID,
                0,
                &0u32.to_ne_bytes(),
            ));
            let _ = conn.flush();

            // Read bind + get_data_device + INITIAL_DEV_SYNC_ID, then hold socket open silently.
            let _ = conn.read(&mut buf);
            std::thread::sleep(Duration::from_millis(400));
        });

        let mut pipe_fds = [0i32; 2];
        assert_eq!(
            unsafe { libc::pipe2(pipe_fds.as_mut_ptr(), libc::O_CLOEXEC | libc::O_NONBLOCK) },
            0
        );
        let stop = Arc::new(AtomicBool::new(false));
        let sync_queue: Arc<StdMutex<Vec<SyncReply>>> = Arc::new(StdMutex::new(Vec::new()));
        let arm_queue: Arc<StdMutex<Vec<ArmDrainRequest>>> = Arc::new(StdMutex::new(Vec::new()));
        let (tx, _rx) = watch::channel(WatcherState::default());
        let state_tx = Arc::new(tx);
        let gate = Arc::new(StdMutex::new(CaptureGate {
            assigned_seq: 0,
            epoch: 1,
            armed: None,
        }));
        let latest_text_offer = Arc::new(StdMutex::new(None));
        let active_arm_id = Arc::new(AtomicU64::new(0));

        let started = Instant::now();
        let res = run_wayland_session_at(
            &sock_path,
            Duration::from_millis(120),
            Duration::from_millis(120),
            1,
            pipe_fds[0],
            &stop,
            &sync_queue,
            &arm_queue,
            &state_tx,
            &gate,
            &latest_text_offer,
            &active_arm_id,
        );
        let elapsed = started.elapsed();

        unsafe {
            libc::close(pipe_fds[0]);
            libc::close(pipe_fds[1]);
        }
        let _ = srv.join();
        let _ = std::fs::remove_file(&sock_path);

        assert!(
            res.is_err(),
            "silent initial data-control sync must error so watcher reconnects"
        );
        assert!(
            elapsed < Duration::from_secs(1),
            "dev sync timeout took too long: {elapsed:?}"
        );
    }

    #[test]
    fn post_handshake_sync_callback_timeout_terminates_session_for_reconnect() {
        use std::io::Read;
        use std::os::unix::net::UnixListener;

        let sock_path = std::env::temp_dir().join(format!(
            "poe-overlay-wl-post-sync-timeout-{}.sock",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&sock_path);
        let listener = UnixListener::bind(&sock_path).unwrap();

        // Mock compositor completes BOTH registry sync AND initial data-control sync (so session
        // becomes `ready = true`), then stays silent when a post-handshake `sync_checkpoint` arrives.
        let srv = std::thread::spawn(move || {
            let (mut conn, _) = listener.accept().unwrap();
            let _ = conn.set_read_timeout(Some(Duration::from_secs(2)));
            let mut buf = [0u8; 256];
            let _ = conn.read(&mut buf);

            let mut seat_payload = Vec::new();
            seat_payload.extend_from_slice(&1u32.to_ne_bytes());
            encode_wl_str(&mut seat_payload, "wl_seat");
            seat_payload.extend_from_slice(&1u32.to_ne_bytes());
            let _ = conn.write_all(&build_wl_msg(WL_REGISTRY_ID, 0, &seat_payload));

            let mut dc_payload = Vec::new();
            dc_payload.extend_from_slice(&2u32.to_ne_bytes());
            encode_wl_str(&mut dc_payload, "zwlr_data_control_manager_v1");
            dc_payload.extend_from_slice(&1u32.to_ne_bytes());
            let _ = conn.write_all(&build_wl_msg(WL_REGISTRY_ID, 0, &dc_payload));

            let _ = conn.write_all(&build_wl_msg(
                INITIAL_REG_SYNC_ID,
                0,
                &0u32.to_ne_bytes(),
            ));
            let _ = conn.flush();

            // Read bind + get_data_device + INITIAL_DEV_SYNC_ID, then confirm INITIAL_DEV_SYNC_ID.
            let _ = conn.read(&mut buf);
            let _ = conn.write_all(&build_wl_msg(
                INITIAL_DEV_SYNC_ID,
                0,
                &0u32.to_ne_bytes(),
            ));
            let _ = conn.flush();

            // Read the subsequent sync_checkpoint request and stay silent.
            let _ = conn.read(&mut buf);
            std::thread::sleep(Duration::from_millis(400));
        });

        let mut pipe_fds = [0i32; 2];
        assert_eq!(
            unsafe { libc::pipe2(pipe_fds.as_mut_ptr(), libc::O_CLOEXEC | libc::O_NONBLOCK) },
            0
        );
        let stop = Arc::new(AtomicBool::new(false));
        let sync_queue: Arc<StdMutex<Vec<SyncReply>>> = Arc::new(StdMutex::new(Vec::new()));
        let arm_queue: Arc<StdMutex<Vec<ArmDrainRequest>>> = Arc::new(StdMutex::new(Vec::new()));
        let (tx, _rx) = watch::channel(WatcherState::default());
        let state_tx = Arc::new(tx);
        let gate = Arc::new(StdMutex::new(CaptureGate {
            assigned_seq: 0,
            epoch: 1,
            armed: None,
        }));
        let latest_text_offer = Arc::new(StdMutex::new(None));
        let active_arm_id = Arc::new(AtomicU64::new(0));

        // Queue one sync_checkpoint request that will be flushed immediately once `ready == true`.
        let (reply_tx, _reply_rx) = oneshot::channel();
        sync_queue.lock().unwrap().push(reply_tx);

        let started = Instant::now();
        let res = run_wayland_session_at(
            &sock_path,
            Duration::from_secs(1),
            Duration::from_millis(120),
            1,
            pipe_fds[0],
            &stop,
            &sync_queue,
            &arm_queue,
            &state_tx,
            &gate,
            &latest_text_offer,
            &active_arm_id,
        );
        let elapsed = started.elapsed();

        unsafe {
            libc::close(pipe_fds[0]);
            libc::close(pipe_fds[1]);
        }
        let _ = srv.join();
        let _ = std::fs::remove_file(&sock_path);

        assert!(
            res.is_err(),
            "hung post-handshake sync callback must terminate session so watcher marks unready and reconnects"
        );
        assert!(
            elapsed < Duration::from_secs(1),
            "post-handshake sync timeout took too long: {elapsed:?}"
        );
    }

    #[test]
    fn split_pre_arm_selection_is_destroyed_and_post_arm_selection_is_received() {
        use std::io::Read;
        use std::os::unix::net::UnixListener;

        let sock_path = std::env::temp_dir().join(format!(
            "poe-overlay-wl-sync-arm-{}.sock",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&sock_path);
        let listener = UnixListener::bind(&sock_path).unwrap();

        let old_offer: u32 = 0xff00_0001;
        let new_offer: u32 = 0xff00_0002;
        let gate = Arc::new(StdMutex::new(CaptureGate {
            assigned_seq: 0,
            epoch: 1,
            armed: None,
        }));
        let gate_srv = gate.clone();
        let (seen_tx, seen_rx) = std::sync::mpsc::channel::<Vec<(u32, u16)>>();
        let srv = std::thread::spawn(move || {
            let (mut conn, _) = listener.accept().unwrap();
            let _ = conn.set_read_timeout(Some(Duration::from_secs(2)));
            let mut buf = [0u8; 512];
            let mut wire = Vec::new();
            let mut got_reg_sync = false;
            while !got_reg_sync {
                let n = conn.read(&mut buf).unwrap();
                assert!(n > 0);
                wire.extend_from_slice(&buf[..n]);
                while let Some((obj, opcode, payload)) = next_wl_msg(&mut wire) {
                    if obj == WL_DISPLAY_ID
                        && opcode == 0
                        && read_u32(&payload, 0) == Some(INITIAL_REG_SYNC_ID)
                    {
                        got_reg_sync = true;
                    }
                }
            }

            let mut seat_payload = Vec::new();
            seat_payload.extend_from_slice(&1u32.to_ne_bytes());
            encode_wl_str(&mut seat_payload, "wl_seat");
            seat_payload.extend_from_slice(&1u32.to_ne_bytes());
            let _ = conn.write_all(&build_wl_msg(WL_REGISTRY_ID, 0, &seat_payload));

            let mut dc_payload = Vec::new();
            dc_payload.extend_from_slice(&2u32.to_ne_bytes());
            encode_wl_str(&mut dc_payload, "zwlr_data_control_manager_v1");
            dc_payload.extend_from_slice(&1u32.to_ne_bytes());
            let _ = conn.write_all(&build_wl_msg(WL_REGISTRY_ID, 0, &dc_payload));
            let _ = conn.write_all(&build_wl_msg(
                INITIAL_REG_SYNC_ID,
                0,
                &0u32.to_ne_bytes(),
            ));
            let _ = conn.flush();

            let mut got_dev_sync = false;
            while !got_dev_sync {
                let n = conn.read(&mut buf).unwrap();
                assert!(n > 0);
                wire.extend_from_slice(&buf[..n]);
                while let Some((obj, opcode, payload)) = next_wl_msg(&mut wire) {
                    if obj == WL_DISPLAY_ID
                        && opcode == 0
                        && read_u32(&payload, 0) == Some(INITIAL_DEV_SYNC_ID)
                    {
                        got_dev_sync = true;
                    }
                }
            }

            // Send INITIAL_DEV_SYNC_ID done + FIRST HALF of `selection(old_offer)` while DISARMED!
            let _ = conn.write_all(&build_wl_msg(
                INITIAL_DEV_SYNC_ID,
                0,
                &0u32.to_ne_bytes(),
            ));
            let _ = conn.write_all(&build_wl_msg(
                DATA_CONTROL_DEV_ID,
                0,
                &old_offer.to_ne_bytes(),
            ));
            let mut mime_payload = Vec::new();
            encode_wl_str(&mut mime_payload, "text/plain;charset=utf-8");
            let _ = conn.write_all(&build_wl_msg(old_offer, 0, &mime_payload));
            let old_sel_bytes = build_wl_msg(DATA_CONTROL_DEV_ID, 1, &old_offer.to_ne_bytes());
            let _ = conn.write_all(&old_sel_bytes[..6]);
            let _ = conn.flush();

            // Wait for client's `wl_display::sync` (which proves client read the first 6 bytes
            // while disarmed), then arm dispatch gate BEFORE sending remainder + new_offer!
            let mut cb_id = None;
            while cb_id.is_none() {
                let n = conn.read(&mut buf).unwrap();
                assert!(n > 0);
                wire.extend_from_slice(&buf[..n]);
                while let Some((obj, opcode, payload)) = next_wl_msg(&mut wire) {
                    if obj == WL_DISPLAY_ID
                        && opcode == 0
                        && let Some(id) = read_u32(&payload, 0)
                        && id >= FIRST_DYNAMIC_ID
                    {
                        cb_id = Some(id);
                    }
                }
            }
            let cb_id = cb_id.unwrap();

            // Arm capture right now (after the partial 6 bytes of `old_offer` were already buffered!).
            {
                let mut g = gate_srv.lock().unwrap();
                g.armed = Some((42, 1, g.assigned_seq));
            }

            // Deliver remainder of split `old_offer` + `cb_id` done + fresh post-arm `new_offer`
            // in ONE combined write.
            let mut combined = Vec::new();
            combined.extend_from_slice(&old_sel_bytes[6..]);
            combined.extend_from_slice(&build_wl_msg(cb_id, 0, &0u32.to_ne_bytes()));
            combined.extend_from_slice(&build_wl_msg(
                DATA_CONTROL_DEV_ID,
                0,
                &new_offer.to_ne_bytes(),
            ));
            combined.extend_from_slice(&build_wl_msg(new_offer, 0, &mime_payload));
            combined.extend_from_slice(&build_wl_msg(
                DATA_CONTROL_DEV_ID,
                1,
                &new_offer.to_ne_bytes(),
            ));
            let _ = conn.write_all(&combined);
            let _ = conn.flush();

            let mut ops = Vec::new();
            let _ = conn.set_read_timeout(Some(Duration::from_millis(400)));
            while let Ok(n) = conn.read(&mut buf) {
                if n == 0 {
                    break;
                }
                wire.extend_from_slice(&buf[..n]);
                while let Some((obj, opcode, _)) = next_wl_msg(&mut wire) {
                    if obj == old_offer || obj == new_offer {
                        ops.push((obj, opcode));
                    }
                }
                if ops.len() >= 3 {
                    break;
                }
            }
            let _ = seen_tx.send(ops);
        });

        let mut pipe_fds = [0i32; 2];
        assert_eq!(
            unsafe { libc::pipe2(pipe_fds.as_mut_ptr(), libc::O_CLOEXEC | libc::O_NONBLOCK) },
            0
        );
        let stop = Arc::new(AtomicBool::new(false));
        let sync_queue: Arc<StdMutex<Vec<SyncReply>>> = Arc::new(StdMutex::new(Vec::new()));
        let arm_queue: Arc<StdMutex<Vec<ArmDrainRequest>>> = Arc::new(StdMutex::new(Vec::new()));
        let (tx, _rx) = watch::channel(WatcherState::default());
        let state_tx = Arc::new(tx);
        let latest_text_offer = Arc::new(StdMutex::new(None));
        let active_arm_id = Arc::new(AtomicU64::new(0));

        let (reply_tx, mut reply_rx) = oneshot::channel();
        sync_queue.lock().unwrap().push(reply_tx);

        let _ = run_wayland_session_at(
            &sock_path,
            Duration::from_secs(1),
            Duration::from_millis(400),
            1,
            pipe_fds[0],
            &stop,
            &sync_queue,
            &arm_queue,
            &state_tx,
            &gate,
            &latest_text_offer,
            &active_arm_id,
        );

        unsafe {
            libc::close(pipe_fds[0]);
            libc::close(pipe_fds[1]);
        }
        let _ = srv.join();
        let _ = std::fs::remove_file(&sock_path);

        assert_eq!(reply_rx.try_recv().unwrap(), Some((1, 1)));
        assert_eq!(gate.lock().unwrap().assigned_seq, 2);

        let ops = seen_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        assert_eq!(
            ops,
            vec![(old_offer, 1), (new_offer, 0), (new_offer, 1)],
            "split pre-arm old_offer must ONLY be destroyed (opcode 1), while post-arm new_offer must be received (opcode 0) then destroyed (opcode 1)"
        );
    }

    #[test]
    fn arm_after_draining_socket_redrains_offers_and_aborts_on_drain_cap() {
        use std::io::Read;
        let (mut client_stream, mut srv_stream) = UnixStream::pair().unwrap();
        let sock_fd = client_stream.as_raw_fd();
        let mut read_buf = Vec::new();
        let mut offers = HashMap::new();
        let mut pending_syncs = HashMap::new();
        let mut free_client_ids = Vec::new();
        let mut ready = true;
        let mut has_partial = false;
        let mut partial_origin_arm_id = None;
        let stop = AtomicBool::new(false);
        let (tx, _rx) = watch::channel(WatcherState::default());
        let state_tx = Arc::new(tx);
        let gate = Arc::new(StdMutex::new(CaptureGate {
            epoch: 1,
            assigned_seq: 0,
            armed: None,
        }));
        let latest_text_offer = Arc::new(StdMutex::new(None));
        let active_arm_id = AtomicU64::new(77);

        let offer_1: u32 = 0xFF00_0001;
        let offer_2: u32 = 0xFF00_0002;
        let mut mime_payload = Vec::new();
        encode_wl_str(&mut mime_payload, "text/plain;charset=utf-8");

        // Pre-fill `read_buf` with `offer_1` AND write `offer_2` into the kernel socket so
        // `arm_after_draining_socket` must drain + process BOTH unarmed and only arm after a
        // subsequent `recv(MSG_DONTWAIT)` immediately sees `WouldBlock`.
        read_buf.extend_from_slice(&build_wl_msg(
            DATA_CONTROL_DEV_ID,
            0,
            &offer_1.to_ne_bytes(),
        ));
        read_buf.extend_from_slice(&build_wl_msg(offer_1, 0, &mime_payload));
        read_buf.extend_from_slice(&build_wl_msg(
            DATA_CONTROL_DEV_ID,
            1,
            &offer_1.to_ne_bytes(),
        ));

        let mut msg2 = Vec::new();
        msg2.extend_from_slice(&build_wl_msg(
            DATA_CONTROL_DEV_ID,
            0,
            &offer_2.to_ne_bytes(),
        ));
        msg2.extend_from_slice(&build_wl_msg(offer_2, 0, &mime_payload));
        msg2.extend_from_slice(&build_wl_msg(
            DATA_CONTROL_DEV_ID,
            1,
            &offer_2.to_ne_bytes(),
        ));
        srv_stream.write_all(&msg2).unwrap();
        srv_stream.flush().unwrap();

        let seq = arm_after_draining_socket(
            sock_fd,
            &mut client_stream,
            &mut read_buf,
            &mut offers,
            &mut pending_syncs,
            &mut free_client_ids,
            &mut ready,
            &mut has_partial,
            &mut partial_origin_arm_id,
            1,
            77,
            "zwlr_data_control_manager_v1",
            &stop,
            &state_tx,
            &gate,
            &latest_text_offer,
            &active_arm_id,
        )
        .unwrap();

        assert_eq!(seq, Some(2));
        assert_eq!(gate.lock().unwrap().armed, Some((77, 1, 2)));

        let mut ops = Vec::new();
        let mut wire = Vec::new();
        let mut buf = [0u8; 4096];
        srv_stream
            .set_read_timeout(Some(Duration::from_millis(200)))
            .unwrap();
        while let Ok(n) = srv_stream.read(&mut buf) {
            if n == 0 {
                break;
            }
            wire.extend_from_slice(&buf[..n]);
            while let Some((obj, opcode, _)) = next_wl_msg(&mut wire) {
                if obj == offer_1 || obj == offer_2 {
                    ops.push((obj, opcode));
                }
            }
            if ops.len() >= 2 {
                break;
            }
        }
        assert_eq!(
            ops,
            vec![(offer_1, 1), (offer_2, 1)],
            "both pre-arm offers must ONLY be destroyed (opcode 1), never received (opcode 0)"
        );

        // Verify `advance_arm_min_seq` advances min_seq synchronously and rejects epoch mismatch.
        let watcher = ClipboardWatcher {
            tx: state_tx.clone(),
            rx: state_tx.subscribe(),
            gate: gate.clone(),
            latest_text_offer: latest_text_offer.clone(),
            active_arm_id: Arc::new(AtomicU64::new(77)),
            next_arm_id: Arc::new(AtomicU64::new(77)),
            control: Arc::new(Mutex::new(None)),
        };
        let guard = CaptureArmGuard {
            gate: gate.clone(),
            active_arm_id: watcher.active_arm_id.clone(),
            arm_id: 77,
        };
        gate.lock().unwrap().assigned_seq = 5;
        assert_eq!(watcher.advance_arm_min_seq(&guard), Some(5));
        assert_eq!(gate.lock().unwrap().armed, Some((77, 1, 5)));

        // Reconnect (epoch change) invalidates `advance_arm_min_seq`.
        gate.lock().unwrap().epoch = 2;
        assert_eq!(watcher.advance_arm_min_seq(&guard), None);
        drop(guard);
    }
}
