use anyhow::{Context, Result, bail};
use poe_core::cache::PriceCache;
use poe_core::clipboard::{ClipboardWatcher, TextOfferStamp, read_clipboard_text};
use poe_core::config::{Config, CopyMode, SearchMode};
use poe_core::hypr::{self, OverlayPlacement};
use poe_core::ipc::{ClientRequest, ClientResponse, DaemonStatus, UiCommand};
use poe_core::item::{is_poe_item_text, parse_item};
use poe_core::pricing::trade2::Trade2StatsStore;
use poe_core::pricing::{PricingEngine, PricingError};
use poe_core::ratelimit::{RateLimiter, RequestCancel};
use serde::{Deserialize, Serialize};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::process::Command;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::{Mutex, RwLock, mpsc, oneshot, watch};
use tracing::{debug, error, info, warn};

/// A healthy `wl_display::sync` roundtrip takes well under a millisecond; a slower barrier means
/// the subscriber is unhealthy, so skip injecting Ctrl+C rather than act on a stale state.
const MAX_PRE_DISPATCH_BARRIER: Duration = Duration::from_millis(100);

const UI_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(3);
const UI_HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(10);
/// Reply line the UI writes from its GTK main loop for every `Ping`.
const UI_PONG: &str = "pong";

/// Control-socket limits so a misbehaving local client cannot exhaust tasks or memory and
/// starve `status`/`hide`: one JSON request line per connection (raw item text included).
const MAX_IPC_CLIENTS: usize = 32;
const MAX_IPC_REQUEST_BYTES: u64 = 256 * 1024;
const IPC_READ_TIMEOUT: Duration = Duration::from_secs(5);
/// A client that stops reading must not pin an IPC slot; responses are also size-capped.
const IPC_WRITE_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_IPC_RESPONSE_BYTES: usize = 64 * 1024;
/// Minimum persisted API pause for GGG requests still unanswered when shutdown gives up.
const SHUTDOWN_UNANSWERED_MIN_PAUSE: Duration = Duration::from_secs(60);
/// Default upper bound for graceful shutdown drain when `POE_OVERLAY_SHUTDOWN_DRAIN_MAX_SECS`
/// is not set (leaves a 30s safety margin even under systemd's default 90s `TimeoutStopSec`).
const DEFAULT_SHUTDOWN_DRAIN_MAX_SECS: u64 = 60;
/// Hard upper bound on how long a restarted Hyprland session's daemon will wait for an exiting
/// previous session's daemon to finish draining, even if lock metadata requests longer.
const MAX_HANDOFF_WAIT: Duration = Duration::from_secs(300);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CheckToken {
    hide_gen: u64,
    ticket: u64,
}

struct GenInner {
    active_gen: u64,
    hide_gen: u64,
    latest_ticket: u64,
}

/// Separates hotkey ordering (`latest_ticket`) and explicit cancellation (`hide_gen`) from the
/// active overlay/request generation (`gen_tx`). A finishing earlier check cannot cancel a newer
/// queued hotkey, while `Hide` atomically invalidates every in-flight capture and active card.
struct GenerationCoordinator {
    inner: std::sync::Mutex<GenInner>,
    gen_tx: Arc<watch::Sender<u64>>,
    /// Fired on every `Hide` and every new hotkey so in-progress captures abort immediately.
    invalidations: tokio::sync::Notify,
}

impl GenerationCoordinator {
    fn new(gen_tx: Arc<watch::Sender<u64>>) -> Self {
        let initial = *gen_tx.borrow();
        Self {
            inner: std::sync::Mutex::new(GenInner {
                active_gen: initial,
                hide_gen: 0,
                latest_ticket: 0,
            }),
            gen_tx,
            invalidations: tokio::sync::Notify::new(),
        }
    }

    fn begin_check(&self) -> CheckToken {
        let token = {
            let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            g.latest_ticket = g.latest_ticket.saturating_add(1);
            CheckToken {
                hide_gen: g.hide_gen,
                ticket: g.latest_ticket,
            }
        };
        self.invalidations.notify_waiters();
        token
    }

    /// Resolves as soon as `token` is no longer valid (`Hide` or a newer hotkey).
    async fn invalidated(&self, token: CheckToken) {
        loop {
            let notified = self.invalidations.notified();
            if !self.is_check_still_valid(token) {
                return;
            }
            notified.await;
        }
    }

    fn is_check_still_valid(&self, token: CheckToken) -> bool {
        let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.hide_gen == token.hide_gen && g.latest_ticket == token.ticket
    }

    fn commit_check(&self, token: CheckToken) -> Option<u64> {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if g.hide_gen != token.hide_gen || g.latest_ticket != token.ticket {
            return None;
        }
        g.active_gen = g.active_gen.saturating_add(1);
        let new_gen = g.active_gen;
        let _ = self.gen_tx.send(new_gen);
        Some(new_gen)
    }

    fn trigger_hide(&self) -> u64 {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.hide_gen = g.hide_gen.saturating_add(1);
        g.active_gen = g.active_gen.saturating_add(1);
        let hide_id = g.active_gen;
        let _ = self.gen_tx.send(hide_id);
        drop(g);
        self.invalidations.notify_waiters();
        hide_id
    }

    fn is_current_active_gen(&self, req_gen: u64) -> bool {
        *self.gen_tx.borrow() == req_gen
    }

    fn subscribe(&self) -> watch::Receiver<u64> {
        self.gen_tx.subscribe()
    }
}

/// Atomically replaced pair so a single price-check never mixes `Config` and `PricingEngine`
/// from different `ReloadConfig` generations.
#[derive(Clone)]
struct RuntimeConfigSnapshot {
    config: Config,
    pricing: Arc<PricingEngine>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct UnconfirmedSend {
    target_address: String,
    watch_epoch: u64,
    seq_before: u64,
}

/// Guards opt-in `send_shortcut` captures against stale-copy spoofing after a timeout:
/// once a dispatched `Ctrl+C` finishes without observing a post-barrier text selection offer,
/// no new synthetic `Ctrl+C` may be sent to that same window until either a genuine text offer
/// arrives strictly AFTER the Wayland `wl_display::sync` barrier (same epoch & `seq > seq_before`,
/// or post-reconnect newer epoch) or the target window changes.
#[derive(Debug, Default)]
struct SendShortcutGuard {
    unconfirmed: Option<UnconfirmedSend>,
}

fn offer_confirms_dispatch(
    offer: Option<TextOfferStamp>,
    watch_epoch: u64,
    seq_before: u64,
    allow_newer_epoch: bool,
) -> bool {
    let Some(s) = offer else {
        return false;
    };
    if s.epoch == watch_epoch {
        s.seq > seq_before
    } else {
        allow_newer_epoch && s.epoch > watch_epoch
    }
}

impl SendShortcutGuard {
    fn check_and_clear_for_dispatch(
        &mut self,
        target_address: &str,
        latest_offer: Option<TextOfferStamp>,
    ) -> std::result::Result<(), ()> {
        if let Some(ref pending) = self.unconfirmed {
            let confirmed = offer_confirms_dispatch(
                latest_offer,
                pending.watch_epoch,
                pending.seq_before,
                true,
            );
            if pending.target_address == target_address && !confirmed {
                return Err(());
            }
            self.unconfirmed = None;
        }
        Ok(())
    }

    fn record_outcome(
        &mut self,
        target_address: String,
        watch_epoch: u64,
        seq_before: u64,
        latest_offer: Option<TextOfferStamp>,
        got_event: bool,
    ) {
        if got_event || offer_confirms_dispatch(latest_offer, watch_epoch, seq_before, false) {
            self.unconfirmed = None;
        } else {
            self.unconfirmed = Some(UnconfirmedSend {
                target_address,
                watch_epoch,
                seq_before,
            });
        }
    }

    fn clear(&mut self) {
        self.unconfirmed = None;
    }
}

struct DaemonState {
    runtime: RwLock<RuntimeConfigSnapshot>,
    reload_lock: Mutex<()>,
    /// Shared across ReloadConfig so active Retry-After / GGG windows are never reset.
    rate_limiter: Arc<RateLimiter>,
    /// Shared across ReloadConfig so concurrent disk cache writes remain serialized.
    cache: Arc<PriceCache>,
    /// Shared across ReloadConfig so concurrent trade2 stats refreshes remain serialized.
    stats_store: Arc<Trade2StatsStore>,
    clipboard: ClipboardWatcher,
    ui: UiSupervisor,
    /// Coordinates check ordering, Hide cancellation, and active request generation.
    gen_coord: GenerationCoordinator,
    /// Serializes clipboard capture operations AND ReloadConfig copy-mode transitions.
    capture_lock: Mutex<()>,
    /// Tracks timed-out `send_shortcut` dispatches so a late copy cannot spoof the next hotkey.
    send_shortcut_guard: std::sync::Mutex<SendShortcutGuard>,
    last_trigger: Mutex<Option<Instant>>,
    shutdown_tx: mpsc::UnboundedSender<()>,
}

pub async fn run(no_preload_ui: bool) -> Result<File> {
    let config = Config::load()?;
    let _ = config.save_default_if_missing();

    let _runtime_dir = Config::ensure_secure_runtime_dir()?;
    let lock_path = Config::daemon_lock_path()?;
    let xdg_runtime_dir = current_xdg_runtime_dir();
    let own_hypr_sig = current_hyprland_signature();
    let handoff_timeout =
        Duration::from_secs(config.pricing.http_timeout_secs.saturating_add(5).max(15));
    let mut daemon_lock = acquire_exclusive_daemon_lock_with_handoff(
        &lock_path,
        xdg_runtime_dir.as_deref(),
        own_hypr_sig.as_deref(),
        handoff_timeout,
    )
    .await?;

    let ctl_path = Config::control_socket_path()?;
    let ui_path = Config::ui_socket_path()?;
    let _ = fs::remove_file(&ctl_path);
    let _ = fs::remove_file(&ui_path);

    let ctl_listener = UnixListener::bind(&ctl_path)
        .with_context(|| format!("failed to bind {}", ctl_path.display()))?;
    let ipc_slots = Arc::new(tokio::sync::Semaphore::new(MAX_IPC_CLIENTS));
    let ui_listener = UnixListener::bind(&ui_path)
        .with_context(|| format!("failed to bind {}", ui_path.display()))?;

    info!(
        ctl_sock = %ctl_path.display(),
        ui_sock = %ui_path.display(),
        league = %config.league,
        copy_mode = ?config.clipboard.copy_mode,
        "poe-overlay headless daemon started"
    );

    let cache_dir = Config::cache_dir()?;
    let rate_limiter = Arc::new(RateLimiter::load(cache_dir.clone()));
    let cache = Arc::new(PriceCache::load(cache_dir.clone()));
    let stats_store = Arc::new(Trade2StatsStore::new(cache_dir));
    let pricing = Arc::new(PricingEngine::new_with_shared(
        config.clone(),
        rate_limiter.clone(),
        cache.clone(),
        stats_store.clone(),
    )?);

    // Start native Wayland data-control subscriber only in SendShortcut mode; even when enabled,
    // `offer.receive` is only invoked while an active capture guard is armed.
    let clipboard = ClipboardWatcher::new();
    if config.clipboard.copy_mode == CopyMode::SendShortcut {
        clipboard.enable().await;
    }

    let (gen_tx_raw, _gen_rx) = watch::channel(0u64);
    let gen_tx = Arc::new(gen_tx_raw);

    let ui = UiSupervisor::new(
        ui_path.clone(),
        config.overlay.renderer.clone(),
        gen_tx.clone(),
    );
    ui.spawn_accept_loop(ui_listener);

    if !no_preload_ui {
        ui.ensure_running().await;
    }

    let (shutdown_tx, mut shutdown_rx) = mpsc::unbounded_channel();
    // Bind daemon lifetime to this specific Hyprland instance when launched under Hyprland:
    // watching `$XDG_RUNTIME_DIR/hypr/$HYPRLAND_INSTANCE_SIGNATURE/.socket2.sock` for EOF
    // guarantees that when Hyprland exits/restarts, this daemon persists rate-limit state and
    // releases the user-wide `daemon.lock` so the new Hyprland instance's daemon can start.
    if let Some(sock2) = hyprland_event_socket_path() {
        let tx = shutdown_tx.clone();
        tokio::spawn(async move {
            watch_hyprland_socket2_until_exit(&sock2, tx).await;
        });
    }
    let state = Arc::new(DaemonState {
        runtime: RwLock::new(RuntimeConfigSnapshot { config, pricing }),
        reload_lock: Mutex::new(()),
        rate_limiter,
        cache,
        stats_store,
        clipboard,
        ui,
        gen_coord: GenerationCoordinator::new(gen_tx),
        capture_lock: Mutex::new(()),
        send_shortcut_guard: std::sync::Mutex::new(SendShortcutGuard::default()),
        last_trigger: Mutex::new(None),
        shutdown_tx,
    });

    let mut sigterm =
        signal(SignalKind::terminate()).context("failed to register SIGTERM handler")?;

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                info!("received SIGINT; shutting down daemon");
                break;
            }
            _ = sigterm.recv() => {
                info!("received SIGTERM; shutting down daemon");
                break;
            }
            Some(()) = shutdown_rx.recv() => {
                info!("received IPC quit; shutting down daemon");
                break;
            }
            accepted = ctl_listener.accept() => {
                match accepted {
                    Ok((stream, _)) => {
                        let Ok(slot) = ipc_slots.clone().try_acquire_owned() else {
                            warn!("too many concurrent IPC clients; dropping connection");
                            continue;
                        };
                        let st = state.clone();
                        tokio::spawn(async move {
                            let _slot = slot;
                            if let Err(e) = handle_client(stream, st).await {
                                warn!(error = %e, "IPC client handler error");
                            }
                        });
                    }
                    Err(e) => {
                        error!(error = %e, "ctl socket accept failed");
                    }
                }
            }
        }
    }

    // Refuse new GGG requests, then give already-dispatched ones a bounded chance to return so
    // their `Retry-After`/quota headers are applied and persisted before the process exits.
    // Wait as long as a request can take (the HTTP timeout); anything still unanswered after
    // that gets a conservative persisted pause instead of being forgotten.
    state.rate_limiter.begin_shutdown();
    let configured_timeout = Duration::from_secs(
        state.runtime.read().await.config.pricing.http_timeout_secs,
    );
    let http_timeout = state
        .rate_limiter
        .max_active_http_timeout()
        .map_or(configured_timeout, |active| active.max(configured_timeout));
    let env_drain_cap = std::env::var("POE_OVERLAY_SHUTDOWN_DRAIN_MAX_SECS")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok());
    let drain_budget = compute_shutdown_drain_budget(http_timeout, env_drain_cap);
    // Publish our actual drain deadline into `daemon.lock` so a restarted Hyprland session's new
    // daemon waits long enough even if config `http_timeout_secs` was lowered after these requests
    // were dispatched.
    let drain_until_unix_ms = now_unix_ms().saturating_add(
        (drain_budget + Duration::from_secs(4))
            .as_millis()
            .min(u64::MAX as u128) as u64,
    );
    write_lock_metadata(
        &mut daemon_lock,
        &DaemonLockMetadata {
            hypr_sig: own_hypr_sig.clone(),
            drain_until_unix_ms: Some(drain_until_unix_ms),
        },
    );
    if !state.rate_limiter.drain_in_flight(drain_budget).await {
        warn!(
            drain_budget_secs = drain_budget.as_secs(),
            "GGG requests still unanswered at shutdown; persisting a conservative pause"
        );
        state
            .rate_limiter
            .persist_unanswered_pause(SHUTDOWN_UNANSWERED_MIN_PAUSE.max(http_timeout));
    }
    // Seal rate-limit disk persistence before exiting so no lingering background task can
    // overwrite `ratelimit_deadlines.json` once `main` shuts down the runtime and releases `daemon_lock`.
    state.rate_limiter.seal_persistence();
    state.clipboard.disable().await;
    state.ui.shutdown().await;
    let _ = fs::remove_file(&ctl_path);
    let _ = fs::remove_file(&ui_path);
    Ok(daemon_lock)
}

/// Bound graceful shutdown draining so the daemon always finishes and persists a conservative
/// unanswered-request pause BEFORE systemd's `TimeoutStopSec` sends SIGKILL, even when the user
/// configures a larger `pricing.http_timeout_secs`.
fn compute_shutdown_drain_budget(http_timeout: Duration, env_cap_secs: Option<u64>) -> Duration {
    let cap_secs = env_cap_secs.unwrap_or(DEFAULT_SHUTDOWN_DRAIN_MAX_SECS).max(1);
    http_timeout
        .saturating_add(Duration::from_secs(1))
        .min(Duration::from_secs(cap_secs))
}

fn current_hyprland_signature() -> Option<String> {
    let sig = std::env::var("HYPRLAND_INSTANCE_SIGNATURE").ok()?;
    let sig = sig.trim();
    if sig.is_empty() || sig.contains('/') || sig.contains("..") {
        return None;
    }
    Some(sig.to_string())
}

fn current_xdg_runtime_dir() -> Option<PathBuf> {
    let xdg = std::env::var("XDG_RUNTIME_DIR").ok()?;
    let xdg = xdg.trim();
    if xdg.is_empty() || !Path::new(xdg).is_absolute() {
        return None;
    }
    Some(PathBuf::from(xdg))
}

fn hyprland_event_socket_for_sig(xdg_runtime_dir: &Path, sig: &str) -> Option<PathBuf> {
    if sig.is_empty()
        || sig.contains('/')
        || sig.contains("..")
        || !xdg_runtime_dir.is_absolute()
    {
        return None;
    }
    Some(xdg_runtime_dir.join("hypr").join(sig).join(".socket2.sock"))
}

/// Resolve Hyprland's per-instance event socket (`$XDG_RUNTIME_DIR/hypr/<sig>/.socket2.sock`).
fn hyprland_event_socket_path() -> Option<PathBuf> {
    let xdg = current_xdg_runtime_dir()?;
    let sig = current_hyprland_signature()?;
    hyprland_event_socket_for_sig(&xdg, &sig)
}

/// Drain Hyprland's `.socket2.sock` until EOF or error, then trigger graceful daemon shutdown so
/// the user-wide `daemon.lock` is released promptly when this Hyprland instance exits or restarts.
async fn watch_hyprland_socket2_until_exit(
    socket2_path: &Path,
    shutdown_tx: mpsc::UnboundedSender<()>,
) {
    match UnixStream::connect(socket2_path).await {
        Ok(mut stream) => {
            let mut buf = [0u8; 4096];
            loop {
                match stream.read(&mut buf).await {
                    Ok(0) => {
                        info!(
                            socket = %socket2_path.display(),
                            "Hyprland instance event socket closed; shutting down daemon"
                        );
                        break;
                    }
                    Ok(_) => {}
                    Err(e) => {
                        warn!(
                            error = %e,
                            socket = %socket2_path.display(),
                            "Hyprland instance event socket read failed; shutting down daemon"
                        );
                        break;
                    }
                }
            }
        }
        Err(e) => {
            warn!(
                error = %e,
                socket = %socket2_path.display(),
                "failed to connect to Hyprland instance event socket; shutting down daemon"
            );
        }
    }
    let _ = shutdown_tx.send(());
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct DaemonLockMetadata {
    #[serde(default)]
    hypr_sig: Option<String>,
    /// Unix timestamp (ms) until which an exiting daemon may hold `daemon.lock` while draining
    /// active in-flight GGG requests; a restarted session's daemon extends its handoff wait to
    /// cover this deadline (capped at `MAX_HANDOFF_WAIT`).
    #[serde(default)]
    drain_until_unix_ms: Option<u64>,
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Record lock-holder metadata in the locked `daemon.lock` file so a newly restarted Hyprland
/// session can tell whether the holder belongs to a dead compositor instance and how long that
/// instance's active GGG drain may take. Writes from offset 0 before truncating so concurrent
/// readers never see a zero-length file.
fn write_lock_metadata(file: &mut File, meta: &DaemonLockMetadata) {
    let Ok(bytes) = serde_json::to_vec(meta) else {
        return;
    };
    let _ = file.seek(SeekFrom::Start(0));
    if file.write_all(&bytes).is_ok() {
        let _ = file.set_len(bytes.len() as u64);
        let _ = file.flush();
    }
}

fn read_lock_metadata(file: &mut File) -> Option<DaemonLockMetadata> {
    let _ = file.seek(SeekFrom::Start(0));
    let mut raw = String::new();
    let _ = file.take(1024).read_to_string(&mut raw);
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(meta) = serde_json::from_str::<DaemonLockMetadata>(trimmed) {
        return Some(meta);
    }
    // Backward compatibility with legacy plain-text signature lockfiles.
    (!trimmed.starts_with('{')).then(|| DaemonLockMetadata {
        hypr_sig: Some(trimmed.to_string()),
        drain_until_unix_ms: None,
    })
}

/// Returns `true` when `holder_sig` belongs to a different Hyprland instance whose `.socket2.sock`
/// is already gone (meaning the previous Hyprland session exited/restarted and its daemon is only
/// finishing graceful shutdown drain before releasing `daemon.lock`).
async fn is_exiting_previous_hyprland_session(
    xdg_runtime_dir: Option<&Path>,
    holder_sig: Option<&str>,
    own_hypr_sig: Option<&str>,
) -> bool {
    let (Some(xdg), Some(holder), Some(own)) = (xdg_runtime_dir, holder_sig, own_hypr_sig) else {
        return false;
    };
    if holder == own {
        return false;
    }
    let Some(old_sock2) = hyprland_event_socket_for_sig(xdg, holder) else {
        return false;
    };
    UnixStream::connect(&old_sock2).await.is_err()
}

/// Acquire the user-wide exclusive flock on `daemon.lock`.
/// - If another daemon is running in the SAME session or in another STILL-LIVE Hyprland session,
///   fail immediately so two `RateLimiter` instances can never run concurrently.
/// - If the lock is held by a daemon from a DIFFERENT, ALREADY-EXITED Hyprland instance (e.g.
///   during a Hyprland restart while the old daemon drains in-flight GGG requests), wait cleanly
///   up to `max(handoff_timeout, holder.drain_until_unix_ms)` (capped at `MAX_HANDOFF_WAIT`) for
///   the old daemon to persist deadlines and release `daemon.lock`.
async fn acquire_exclusive_daemon_lock_with_handoff(
    lock_path: &Path,
    xdg_runtime_dir: Option<&Path>,
    own_hypr_sig: Option<&str>,
    handoff_timeout: Duration,
) -> Result<File> {
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .mode(0o600)
        .open(lock_path)
        .with_context(|| format!("failed to open lockfile {}", lock_path.display()))?;

    let started = Instant::now();
    let max_deadline = started + MAX_HANDOFF_WAIT;
    let base_deadline = (started + handoff_timeout).min(max_deadline);
    let mut effective_deadline = base_deadline;
    let mut last_meta = DaemonLockMetadata::default();
    let mut logged_handoff = false;
    loop {
        match file.try_lock() {
            Ok(()) => {
                write_lock_metadata(
                    &mut file,
                    &DaemonLockMetadata {
                        hypr_sig: own_hypr_sig.map(str::to_string),
                        drain_until_unix_ms: None,
                    },
                );
                return Ok(file);
            }
            Err(std::fs::TryLockError::WouldBlock) => {
                if let Some(meta) = read_lock_metadata(&mut file) {
                    if let Some(drain_until_ms) = meta.drain_until_unix_ms {
                        let rem_ms = drain_until_ms.saturating_sub(now_unix_ms());
                        let published_deadline =
                            (Instant::now() + Duration::from_millis(rem_ms)).min(max_deadline);
                        if published_deadline > effective_deadline {
                            effective_deadline = published_deadline;
                        }
                    }
                    last_meta = meta;
                }
                if Instant::now() < effective_deadline
                    && is_exiting_previous_hyprland_session(
                        xdg_runtime_dir,
                        last_meta.hypr_sig.as_deref(),
                        own_hypr_sig,
                    )
                    .await
                {
                    if !logged_handoff {
                        info!(
                            prev_session = last_meta.hypr_sig.as_deref().unwrap_or(""),
                            "waiting for previous Hyprland session's daemon to finish draining and release daemon.lock"
                        );
                        logged_handoff = true;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
                bail!(
                    "another poe-overlay daemon is already running (lock held at {})",
                    lock_path.display()
                );
            }
            Err(std::fs::TryLockError::Error(e)) => {
                return Err(e)
                    .with_context(|| format!("failed to lock {}", lock_path.display()));
            }
        }
    }
}

/// Non-blocking exclusive flock helper (used by unit tests).
#[cfg(test)]
fn acquire_exclusive_daemon_lock(lock_path: &Path) -> Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .mode(0o600)
        .open(lock_path)
        .with_context(|| format!("failed to open lockfile {}", lock_path.display()))?;

    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(std::fs::TryLockError::WouldBlock) => {
            bail!(
                "another poe-overlay daemon is already running (lock held at {})",
                lock_path.display()
            );
        }
        Err(std::fs::TryLockError::Error(e)) => {
            Err(e).with_context(|| format!("failed to lock {}", lock_path.display()))
        }
    }
}

async fn handle_client(stream: UnixStream, state: Arc<DaemonState>) -> Result<()> {
    let (reader, mut writer) = stream.into_split();
    let line = match read_bounded_request_line(reader).await {
        Ok(Some(line)) => line,
        Ok(None) => return Ok(()),
        Err(message) => {
            write_response(&mut writer, &ClientResponse::Error { message }).await?;
            return Ok(());
        }
    };

    let req: ClientRequest = match serde_json::from_str(&line) {
        Ok(r) => r,
        Err(e) => {
            let resp = ClientResponse::Error {
                message: format!("invalid request JSON: {e}"),
            };
            write_response(&mut writer, &resp).await?;
            return Ok(());
        }
    };

    let mut trigger_shutdown = false;
    let resp = match req {
        ClientRequest::PriceCheck {
            mode,
            raw_text,
            from_clipboard,
        } => handle_price_check(state.clone(), mode, raw_text, from_clipboard).await,
        ClientRequest::Hide => {
            let hide_gen = state.gen_coord.trigger_hide();
            state.ui.hide(hide_gen).await;
            ClientResponse::Ok {
                message: Some("hidden".into()),
            }
        }
        ClientRequest::Status => {
            let pricing = state.runtime.read().await.pricing.clone();
            let league = pricing.status_league_label().await;
            ClientResponse::Status(DaemonStatus {
                version: env!("CARGO_PKG_VERSION").to_string(),
                league,
                ui_connected: state.ui.is_connected().await,
                cache_entries: pricing.cache_len(),
                clipboard_seq: state.clipboard.current_seq(),
                rate_limit: pricing.rate_limit_status(),
            })
        }
        ClientRequest::ReloadConfig => {
            // Serializes the whole reload (file read → publish → renderer restart) so a slower
            // concurrent reload can never re-apply an older config or `GSK_RENDERER` last.
            let _reload = state.reload_lock.lock().await;
            reload_config(&state).await
        }
        ClientRequest::Quit => {
            trigger_shutdown = true;
            ClientResponse::Ok {
                message: Some("shutting down".into()),
            }
        }
    };

    // Always attempt to flush the response to the CLI BEFORE signalling the main loop to shut
    // down, but still trigger shutdown even if the client closed its socket right after Quit.
    let write_res = write_response(&mut writer, &resp).await;
    if trigger_shutdown {
        let _ = state.shutdown_tx.send(());
    }
    write_res?;
    Ok(())
}

async fn reload_config(state: &DaemonState) -> ClientResponse {
    let new_cfg = match Config::load() {
        Ok(cfg) => cfg,
        Err(e) => {
            return ClientResponse::Error {
                message: format!("failed to load config: {e}"),
            };
        }
    };
    let new_engine = match PricingEngine::new_with_shared(
        new_cfg.clone(),
        state.rate_limiter.clone(),
        state.cache.clone(),
        state.stats_store.clone(),
    ) {
        Ok(engine) => engine,
        Err(e) => {
            return ClientResponse::Error {
                message: format!("failed to reinit pricing engine: {e}"),
            };
        }
    };

    // Synchronize atomic runtime snapshot + clipboard watcher transition with capture_lock
    // so queued price checks never execute with mixed config/engine generations.
    // Carry over any previously confirmed auto-detected league when `(realm, league)` is unchanged
    // so fresh PriceCache entries stay readable offline after a non-league reload (e.g. renderer).
    let (new_renderer, creds_changed) = {
        let _cap = state.capture_lock.lock().await;
        let (prev_league, creds_changed) = {
            let prev = state.runtime.read().await;
            let changed = prev.config.poesessid != new_cfg.poesessid;
            let league = prev.pricing.export_resolved_league().await;
            (league, changed)
        };
        new_engine.import_resolved_league(prev_league).await;
        let copy_mode = new_cfg.clipboard.copy_mode;
        let renderer = new_cfg.overlay.renderer.clone();
        *state.runtime.write().await = RuntimeConfigSnapshot {
            config: new_cfg,
            pricing: Arc::new(new_engine),
        };
        if copy_mode == CopyMode::SendShortcut {
            state.clipboard.enable().await;
        } else {
            state.clipboard.disable().await;
            state.send_shortcut_guard.lock().unwrap().clear();
        }
        (renderer, creds_changed)
    };
    // When `POESESSID` changes or is removed on reload, immediately cancel any unsent requests
    // still waiting on rate limits in the previous `PricingEngine` generation so the old cookie
    // is never sent after `ipc reload` (already-dispatched requests still finish and record GGG
    // rate-limit headers normally).
    if creds_changed {
        let cancel_gen = state.gen_coord.trigger_hide();
        state.ui.hide(cancel_gen).await;
    }
    state.ui.update_renderer(new_renderer).await;

    ClientResponse::Ok {
        message: Some("config reloaded".into()),
    }
}

/// Clipboard read held under `capture_lock` that aborts as soon as the check is invalidated by
/// `Hide` or a newer hotkey: dropping the read kills `wl-paste` (`kill_on_drop`), releases the
/// lock for the next check, and never consumes a newer one-shot selection.
async fn read_clipboard_unless_invalidated(
    state: &DaemonState,
    token: CheckToken,
) -> Option<Result<String>> {
    tokio::select! {
        biased;
        _ = state.gen_coord.invalidated(token) => None,
        res = read_clipboard_text() => Some(res),
    }
}

/// Read one newline-terminated request within `MAX_IPC_REQUEST_BYTES` and `IPC_READ_TIMEOUT`.
/// `Ok(None)` means the client closed (or stalled) without sending a request.
async fn read_bounded_request_line<R: tokio::io::AsyncRead + Unpin>(
    reader: R,
) -> std::result::Result<Option<String>, String> {
    let mut limited = BufReader::new(reader.take(MAX_IPC_REQUEST_BYTES));
    let mut line = String::new();
    let read = tokio::time::timeout(IPC_READ_TIMEOUT, limited.read_line(&mut line)).await;
    match read {
        Err(_) => Ok(None),
        Ok(Err(e)) => Err(format!("failed to read request: {e}")),
        Ok(Ok(0)) => Ok(None),
        Ok(Ok(n)) if !line.ends_with('\n') && n as u64 >= MAX_IPC_REQUEST_BYTES => Err(format!(
            "request exceeds {MAX_IPC_REQUEST_BYTES} bytes"
        )),
        Ok(Ok(_)) => Ok(Some(line)),
    }
}

async fn write_response(
    writer: &mut tokio::net::unix::OwnedWriteHalf,
    resp: &ClientResponse,
) -> Result<()> {
    let out = encode_bounded_response(resp)?;
    tokio::time::timeout(IPC_WRITE_TIMEOUT, async {
        writer.write_all(out.as_bytes()).await?;
        writer.shutdown().await
    })
    .await
    .context("IPC client stopped reading; dropping connection")??;
    Ok(())
}

/// Serialize one response line, replacing anything over `MAX_IPC_RESPONSE_BYTES`.
fn encode_bounded_response(resp: &ClientResponse) -> Result<String> {
    let mut out = serde_json::to_string(resp)?;
    if out.len() >= MAX_IPC_RESPONSE_BYTES {
        out = serde_json::to_string(&ClientResponse::Error {
            message: format!("response exceeds {MAX_IPC_RESPONSE_BYTES} bytes"),
        })?;
    }
    out.push('\n');
    Ok(out)
}

async fn verify_focus_unchanged(expected_address: &str) -> Result<bool> {
    let now_active = hypr::get_active_window().await?;
    Ok(now_active.address == expected_address)
}

async fn handle_price_check(
    state: Arc<DaemonState>,
    mode: Option<SearchMode>,
    raw_text: Option<String>,
    from_clipboard: bool,
) -> ClientResponse {
    if raw_text.is_none() {
        let debounce_ms = state.runtime.read().await.config.clipboard.debounce_ms;
        let mut last = state.last_trigger.lock().await;
        if let Some(prev) = *last
            && prev.elapsed() < Duration::from_millis(debounce_ms)
        {
            return ClientResponse::Ok {
                message: Some("debounced".into()),
            };
        }
        *last = Some(Instant::now());
    }

    let check_token = state.gen_coord.begin_check();

    let (item_text, verified_active, snapshot) = if let Some(text) = raw_text {
        let snapshot = state.runtime.read().await.clone();
        (text, None, snapshot)
    } else {
        // Acquire capture_lock FIRST, then snapshot `(Config, PricingEngine)` atomically so
        // ReloadConfig transitions never mix settings from two generations in one price-check.
        let _cap = state.capture_lock.lock().await;
        if !state.gen_coord.is_check_still_valid(check_token) {
            return ClientResponse::Ok {
                message: Some("cancelled".into()),
            };
        }
        let snapshot = state.runtime.read().await.clone();
        let cfg = &snapshot.config;

        if from_clipboard || cfg.clipboard.copy_mode == CopyMode::Manual {
            let enforce_focus = !from_clipboard && !cfg.ignore_focus_guard;
            let active_opt = if enforce_focus {
                match hypr::get_active_window().await {
                    Ok(w)
                        if hypr::is_game_focused(&w, &cfg.game_window_classes)
                            && !w.address.is_empty() =>
                    {
                        Some(w)
                    }
                    Ok(w) => {
                        debug!(class = %w.class, "ignoring manual price-check: PoE 2 not focused");
                        return ClientResponse::Ok {
                            message: Some(format!("ignored (active window: {})", w.class)),
                        };
                    }
                    Err(e) => {
                        return ClientResponse::Error {
                            message: format!("failed to query active window: {e}"),
                        };
                    }
                }
            } else {
                None
            };

            let text = match read_clipboard_unless_invalidated(&state, check_token).await {
                Some(Ok(t)) => t,
                Some(Err(e)) => {
                    return ClientResponse::Error {
                        message: format!("clipboard read failed: {e}"),
                    };
                }
                None => {
                    return ClientResponse::Ok {
                        message: Some("cancelled".into()),
                    };
                }
            };

            if let Some(ref expected) = active_opt {
                match verify_focus_unchanged(&expected.address).await {
                    Ok(true) => {}
                    Ok(false) => {
                        debug!(
                            "cancelling manual price-check: window lost focus during clipboard read"
                        );
                        return ClientResponse::Ok {
                            message: Some("cancelled (focus changed)".into()),
                        };
                    }
                    Err(e) => {
                        return ClientResponse::Error {
                            message: format!("post-read focus verification failed: {e}"),
                        };
                    }
                }
            }

            (text, active_opt, snapshot)
        } else {
            // Opt-in best-effort `send_shortcut` mode: fail fast if watcher is not yet ready.
            if state.clipboard.ready_checkpoint().is_none() {
                warn!("clipboard watcher is not ready; skipping sendshortcut");
                return ClientResponse::Ok {
                    message: Some("clipboard watcher starting; try again".into()),
                };
            }

            let active_win = match hypr::get_active_window().await {
                Ok(w) => w,
                Err(e) => {
                    return ClientResponse::Error {
                        message: format!("failed to query active window: {e}"),
                    };
                }
            };

            if !cfg.ignore_focus_guard
                && !hypr::is_game_focused(&active_win, &cfg.game_window_classes)
            {
                debug!(
                    class = %active_win.class,
                    "ignoring price-check: active window is not PoE 2"
                );
                return ClientResponse::Ok {
                    message: Some(format!("ignored (active window: {})", active_win.class)),
                };
            }

            let target_address = active_win.address.clone();
            if target_address.is_empty() {
                return ClientResponse::Ok {
                    message: Some("ignored (active window has no address)".into()),
                };
            }

            if !state.gen_coord.is_check_still_valid(check_token) {
                return ClientResponse::Ok {
                    message: Some("cancelled".into()),
                };
            }

            // `send_shortcut` is best-effort: event ordering narrows, but cannot prove, that the
            // captured selection came from the game. `copy_mode = "manual"` is the strict mode.
            //
            // 1. Run a bounded `wl_display::sync` barrier while disarmed so every pre-existing
            //    compositor selection (including partial/split wire messages) is flushed and
            //    destroyed without calling `offer.receive`.
            let Some((watch_epoch, _seq_after_barrier)) = state
                .clipboard
                .sync_checkpoint_within(MAX_PRE_DISPATCH_BARRIER)
                .await
            else {
                warn!("clipboard subscriber sync failed or timed out; skipping sendshortcut");
                return ClientResponse::Ok {
                    message: Some(
                        "clipboard subscriber unavailable or busy; press Ctrl+C manually".into(),
                    ),
                };
            };

            // 2. If an earlier `send_shortcut` to this same window timed out without any
            //    subsequent post-dispatch text offer, refuse auto-copy and prompt manual Ctrl+C.
            if state
                .send_shortcut_guard
                .lock()
                .unwrap()
                .check_and_clear_for_dispatch(&target_address, state.clipboard.latest_text_offer())
                .is_err()
            {
                warn!(
                    address = %target_address,
                    "skipping sendshortcut: previous timed-out copy is still unconfirmed"
                );
                if let Some(req_gen) = state.gen_coord.commit_check(check_token) {
                    let placement = resolve_placement(cfg, Some(&active_win)).await;
                    let err_hide = cfg.overlay.auto_hide_secs.min(6);
                    let expires_at =
                        (err_hide > 0).then(|| Instant::now() + Duration::from_secs(err_hide));
                    let cmd = UiCommand::ShowError {
                        request_id: req_gen,
                        title: "Auto-copy paused".into(),
                        message: "Previous Ctrl+C timed out and may still be pending. Press Ctrl+C in PoE 2 manually (or switch to copy_mode = \"manual\").".into(),
                        placement,
                        opacity: cfg.overlay.opacity,
                        auto_hide_secs: err_hide,
                    };
                    state.ui.deliver_for_gen(req_gen, cmd, expires_at).await;
                }
                return ClientResponse::Ok {
                    message: Some(
                        "previous auto-copy unconfirmed; press Ctrl+C manually".into(),
                    ),
                };
            }

            // 3. Hyprland has no atomic "send only if focused" dispatch, so run the final focus
            //    verification AFTER the Wayland sync barrier, as the VERY LAST await before
            //    arming capture and injecting Ctrl+C, then re-check request validity.
            if !cfg.ignore_focus_guard {
                match verify_focus_unchanged(&target_address).await {
                    Ok(true) => {}
                    Ok(false) => {
                        return ClientResponse::Ok {
                            message: Some("cancelled (focus changed)".into()),
                        };
                    }
                    Err(e) => {
                        return ClientResponse::Error {
                            message: format!("pre-dispatch focus verification failed: {e}"),
                        };
                    }
                }
            }
            if !state.gen_coord.is_check_still_valid(check_token) {
                return ClientResponse::Ok {
                    message: Some("cancelled".into()),
                };
            }

            // 4. Wake the local Wayland subscriber thread to drain any events already buffered in
            //    the kernel Wayland socket (`MSG_DONTWAIT`, zero compositor roundtrip) while still
            //    disarmed, then arm capture RIGHT before `sendshortcut`.
            //
            // Separate display cancellation from capture completion: once Ctrl+C has been handed
            // to `hyprctl`, hold `capture_lock` until either the game's selection arrives (and is
            // discarded if this check was invalidated) or `copy_timeout_ms` elapses, so a delayed
            // Ctrl+C from this check cannot spoof the next hotkey's capture.
            let maybe_event = {
                let Some((capture_arm, _seq_at_arm)) = state
                    .clipboard
                    .arm_capture_at_dispatch(watch_epoch, Duration::from_millis(50))
                    .await
                else {
                    warn!("clipboard subscriber reconnected or busy before dispatch; skipping sendshortcut");
                    return ClientResponse::Ok {
                        message: Some(
                            "clipboard subscriber unavailable or reconnected; try again or press Ctrl+C manually"
                                .into(),
                        ),
                    };
                };
                let mut capture_arm = Some(capture_arm);
                // Re-verify focus AFTER `arm_capture_at_dispatch` so a focus change during the
                // arm wait cannot still inject Ctrl+C; immediately drop `capture_arm` on any
                // focus change, error, or check invalidation.
                if !cfg.ignore_focus_guard {
                    match verify_focus_unchanged(&target_address).await {
                        Ok(true) => {}
                        Ok(false) => {
                            capture_arm.take();
                            return ClientResponse::Ok {
                                message: Some("cancelled (focus changed)".into()),
                            };
                        }
                        Err(e) => {
                            capture_arm.take();
                            return ClientResponse::Error {
                                message: format!("pre-dispatch focus verification failed: {e}"),
                            };
                        }
                    }
                }
                if !state.gen_coord.is_check_still_valid(check_token) {
                    capture_arm.take();
                    return ClientResponse::Ok {
                        message: Some("cancelled".into()),
                    };
                }
                // Synchronously advance `seq_before_dispatch` right after the final focus check
                // (zero `.await` before `sendshortcut`) so any unrelated selection that arrived
                // during the focus check is also excluded from `wait_for_fresh_event`.
                let Some(seq_before_dispatch) = capture_arm
                    .as_ref()
                    .and_then(|arm| state.clipboard.advance_arm_min_seq(arm))
                else {
                    capture_arm.take();
                    return ClientResponse::Ok {
                        message: Some(
                            "clipboard subscriber unavailable or reconnected; try again or press Ctrl+C manually"
                                .into(),
                        ),
                    };
                };
                if let Err(e) = hypr::send_copy_shortcut_to_address(&target_address).await {
                    // Explicit dispatcher rejection (`Rejected`, e.g. window disappeared or
                    // non-"ok" reply) means no Ctrl+C was dispatched, so do not poison the guard.
                    // Only transport/timeout failures (`Uncertain`) leave a potentially pending Ctrl+C.
                    if matches!(e, hypr::SendShortcutError::Uncertain(_)) {
                        state.send_shortcut_guard.lock().unwrap().record_outcome(
                            target_address.clone(),
                            watch_epoch,
                            seq_before_dispatch,
                            state.clipboard.latest_text_offer(),
                            false,
                        );
                    }
                    return ClientResponse::Error {
                        message: format!("sendshortcut failed: {e}"),
                    };
                }
                let copy_timeout = Duration::from_millis(cfg.clipboard.copy_timeout_ms);
                let wait_started = Instant::now();
                let mut wait_fut = std::pin::pin!(state.clipboard.wait_for_fresh_event(
                    watch_epoch,
                    seq_before_dispatch,
                    copy_timeout,
                ));
                let result = tokio::select! {
                    biased;
                    ev = &mut wait_fut => ev,
                    _ = state.gen_coord.invalidated(check_token) => {
                        // Disarm payload transfer immediately so no unrelated paste-once is read,
                        // then hold `capture_lock` for the full remaining `copy_timeout` window
                        // because an arbitrary intermediate Wayland event (e.g. `selection(NULL)`)
                        // does not prove the game's in-flight Ctrl+C has already landed.
                        capture_arm.take();
                        let remaining = copy_timeout.saturating_sub(wait_started.elapsed());
                        if !remaining.is_zero() {
                            tokio::time::sleep(remaining).await;
                        }
                        None
                    }
                };
                state.send_shortcut_guard.lock().unwrap().record_outcome(
                    target_address.clone(),
                    watch_epoch,
                    seq_before_dispatch,
                    state.clipboard.latest_text_offer(),
                    result.is_some(),
                );
                result
            };

            if !state.gen_coord.is_check_still_valid(check_token) {
                return ClientResponse::Ok {
                    message: Some("cancelled".into()),
                };
            }

            match maybe_event {
                Some(ev) => {
                    if !cfg.ignore_focus_guard {
                        match verify_focus_unchanged(&target_address).await {
                            Ok(true) => {}
                            Ok(false) => {
                                return ClientResponse::Ok {
                                    message: Some("cancelled (focus changed)".into()),
                                };
                            }
                            Err(e) => {
                                return ClientResponse::Error {
                                    message: format!("post-copy focus verification failed: {e}"),
                                };
                            }
                        }
                    }
                    if state.clipboard.ready_checkpoint() != Some((ev.epoch, ev.seq)) {
                        debug!(
                            captured_epoch = ev.epoch,
                            captured_seq = ev.seq,
                            latest_checkpoint = ?state.clipboard.ready_checkpoint(),
                            "discarding clipboard capture: watcher restarted or selection changed mid-flight"
                        );
                        return ClientResponse::Ok {
                            message: Some("cancelled (clipboard changed)".into()),
                        };
                    }
                    (ev.text, Some(active_win), snapshot)
                }
                None if cfg.clipboard.fallback_to_existing_item => {
                    let text = match read_clipboard_unless_invalidated(&state, check_token).await {
                        Some(Ok(t)) => t,
                        Some(Err(e)) => {
                            return ClientResponse::Error {
                                message: format!("clipboard read failed: {e}"),
                            };
                        }
                        None => {
                            return ClientResponse::Ok {
                                message: Some("cancelled".into()),
                            };
                        }
                    };
                    if !cfg.ignore_focus_guard {
                        match verify_focus_unchanged(&target_address).await {
                            Ok(true) => {}
                            Ok(false) => {
                                return ClientResponse::Ok {
                                    message: Some("cancelled (focus changed)".into()),
                                };
                            }
                            Err(e) => {
                                return ClientResponse::Error {
                                    message: format!(
                                        "post-fallback focus verification failed: {e}"
                                    ),
                                };
                            }
                        }
                    }
                    (text, Some(active_win), snapshot)
                }
                None => {
                    debug!(
                        "no fresh clipboard event after sendshortcut (cursor probably not over item)"
                    );
                    return ClientResponse::Ok {
                        message: Some("no item copied".into()),
                    };
                }
            }
        }
    };

    let cfg = snapshot.config;
    let pricing = snapshot.pricing;

    if !is_poe_item_text(&item_text) {
        return ClientResponse::Ok {
            message: Some("clipboard is not a PoE 2 item".into()),
        };
    }

    let item = match parse_item(&item_text) {
        Ok(i) => i,
        Err(e) => {
            return ClientResponse::Error {
                message: format!("item parse failed: {e}"),
            };
        }
    };

    let Some(req_gen) = state.gen_coord.commit_check(check_token) else {
        debug!(
            ?check_token,
            "cancelling price-check: Hide or newer hotkey intervened during capture"
        );
        return ClientResponse::Ok {
            message: Some("cancelled".into()),
        };
    };

    let placement = resolve_placement(&cfg, verified_active.as_ref()).await;
    // Show loading card and reply to IPC immediately using the local league label;
    // any network league discovery happens once inside the background `price_item` task.
    let initial_league = pricing.status_league_label().await;

    let loading_cmd = UiCommand::ShowLoading {
        request_id: req_gen,
        item: item.clone(),
        placement: placement.clone(),
        league: initial_league,
        opacity: cfg.overlay.opacity,
        auto_hide_secs: cfg.overlay.auto_hide_secs,
    };
    // The loading card obeys the same auto-hide deadline (also on replay after a UI restart), so a
    // long Retry-After backoff never pins the overlay above the game.
    let loading_expires_at = (cfg.overlay.auto_hide_secs > 0)
        .then(|| Instant::now() + Duration::from_secs(cfg.overlay.auto_hide_secs));
    state
        .ui
        .deliver_for_gen(req_gen, loading_cmd, loading_expires_at)
        .await;

    // Bounded: the title comes from client-supplied `raw_text`.
    let title_for_resp: String = item.display_title().chars().take(120).collect();

    let st = state.clone();
    tokio::spawn(async move {
        let cancel = RequestCancel::new(req_gen, st.gen_coord.subscribe());
        match pricing.price_item(&item, mode, &cancel).await {
            Ok(price) => {
                if !st.gen_coord.is_current_active_gen(req_gen) {
                    debug!(req_gen, "dropping stale ShowPrice response");
                    return;
                }
                let rl = pricing.rate_limit_status();
                let expires_at = (cfg.overlay.auto_hide_secs > 0)
                    .then(|| Instant::now() + Duration::from_secs(cfg.overlay.auto_hide_secs));
                let cmd = UiCommand::ShowPrice {
                    request_id: req_gen,
                    item,
                    price,
                    placement,
                    rate_limit: rl,
                    opacity: cfg.overlay.opacity,
                    auto_hide_secs: cfg.overlay.auto_hide_secs,
                };
                st.ui.deliver_for_gen(req_gen, cmd, expires_at).await;
            }
            Err(e) if e.is::<PricingError>() => {
                debug!(req_gen, "price lookup cancelled before completion");
            }
            Err(e) => {
                warn!(error = %e, item = %item.base_type, "price lookup failed");
                if !st.gen_coord.is_current_active_gen(req_gen) {
                    debug!(req_gen, "dropping stale ShowError response");
                    return;
                }
                let err_hide = cfg.overlay.auto_hide_secs.min(8);
                let expires_at =
                    (err_hide > 0).then(|| Instant::now() + Duration::from_secs(err_hide));
                let cmd = UiCommand::ShowError {
                    request_id: req_gen,
                    title: item.display_title(),
                    message: e.to_string(),
                    placement,
                    opacity: cfg.overlay.opacity,
                    auto_hide_secs: cfg.overlay.auto_hide_secs,
                };
                st.ui.deliver_for_gen(req_gen, cmd, expires_at).await;
            }
        }
    });

    ClientResponse::Ok {
        message: Some(format!("checking {title_for_resp}")),
    }
}

async fn resolve_placement(
    cfg: &Config,
    known_active: Option<&hypr::ActiveWindow>,
) -> OverlayPlacement {
    let (monitors_res, cursor_res) = tokio::join!(hypr::get_monitors(), hypr::get_cursor_pos());
    let monitors = monitors_res.unwrap_or_default();
    let cursor = cursor_res.ok();
    let fetched_active = if known_active.is_none() {
        hypr::get_active_window().await.ok()
    } else {
        None
    };
    let active_ref = known_active.or(fetched_active.as_ref());

    hypr::compute_placement(
        &monitors,
        cursor,
        active_ref,
        cfg.overlay.panel_width,
        cfg.overlay.panel_height,
        cfg.overlay.offset_x,
        cfg.overlay.offset_y,
        cfg.overlay.fallback_corner,
    )
    // `hyprctl monitors` failed: let the UI anchor the configured corner on its chosen
    // `GdkMonitor` from the measured card size.
    .unwrap_or(OverlayPlacement {
        monitor_name: String::new(),
        margin_left: 24,
        margin_top: 24,
        is_fallback: true,
        anchor_corner: Some(cfg.overlay.fallback_corner),
    })
}

struct UiConn {
    id: u64,
    tx: mpsc::UnboundedSender<String>,
    /// Set once the UI answered a heartbeat from its GTK main loop; a connected socket alone
    /// does not prove the UI is healthy.
    responsive: Arc<AtomicBool>,
}

struct ActiveOverlay {
    req_gen: u64,
    cmd: UiCommand,
    expires_at: Option<Instant>,
}

impl ActiveOverlay {
    fn replay_command_if_live(&self, now: Instant) -> Option<UiCommand> {
        let Some(exp) = self.expires_at else {
            return Some(self.cmd.clone());
        };
        if now >= exp {
            return None;
        }
        let rem_secs = exp.saturating_duration_since(now).as_secs().max(1);
        let mut cmd = self.cmd.clone();
        match &mut cmd {
            UiCommand::ShowPrice { auto_hide_secs, .. }
            | UiCommand::ShowError { auto_hide_secs, .. }
            | UiCommand::ShowLoading { auto_hide_secs, .. } => {
                *auto_hide_secs = rem_secs;
            }
            _ => {}
        }
        Some(cmd)
    }
}

#[derive(Default)]
struct UiState {
    conn: Option<UiConn>,
    last_active_cmd: Option<ActiveOverlay>,
}

struct SupervisedChild {
    id: u64,
    /// `true` = force immediate SIGKILL (hung before connect); `false` = wait briefly for Quit.
    stop_tx: Option<oneshot::Sender<bool>>,
    done_rx: watch::Receiver<bool>,
}

/// Manages the separate `poe-overlay-ui` process, supervising child exit even if the UI crashes
/// or hangs BEFORE connecting to `ui.sock`, handling renderer reloads, clean shutdown, and atomic replay.
#[derive(Clone)]
struct UiSupervisor {
    ui_sock_path: PathBuf,
    renderer: Arc<RwLock<String>>,
    gen_tx: Arc<watch::Sender<u64>>,
    conn_seq: Arc<AtomicU64>,
    child_seq: Arc<AtomicU64>,
    connect_failures: Arc<AtomicU32>,
    retry_scheduled: Arc<AtomicBool>,
    shutting_down: Arc<AtomicBool>,
    state: Arc<Mutex<UiState>>,
    child: Arc<Mutex<Option<SupervisedChild>>>,
}

impl UiSupervisor {
    fn new(ui_sock_path: PathBuf, renderer: String, gen_tx: Arc<watch::Sender<u64>>) -> Self {
        Self {
            ui_sock_path,
            renderer: Arc::new(RwLock::new(renderer)),
            gen_tx,
            conn_seq: Arc::new(AtomicU64::new(1)),
            child_seq: Arc::new(AtomicU64::new(1)),
            connect_failures: Arc::new(AtomicU32::new(0)),
            retry_scheduled: Arc::new(AtomicBool::new(false)),
            shutting_down: Arc::new(AtomicBool::new(false)),
            state: Arc::new(Mutex::new(UiState::default())),
            child: Arc::new(Mutex::new(None)),
        }
    }

    async fn update_renderer(&self, new_renderer: String) {
        let changed = {
            let mut r = self.renderer.write().await;
            if *r != new_renderer {
                *r = new_renderer.clone();
                true
            } else {
                false
            }
        };
        if changed {
            info!(renderer = %new_renderer, "overlay renderer updated via reload; restarting UI");
            self.restart_child().await;
        }
    }

    async fn stop_child_handle(mut sup_child: SupervisedChild, force_kill: bool) {
        if let Some(stop_tx) = sup_child.stop_tx.take() {
            let _ = stop_tx.send(force_kill);
        }
        let mut done = sup_child.done_rx;
        let _ = tokio::time::timeout(Duration::from_millis(800), async move {
            while !*done.borrow() {
                if done.changed().await.is_err() {
                    break;
                }
            }
        })
        .await;
    }

    async fn stop_child_by_id(&self, target_child_id: u64, force_kill: bool) {
        let existing = {
            let mut cg = self.child.lock().await;
            if cg.as_ref().is_some_and(|c| c.id == target_child_id) {
                cg.take()
            } else {
                None
            }
        };
        if let Some(sup_child) = existing {
            Self::stop_child_handle(sup_child, force_kill).await;
        }
    }

    async fn stop_current_child(&self) {
        {
            let mut st = self.state.lock().await;
            if let Some(conn) = st.conn.as_ref()
                && let Ok(mut line) = serde_json::to_string(&UiCommand::Quit)
            {
                line.push('\n');
                let _ = conn.tx.send(line);
            }
            st.conn = None;
        }

        let existing = { self.child.lock().await.take() };
        if let Some(sup_child) = existing {
            Self::stop_child_handle(sup_child, false).await;
        }
    }

    async fn restart_child(&self) {
        self.stop_current_child().await;
        if !self.shutting_down.load(Ordering::SeqCst) {
            self.ensure_running().await;
        }
    }

    async fn has_live_card(&self) -> bool {
        let mut st = self.state.lock().await;
        let now = Instant::now();
        match st.last_active_cmd.as_ref() {
            Some(active)
                if active.req_gen == *self.gen_tx.borrow()
                    && active.replay_command_if_live(now).is_some() =>
            {
                true
            }
            Some(_) => {
                st.last_active_cmd = None;
                false
            }
            None => false,
        }
    }

    fn spawn_accept_loop(&self, listener: UnixListener) {
        let supervisor = self.clone();

        tokio::spawn(async move {
            loop {
                match listener.accept().await {
                    Ok((stream, _)) => {
                        let conn_id = supervisor.conn_seq.fetch_add(1, Ordering::SeqCst);
                        info!(conn_id, "poe-overlay-ui connected");
                        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel::<String>();
                        let responsive = Arc::new(AtomicBool::new(false));

                        {
                            let mut st = supervisor.state.lock().await;
                            let current_gen = *supervisor.gen_tx.borrow();
                            let now = Instant::now();
                            let replay_line = match st.last_active_cmd.as_ref() {
                                Some(active) if active.req_gen == current_gen => {
                                    match active.replay_command_if_live(now) {
                                        Some(cmd) => serde_json::to_string(&cmd).ok().map(|mut l| {
                                            l.push('\n');
                                            l
                                        }),
                                        None => {
                                            st.last_active_cmd = None;
                                            None
                                        }
                                    }
                                }
                                _ => None,
                            };
                            if let Some(line) = replay_line {
                                let _ = cmd_tx.send(line);
                            }
                            st.conn = Some(UiConn {
                                id: conn_id,
                                tx: cmd_tx,
                                responsive: responsive.clone(),
                            });
                        }

                        // Only reset retry backoff AFTER this UI connection remains healthy for a
                        // stability window (not immediately on accept), preventing an infinite
                        // reconnect-and-crash loop when the UI crashes while handling replayed cards.
                        supervisor.spawn_stability_reset(conn_id, Duration::from_secs(5));

                        let (reader, mut writer) = stream.into_split();
                        let sup_cleanup = supervisor.clone();
                        // The child that owns this connection; recovery must never touch a
                        // replacement spawned later (e.g. by ReloadConfig).
                        let child_at_accept = supervisor.child.lock().await.as_ref().map(|c| c.id);

                        tokio::spawn(async move {
                            let mut read_lines = BufReader::new(reader).lines();
                            // The UI answers `Ping` from its GTK main loop, so a live socket with a
                            // hung main loop is detected and the child restarted.
                            let mut heartbeat = tokio::time::interval(UI_HEARTBEAT_INTERVAL);
                            heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                            let mut last_pong = Instant::now();
                            let mut unresponsive = false;
                            let ping_line = serde_json::to_string(&UiCommand::Ping)
                                .map(|mut l| {
                                    l.push('\n');
                                    l
                                })
                                .unwrap_or_default();
                            loop {
                                tokio::select! {
                                    maybe_cmd = cmd_rx.recv() => {
                                        let Some(line) = maybe_cmd else { break };
                                        // Bounded so a hung UI with a full socket buffer cannot
                                        // stall this task, which is also the heartbeat watchdog.
                                        let write = tokio::time::timeout(
                                            UI_HEARTBEAT_INTERVAL,
                                            writer.write_all(line.as_bytes()),
                                        )
                                        .await;
                                        match write {
                                            Ok(Ok(())) => {}
                                            Ok(Err(e)) => {
                                                warn!(conn_id, error = %e, "failed writing to poe-overlay-ui");
                                                break;
                                            }
                                            Err(_) => {
                                                warn!(conn_id, "write to poe-overlay-ui timed out; restarting UI");
                                                unresponsive = true;
                                                break;
                                            }
                                        }
                                    }
                                    read_res = read_lines.next_line() => {
                                        match read_res {
                                            Ok(Some(msg)) if msg.trim() == UI_PONG => {
                                                last_pong = Instant::now();
                                                responsive.store(true, Ordering::SeqCst);
                                            }
                                            Ok(Some(msg)) => debug!(conn_id, msg = %msg, "message from UI"),
                                            Ok(None) | Err(_) => break,
                                        }
                                    }
                                    _ = heartbeat.tick() => {
                                        if last_pong.elapsed() > UI_HEARTBEAT_TIMEOUT {
                                            warn!(conn_id, "poe-overlay-ui main loop unresponsive; restarting UI");
                                            unresponsive = true;
                                            break;
                                        }
                                        let write = tokio::time::timeout(
                                            UI_HEARTBEAT_INTERVAL,
                                            writer.write_all(ping_line.as_bytes()),
                                        )
                                        .await;
                                        if !matches!(write, Ok(Ok(()))) {
                                            warn!(conn_id, "failed writing heartbeat to poe-overlay-ui");
                                            unresponsive = true;
                                            break;
                                        }
                                    }
                                }
                            }
                            info!(conn_id, "poe-overlay-ui disconnected");
                            {
                                let mut st = sup_cleanup.state.lock().await;
                                if st.conn.as_ref().is_some_and(|c| c.id == conn_id) {
                                    st.conn = None;
                                }
                            }
                            if unresponsive {
                                // Force-kill only the child behind this connection (a stuck main
                                // loop never processes Quit), then respawn unless a healthy
                                // replacement is already connected; the live card is replayed.
                                if let Some(child_id) = child_at_accept {
                                    sup_cleanup.stop_child_by_id(child_id, true).await;
                                }
                                // Same bounded backoff as a crash, so a card that hangs GTK
                                // every time cannot drive an endless respawn loop.
                                if !sup_cleanup.shutting_down.load(Ordering::SeqCst)
                                    && sup_cleanup.has_live_card().await
                                {
                                    sup_cleanup.schedule_backoff_retry();
                                }
                            }
                        });
                    }
                    Err(e) => {
                        if supervisor.shutting_down.load(Ordering::SeqCst) {
                            break;
                        }
                        warn!(error = %e, "ui socket accept error");
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }
                }
            }
        });
    }

    async fn is_connected(&self) -> bool {
        self.state
            .lock()
            .await
            .conn
            .as_ref()
            .is_some_and(|c| !c.tx.is_closed())
    }

    /// Still the current connection AND confirmed responsive by a heartbeat reply.
    async fn is_conn_still_active(&self, conn_id: u64) -> bool {
        self.state.lock().await.conn.as_ref().is_some_and(|c| {
            c.id == conn_id && !c.tx.is_closed() && c.responsive.load(Ordering::SeqCst)
        })
    }

    fn spawn_stability_reset(&self, conn_id: u64, stability_window: Duration) {
        let sup = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(stability_window).await;
            if sup.is_conn_still_active(conn_id).await {
                sup.connect_failures.store(0, Ordering::SeqCst);
                debug!(conn_id, "poe-overlay-ui connection verified stable; reset retry counter");
            }
        });
    }

    fn ensure_running(&self) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        Box::pin(self.ensure_running_inner())
    }

    async fn ensure_running_inner(&self) {
        if self.shutting_down.load(Ordering::SeqCst) || self.is_connected().await {
            return;
        }

        let mut child_guard = self.child.lock().await;
        if let Some(existing) = child_guard.as_ref() {
            if !*existing.done_rx.borrow() {
                let existing_id = existing.id;
                let existing_done = existing.done_rx.clone();
                drop(child_guard);
                if self
                    .wait_until_connected(Duration::from_millis(1200), Some(existing_done))
                    .await
                {
                    return;
                }
                if self.shutting_down.load(Ordering::SeqCst) || self.is_connected().await {
                    return;
                }
                // Existing child never connected before deadline — terminate specifically that
                // hung instance and proceed to spawn a fresh one.
                warn!(
                    child_id = existing_id,
                    "existing poe-overlay-ui hung before connecting; terminating"
                );
                self.stop_child_by_id(existing_id, true).await;
                child_guard = self.child.lock().await;
                if self.shutting_down.load(Ordering::SeqCst)
                    || self.is_connected().await
                    || child_guard
                        .as_ref()
                        .is_some_and(|c| !*c.done_rx.borrow())
                {
                    return;
                }
            }
            *child_guard = None;
        }

        let renderer = self.renderer.read().await.clone();
        let bin = find_ui_binary();
        let mut cmd = Command::new(&bin);
        cmd.arg("--socket")
            .arg(&self.ui_sock_path)
            .arg("--parent-pid")
            .arg(std::process::id().to_string())
            .stdin(Stdio::null())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit());

        if !renderer.is_empty() && !renderer.eq_ignore_ascii_case("auto") {
            cmd.env("GSK_RENDERER", &renderer);
        }

        // Tie the UI's lifetime to the daemon at the OS level: SIGKILL also ends a UI whose GTK
        // main loop is hung (the compositor then drops its layer surface). It is armed in the
        // child before exec, then the parent is re-checked, so there is no window in which the
        // daemon can die unobserved. PDEATHSIG fires when the spawning thread exits; spawns run
        // on tokio worker threads, which live as long as the runtime.
        let daemon_pid = std::process::id() as libc::pid_t;
        // SAFETY: the closure runs between fork and exec and only calls async-signal-safe
        // functions (`prctl`, `getppid`, `_exit`).
        unsafe {
            cmd.pre_exec(move || {
                if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                if libc::getppid() != daemon_pid {
                    libc::_exit(1);
                }
                Ok(())
            });
        }

        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(e) => {
                error!(bin = %bin.display(), error = %e, "failed to spawn poe-overlay-ui");
                return;
            }
        };

        let child_id = self.child_seq.fetch_add(1, Ordering::SeqCst);
        let (stop_tx, mut stop_rx) = oneshot::channel::<bool>();
        let (done_tx, done_rx) = watch::channel(false);
        let done_rx_wait = done_rx.clone();
        info!(child_id, bin = %bin.display(), renderer = %renderer, "spawned poe-overlay-ui");

        *child_guard = Some(SupervisedChild {
            id: child_id,
            stop_tx: Some(stop_tx),
            done_rx,
        });
        drop(child_guard);

        // Supervise child process lifecycle independently of socket connection: recovers crashes
        // even if `poe-overlay-ui` exits before connecting to `ui.sock`.
        let sup = self.clone();
        tokio::spawn(async move {
            let intentional_stop = tokio::select! {
                res = &mut stop_rx => {
                    let force_kill = res.unwrap_or(true);
                    if force_kill
                        || tokio::time::timeout(Duration::from_millis(500), child.wait()).await.is_err()
                    {
                        let _ = child.kill().await;
                        let _ = child.wait().await;
                    }
                    true
                }
                status = child.wait() => {
                    warn!(child_id, ?status, "poe-overlay-ui process exited");
                    false
                }
            };

            let _ = done_tx.send(true);
            {
                let mut cg = sup.child.lock().await;
                if cg.as_ref().is_some_and(|c| c.id == child_id) {
                    *cg = None;
                }
            }

            if !intentional_stop
                && !sup.shutting_down.load(Ordering::SeqCst)
                && sup.has_live_card().await
            {
                sup.schedule_backoff_retry();
            }
        });

        if !self
            .wait_until_connected(Duration::from_millis(1500), Some(done_rx_wait))
            .await
            && !self.shutting_down.load(Ordering::SeqCst)
            && !self.is_connected().await
        {
            warn!(
                child_id,
                "poe-overlay-ui failed to connect before deadline; killing hung child"
            );
            self.stop_child_by_id(child_id, true).await;
            if self.has_live_card().await {
                self.schedule_backoff_retry();
            }
        }
    }

    fn schedule_backoff_retry(&self) {
        if self
            .retry_scheduled
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return;
        }
        let failures = self.connect_failures.fetch_add(1, Ordering::SeqCst) + 1;
        if failures > 5 {
            self.retry_scheduled.store(false, Ordering::SeqCst);
            warn!(failures, "suppressing automatic UI retries until next price check");
            return;
        }
        let backoff = Duration::from_millis((400u64 << (failures.min(4) - 1)).min(3200));
        let sup = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(backoff).await;
            sup.retry_scheduled.store(false, Ordering::SeqCst);
            if !sup.shutting_down.load(Ordering::SeqCst)
                && !sup.is_connected().await
                && sup.has_live_card().await
            {
                sup.ensure_running().await;
            }
        });
    }

    async fn wait_until_connected(
        &self,
        max_wait: Duration,
        child_done: Option<watch::Receiver<bool>>,
    ) -> bool {
        let start = Instant::now();
        while start.elapsed() < max_wait {
            if self.is_connected().await {
                return true;
            }
            if self.shutting_down.load(Ordering::SeqCst) {
                return false;
            }
            if child_done.as_ref().is_some_and(|d| *d.borrow()) {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        warn!("timed out waiting for poe-overlay-ui to connect");
        false
    }

    async fn deliver_for_gen(&self, req_gen: u64, cmd: UiCommand, expires_at: Option<Instant>) {
        self.connect_failures.store(0, Ordering::SeqCst);
        let need_spawn = {
            let mut st = self.state.lock().await;
            if *self.gen_tx.borrow() != req_gen {
                return;
            }
            st.last_active_cmd = Some(ActiveOverlay {
                req_gen,
                cmd: cmd.clone(),
                expires_at,
            });
            match st.conn.as_ref() {
                Some(conn) => match serde_json::to_string(&cmd) {
                    Ok(mut line) => {
                        line.push('\n');
                        conn.tx.send(line).is_err()
                    }
                    Err(_) => false,
                },
                None => true,
            }
        };

        if need_spawn {
            self.ensure_running().await;
        }
    }

    async fn hide(&self, up_to_request_id: u64) {
        let mut st = self.state.lock().await;
        if st
            .last_active_cmd
            .as_ref()
            .is_some_and(|active| active.req_gen <= up_to_request_id)
        {
            st.last_active_cmd = None;
        }
        if let Some(conn) = st.conn.as_ref()
            && let Ok(mut line) = serde_json::to_string(&UiCommand::Hide { up_to_request_id })
        {
            line.push('\n');
            let _ = conn.tx.send(line);
        }
    }

    async fn shutdown(&self) {
        self.shutting_down.store(true, Ordering::SeqCst);
        {
            let mut st = self.state.lock().await;
            st.last_active_cmd = None;
        }
        self.stop_current_child().await;
    }
}

fn find_ui_binary() -> PathBuf {
    if let Ok(exe) = std::env::current_exe()
        && let Some(dir) = exe.parent()
    {
        let sibling = dir.join("poe-overlay-ui");
        if sibling.exists() {
            return sibling;
        }
    }
    Path::new("poe-overlay-ui").to_path_buf()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exclusive_daemon_lock_blocks_second_instance() {
        let dir =
            std::env::temp_dir().join(format!("poe-overlay-lock-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let lock_path = dir.join("daemon.lock");

        let first = acquire_exclusive_daemon_lock(&lock_path).unwrap();
        assert!(acquire_exclusive_daemon_lock(&lock_path).is_err());

        drop(first);
        let second = acquire_exclusive_daemon_lock(&lock_path);
        assert!(second.is_ok());

        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn ipc_request_reader_enforces_size_and_newline() {
        let ok = read_bounded_request_line(&b"{\"Status\":null}\n"[..]).await;
        assert_eq!(ok.unwrap().as_deref(), Some("{\"Status\":null}\n"));

        assert_eq!(read_bounded_request_line(&b""[..]).await.unwrap(), None);

        let huge = vec![b'a'; (MAX_IPC_REQUEST_BYTES + 10) as usize];
        let err = read_bounded_request_line(&huge[..]).await.unwrap_err();
        assert!(err.contains("exceeds"), "{err}");
    }

    #[test]
    fn oversized_ipc_response_is_replaced_by_bounded_error() {
        let huge = ClientResponse::Error {
            message: "x".repeat(MAX_IPC_RESPONSE_BYTES * 2),
        };
        let line = encode_bounded_response(&huge).unwrap();
        assert!(line.len() < 1024 && line.ends_with('\n') && line.contains("exceeds"));

        let small = ClientResponse::Ok {
            message: Some("checking Divine Orb".into()),
        };
        assert!(encode_bounded_response(&small).unwrap().contains("Divine Orb"));
    }

    #[tokio::test]
    async fn ipc_request_reader_gives_up_on_stalled_client() {
        let (_client, server) = tokio::io::duplex(64);
        let read = tokio::time::timeout(
            IPC_READ_TIMEOUT + Duration::from_secs(1),
            read_bounded_request_line(server),
        )
        .await
        .expect("reader must give up on its own deadline");
        assert_eq!(read.unwrap(), None);
    }

    #[tokio::test]
    async fn invalidated_resolves_promptly_on_hide_and_on_newer_hotkey() {
        let (tx, _rx) = watch::channel(1u64);
        let coord = Arc::new(GenerationCoordinator::new(Arc::new(tx)));

        let tok = coord.begin_check();
        let waiter = {
            let coord = coord.clone();
            tokio::spawn(async move { coord.invalidated(tok).await })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!waiter.is_finished());
        coord.trigger_hide();
        tokio::time::timeout(Duration::from_millis(200), waiter)
            .await
            .expect("Hide must abort the capture wait immediately")
            .unwrap();

        let tok = coord.begin_check();
        let waiter = {
            let coord = coord.clone();
            tokio::spawn(async move { coord.invalidated(tok).await })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        coord.begin_check();
        tokio::time::timeout(Duration::from_millis(200), waiter)
            .await
            .expect("a newer hotkey must abort the older capture wait")
            .unwrap();
    }

    #[test]
    fn coordinator_cancels_on_hide_and_preserves_newer_queued_hotkey() {
        let (tx, _rx) = watch::channel(5u64);
        let coord = GenerationCoordinator::new(Arc::new(tx));

        // Scenario 1: Hide intervenes while check 1 is capturing -> check 1 is rejected,
        // and a subsequent check 2 after Hide succeeds.
        let tok1 = coord.begin_check();
        let hide_id = coord.trigger_hide();
        assert_eq!(hide_id, 6);
        assert!(!coord.is_check_still_valid(tok1));
        assert_eq!(coord.commit_check(tok1), None);

        let tok2 = coord.begin_check();
        assert!(coord.is_check_still_valid(tok2));
        assert_eq!(coord.commit_check(tok2), Some(7));

        // Scenario 2: Check 3 starts and commits while Check 4 is accepted after it ->
        // Check 3 completing NEVER cancels Check 4, and Check 4 supersedes Check 3!
        let tok3 = coord.begin_check();
        assert_eq!(coord.commit_check(tok3), Some(8));

        let tok4 = coord.begin_check();
        assert!(coord.is_check_still_valid(tok4));
        assert_eq!(coord.commit_check(tok4), Some(9));
        assert!(!coord.is_current_active_gen(8));
        assert!(coord.is_current_active_gen(9));

        // Scenario 3: Check 5 is capturing when Check 6 arrives -> Check 5 yields to Check 6,
        // while Check 6 remains valid and commits cleanly!
        let tok5 = coord.begin_check();
        let tok6 = coord.begin_check();
        assert!(!coord.is_check_still_valid(tok5));
        assert_eq!(coord.commit_check(tok5), None);
        assert!(coord.is_check_still_valid(tok6));
        assert_eq!(coord.commit_check(tok6), Some(10));
    }

    #[test]
    fn expired_overlay_does_not_replay_and_live_overlay_uses_remaining_ttl() {
        let now = Instant::now();
        let expired = ActiveOverlay {
            req_gen: 1,
            cmd: UiCommand::ShowError {
                request_id: 1,
                title: "t".into(),
                message: "m".into(),
                placement: OverlayPlacement {
                    monitor_name: "DP-1".into(),
                    margin_left: 10,
                    margin_top: 10,
                    is_fallback: false,
                    anchor_corner: None,
                },
                opacity: 0.9,
                auto_hide_secs: 15,
            },
            expires_at: Some(now - Duration::from_secs(1)),
        };
        assert!(expired.replay_command_if_live(now).is_none());

        let live = ActiveOverlay {
            req_gen: 2,
            cmd: UiCommand::ShowError {
                request_id: 2,
                title: "t".into(),
                message: "m".into(),
                placement: OverlayPlacement {
                    monitor_name: "DP-1".into(),
                    margin_left: 10,
                    margin_top: 10,
                    is_fallback: false,
                    anchor_corner: None,
                },
                opacity: 0.9,
                auto_hide_secs: 15,
            },
            expires_at: Some(now + Duration::from_secs(5)),
        };
        match live.replay_command_if_live(now) {
            Some(UiCommand::ShowError { auto_hide_secs, .. }) => {
                assert!((4..=5).contains(&auto_hide_secs));
            }
            other => panic!("unexpected replay result: {other:?}"),
        }
    }

    #[tokio::test]
    async fn delayed_hide_does_not_clear_newer_active_overlay() {
        let (gen_tx, _rx) = watch::channel(10u64);
        let sup = UiSupervisor::new(
            PathBuf::from("/tmp/nonexistent-poe-overlay-test.sock"),
            "cairo".into(),
            Arc::new(gen_tx),
        );
        {
            let mut st = sup.state.lock().await;
            st.last_active_cmd = Some(ActiveOverlay {
                req_gen: 10,
                cmd: UiCommand::ShowError {
                    request_id: 10,
                    title: "newer".into(),
                    message: "live".into(),
                    placement: OverlayPlacement {
                        monitor_name: "DP-1".into(),
                        margin_left: 10,
                        margin_top: 10,
                        is_fallback: false,
                        anchor_corner: None,
                    },
                    opacity: 0.9,
                    auto_hide_secs: 15,
                },
                expires_at: Some(Instant::now() + Duration::from_secs(15)),
            });
        }

        // Delayed hide for an older generation (9) must preserve generation 10's replay state.
        sup.hide(9).await;
        assert!(sup.has_live_card().await);

        // Hide covering generation 10 clears the replay state.
        sup.hide(10).await;
        assert!(!sup.has_live_card().await);
    }

    #[tokio::test]
    async fn connect_failures_reset_only_after_stability_window() {
        let (gen_tx, _rx) = watch::channel(1u64);
        let sup = UiSupervisor::new(
            PathBuf::from("/tmp/nonexistent-poe-overlay-stable-test.sock"),
            "cairo".into(),
            Arc::new(gen_tx),
        );
        sup.connect_failures.store(3, Ordering::SeqCst);

        // Connection 1 connects, schedules stability reset, then disconnects before window elapses.
        let (tx1, _rx1) = mpsc::unbounded_channel();
        {
            let mut st = sup.state.lock().await;
            st.conn = Some(UiConn {
                id: 1,
                tx: tx1,
                responsive: Arc::new(AtomicBool::new(true)),
            });
        }
        sup.spawn_stability_reset(1, Duration::from_millis(60));
        tokio::time::sleep(Duration::from_millis(20)).await;
        {
            let mut st = sup.state.lock().await;
            st.conn = None;
        }
        tokio::time::sleep(Duration::from_millis(70)).await;
        assert_eq!(
            sup.connect_failures.load(Ordering::SeqCst),
            3,
            "crashing before stability window must not reset retry counter"
        );

        // Connection 2 stays alive past stability window -> retry counter resets to 0.
        let (tx2, _rx2) = mpsc::unbounded_channel();
        {
            let mut st = sup.state.lock().await;
            st.conn = Some(UiConn {
                id: 2,
                tx: tx2,
                responsive: Arc::new(AtomicBool::new(true)),
            });
        }
        sup.spawn_stability_reset(2, Duration::from_millis(50));
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(sup.connect_failures.load(Ordering::SeqCst), 0);

        // Connection 3 stays connected but never answers a heartbeat (hung GTK): no reset.
        sup.connect_failures.store(3, Ordering::SeqCst);
        let (tx3, _rx3) = mpsc::unbounded_channel();
        {
            let mut st = sup.state.lock().await;
            st.conn = Some(UiConn {
                id: 3,
                tx: tx3,
                responsive: Arc::new(AtomicBool::new(false)),
            });
        }
        sup.spawn_stability_reset(3, Duration::from_millis(50));
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(
            sup.connect_failures.load(Ordering::SeqCst),
            3,
            "a connected but unresponsive UI must not reset the retry counter"
        );
    }

    #[test]
    fn send_shortcut_guard_blocks_after_timeout_until_post_dispatch_text_offer_or_window_change() {
        let mut guard = SendShortcutGuard::default();
        assert!(guard.check_and_clear_for_dispatch("0x1234", None).is_ok());

        // A text selection at or before the Wayland sync barrier (`seq <= seq_before`) must NOT
        // falsely confirm the timed-out Ctrl+C!
        let pre_barrier_offer = Some(TextOfferStamp { epoch: 1, seq: 5 });
        guard.record_outcome("0x1234".into(), 1, 5, pre_barrier_offer, false);
        assert!(
            guard
                .check_and_clear_for_dispatch("0x1234", pre_barrier_offer)
                .is_err(),
            "pre-barrier text offer must not clear protection after timeout"
        );

        // Once a genuine post-barrier text offer arrives (same epoch, seq > seq_before),
        // ambiguity is resolved and auto-copy unblocks.
        let post_barrier_offer = Some(TextOfferStamp { epoch: 1, seq: 6 });
        assert!(
            guard
                .check_and_clear_for_dispatch("0x1234", post_barrier_offer)
                .is_ok(),
            "post-barrier text offer must clear ambiguity and allow auto-copy again"
        );

        // Timeout again, then target window changes -> unblocks for the new window instance.
        guard.record_outcome("0x1234".into(), 1, 6, post_barrier_offer, false);
        assert!(
            guard
                .check_and_clear_for_dispatch("0x1234", post_barrier_offer)
                .is_err()
        );
        assert!(
            guard
                .check_and_clear_for_dispatch("0x9999", post_barrier_offer)
                .is_ok()
        );
    }

    #[test]
    fn shutdown_drain_budget_respects_systemd_stop_cap() {
        // When `pricing.http_timeout_secs = 60` under `poe-overlay.service` (cap=25s, TimeoutStopSec=35s),
        // graceful drain MUST cap at 25s so `persist_unanswered_pause` runs well before SIGKILL.
        assert_eq!(
            compute_shutdown_drain_budget(Duration::from_secs(60), Some(25)),
            Duration::from_secs(25)
        );
        // Normal 10s HTTP timeout uses 11s (< 25s cap).
        assert_eq!(
            compute_shutdown_drain_budget(Duration::from_secs(10), Some(25)),
            Duration::from_secs(11)
        );
        // Without explicit env cap, default cap (60s) still keeps margin under systemd's 90s default.
        assert_eq!(
            compute_shutdown_drain_budget(Duration::from_secs(120), None),
            Duration::from_secs(DEFAULT_SHUTDOWN_DRAIN_MAX_SECS)
        );
    }

    #[tokio::test]
    async fn hyprland_socket2_watcher_triggers_shutdown_on_eof() {
        let sock_path = std::env::temp_dir().join(format!(
            "poe-overlay-hypr-sock2-test-{}.sock",
            std::process::id()
        ));
        let _ = fs::remove_file(&sock_path);
        let listener = UnixListener::bind(&sock_path).unwrap();

        let (tx, mut rx) = mpsc::unbounded_channel();
        let p = sock_path.clone();
        let watcher = tokio::spawn(async move {
            watch_hyprland_socket2_until_exit(&p, tx).await;
        });

        // Accept connection (Hyprland alive), write one event, verify daemon stays up, then close
        // socket (simulating Hyprland exit/restart) and verify shutdown triggers promptly.
        let (mut srv_conn, _) = listener.accept().await.unwrap();
        srv_conn.write_all(b"workspace>>1\n").await.unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(
            rx.try_recv().is_err(),
            "daemon must stay alive while Hyprland event socket is open"
        );
        drop(srv_conn);

        tokio::time::timeout(Duration::from_millis(500), rx.recv())
            .await
            .expect("shutdown should trigger promptly on Hyprland socket2 EOF")
            .expect("shutdown channel should deliver signal");
        let _ = watcher.await;
        let _ = fs::remove_file(&sock_path);
    }

    #[tokio::test]
    async fn daemon_lock_waits_for_exiting_previous_hyprland_session_handoff() {
        let base_dir = std::env::temp_dir().join(format!(
            "poe-overlay-handoff-lock-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&base_dir);
        fs::create_dir_all(&base_dir).unwrap();
        let lock_path = base_dir.join("daemon.lock");

        // First daemon acquires lock under an old (already-exited: no live socket2) Hyprland sig.
        // Pass an explicit temp `xdg_runtime_dir` so this test never depends on CI env vars.
        let old_sig = format!("dead_hypr_sig_{}", std::process::id());
        let new_sig = format!("new_hypr_sig_{}", std::process::id());
        let mut first = acquire_exclusive_daemon_lock_with_handoff(
            &lock_path,
            Some(&base_dir),
            Some(&old_sig),
            Duration::from_millis(500),
        )
        .await
        .expect("first lock should succeed");

        // Duplicate start in the SAME Hyprland session must still fail immediately!
        let same_session = acquire_exclusive_daemon_lock_with_handoff(
            &lock_path,
            Some(&base_dir),
            Some(&old_sig),
            Duration::from_millis(500),
        )
        .await;
        assert!(
            same_session.is_err(),
            "duplicate daemon in the same Hyprland session must fail immediately"
        );

        // Publish a shutdown drain deadline (600ms from now) exceeding the new daemon's short
        // base `handoff_timeout` (40ms), simulating an old daemon draining a long-timeout request
        // after config `http_timeout_secs` was lowered.
        write_lock_metadata(
            &mut first,
            &DaemonLockMetadata {
                hypr_sig: Some(old_sig.clone()),
                drain_until_unix_ms: Some(now_unix_ms().saturating_add(600)),
            },
        );

        // Release old lock after 150ms (well past the new daemon's 40ms base timeout).
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(150)).await;
            drop(first);
        });

        // New Hyprland session must honor the old daemon's published drain deadline and acquire.
        let second = acquire_exclusive_daemon_lock_with_handoff(
            &lock_path,
            Some(&base_dir),
            Some(&new_sig),
            Duration::from_millis(40),
        )
        .await
        .expect("new Hyprland session must extend handoff wait to cover old daemon's drain deadline");

        // Meanwhile, a STILL-LIVE Hyprland session (live `.socket2.sock`) must fail immediately!
        let live_hypr_dir = base_dir.join("hypr").join(&new_sig);
        fs::create_dir_all(&live_hypr_dir).unwrap();
        let _live_sock2 = UnixListener::bind(live_hypr_dir.join(".socket2.sock")).unwrap();
        let third = acquire_exclusive_daemon_lock_with_handoff(
            &lock_path,
            Some(&base_dir),
            Some("third_hypr_sig"),
            Duration::from_secs(2),
        )
        .await;
        assert!(
            third.is_err(),
            "daemon held by a still-live Hyprland session must fail immediately"
        );

        drop(second);
        let _ = fs::remove_dir_all(&base_dir);
    }

    #[tokio::test]
    async fn ipc_quit_triggers_shutdown_even_if_client_disconnects_early() {
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-ipc-quit-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let cfg = Config::default();
        let rate_limiter = Arc::new(RateLimiter::new());
        let cache = Arc::new(PriceCache::load(dir.clone()));
        let stats_store = Arc::new(Trade2StatsStore::new(dir.clone()));
        let pricing = Arc::new(
            PricingEngine::new_with_shared(
                cfg.clone(),
                rate_limiter.clone(),
                cache.clone(),
                stats_store.clone(),
            )
            .unwrap(),
        );
        let (gen_tx, _gen_rx) = watch::channel(0u64);
        let gen_tx = Arc::new(gen_tx);
        let ui = UiSupervisor::new(dir.join("ui.sock"), "cairo".into(), gen_tx.clone());
        let (shutdown_tx, mut shutdown_rx) = mpsc::unbounded_channel();
        let state = Arc::new(DaemonState {
            runtime: RwLock::new(RuntimeConfigSnapshot {
                config: cfg,
                pricing,
            }),
            reload_lock: Mutex::new(()),
            rate_limiter,
            cache,
            stats_store,
            clipboard: ClipboardWatcher::new(),
            ui,
            gen_coord: GenerationCoordinator::new(gen_tx),
            capture_lock: Mutex::new(()),
            send_shortcut_guard: std::sync::Mutex::new(SendShortcutGuard::default()),
            last_trigger: Mutex::new(None),
            shutdown_tx,
        });

        let (mut client, server) = UnixStream::pair().unwrap();
        let mut line = serde_json::to_string(&ClientRequest::Quit).unwrap();
        line.push('\n');
        client.write_all(line.as_bytes()).await.unwrap();
        // Close client immediately without waiting for daemon's response (forces write_response error).
        drop(client);

        let _ = handle_client(server, state).await;
        assert!(
            shutdown_rx.try_recv().is_ok(),
            "Quit must still trigger daemon shutdown even if client closed the IPC socket early"
        );
        let _ = fs::remove_dir_all(&dir);
    }
}
