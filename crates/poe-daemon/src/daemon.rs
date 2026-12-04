use anyhow::{Context, Result, bail};
use poe_core::clipboard::{ClipboardWatcher, now_unix_ms, read_clipboard_text};
use poe_core::config::{Config, CopyMode, SearchMode};
use poe_core::hypr::{self, OverlayPlacement};
use poe_core::ipc::{ClientRequest, ClientResponse, DaemonStatus, UiCommand};
use poe_core::item::{is_poe_item_text, parse_item};
use poe_core::pricing::{PricingEngine, PricingError};
use poe_core::ratelimit::{RateLimiter, RequestCancel};
use std::fs::{self, File, OpenOptions};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::process::{Child, Command};
use tokio::sync::{Mutex, RwLock, mpsc, watch};
use tracing::{debug, error, info, warn};

struct CaptureGuardState {
    last_timeout_at: Option<Instant>,
}

struct DaemonState {
    config: RwLock<Config>,
    /// Shared across ReloadConfig so active Retry-After / GGG windows are never reset.
    rate_limiter: Arc<RateLimiter>,
    pricing: RwLock<Arc<PricingEngine>>,
    clipboard: ClipboardWatcher,
    ui: UiSupervisor,
    /// Single source of truth for request/hide generation; updated atomically via `send_modify`
    /// so readers and cancellation watchers can never observe out-of-order updates.
    gen_tx: Arc<watch::Sender<u64>>,
    /// Serializes clipboard capture (focus check -> seq -> sendshortcut -> wait -> focus verify)
    /// and tracks recent copy timeouts so delayed frames cannot satisfy a newer attempt.
    capture_state: Mutex<CaptureGuardState>,
    last_trigger: Mutex<Option<Instant>>,
    shutdown_tx: mpsc::UnboundedSender<()>,
}

impl DaemonState {
    fn bump_generation(&self) -> u64 {
        let mut next = 0u64;
        self.gen_tx.send_modify(|g| {
            *g = g.saturating_add(1);
            next = *g;
        });
        next
    }

    fn current_gen(&self) -> u64 {
        *self.gen_tx.borrow()
    }

    fn is_current_gen(&self, req_gen: u64) -> bool {
        self.current_gen() == req_gen
    }
}

pub async fn run(no_preload_ui: bool) -> Result<()> {
    let config = Config::load()?;
    let _ = config.save_default_if_missing();

    let _runtime_dir = Config::ensure_secure_runtime_dir()?;
    let lock_path = Config::daemon_lock_path()?;
    let _daemon_lock = acquire_exclusive_daemon_lock(&lock_path)?;

    let ctl_path = Config::control_socket_path()?;
    let ui_path = Config::ui_socket_path()?;
    let _ = fs::remove_file(&ctl_path);
    let _ = fs::remove_file(&ui_path);

    let ctl_listener = UnixListener::bind(&ctl_path)
        .with_context(|| format!("failed to bind {}", ctl_path.display()))?;
    let ui_listener = UnixListener::bind(&ui_path)
        .with_context(|| format!("failed to bind {}", ui_path.display()))?;

    info!(
        ctl_sock = %ctl_path.display(),
        ui_sock = %ui_path.display(),
        league = %config.league,
        "poe-overlay headless daemon started"
    );

    let rate_limiter = Arc::new(RateLimiter::new());
    let pricing = Arc::new(PricingEngine::new_with_limiter(
        config.clone(),
        rate_limiter.clone(),
    )?);
    let clipboard = ClipboardWatcher::spawn();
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
    let state = Arc::new(DaemonState {
        config: RwLock::new(config),
        rate_limiter,
        pricing: RwLock::new(pricing),
        clipboard,
        ui,
        gen_tx,
        capture_state: Mutex::new(CaptureGuardState {
            last_timeout_at: None,
        }),
        last_trigger: Mutex::new(None),
        shutdown_tx,
    });

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                info!("received SIGINT; shutting down daemon");
                break;
            }
            Some(()) = shutdown_rx.recv() => {
                info!("received IPC quit; shutting down daemon");
                break;
            }
            accepted = ctl_listener.accept() => {
                match accepted {
                    Ok((stream, _)) => {
                        let st = state.clone();
                        tokio::spawn(async move {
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

    state.ui.send_quit().await;
    let _ = fs::remove_file(&ctl_path);
    let _ = fs::remove_file(&ui_path);
    Ok(())
}

/// Acquire a non-blocking exclusive flock on `daemon.lock` so a second daemon cannot
/// delete or hijack the sockets of an already-running instance.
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
    let mut lines = BufReader::new(reader).lines();
    let Some(line) = lines.next_line().await? else {
        return Ok(());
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

    let resp = match req {
        ClientRequest::PriceCheck {
            mode,
            raw_text,
            from_clipboard,
        } => handle_price_check(state, mode, raw_text, from_clipboard).await,
        ClientRequest::Hide => {
            let hide_gen = state.bump_generation();
            state.ui.hide(hide_gen).await;
            ClientResponse::Ok {
                message: Some("hidden".into()),
            }
        }
        ClientRequest::Status => {
            let pricing = state.pricing.read().await.clone();
            let league = pricing.active_league().await;
            ClientResponse::Status(DaemonStatus {
                version: env!("CARGO_PKG_VERSION").to_string(),
                league,
                ui_connected: state.ui.is_connected().await,
                cache_entries: pricing.cache_len(),
                clipboard_seq: state.clipboard.current_seq(),
                rate_limit: pricing.rate_limit_status(),
            })
        }
        ClientRequest::ReloadConfig => match Config::load() {
            Ok(new_cfg) => match PricingEngine::new_with_limiter(
                new_cfg.clone(),
                state.rate_limiter.clone(),
            ) {
                Ok(new_engine) => {
                    *state.config.write().await = new_cfg;
                    *state.pricing.write().await = Arc::new(new_engine);
                    ClientResponse::Ok {
                        message: Some("config reloaded".into()),
                    }
                }
                Err(e) => ClientResponse::Error {
                    message: format!("failed to reinit pricing engine: {e}"),
                },
            },
            Err(e) => ClientResponse::Error {
                message: format!("failed to load config: {e}"),
            },
        },
        ClientRequest::Quit => {
            let _ = state.shutdown_tx.send(());
            ClientResponse::Ok {
                message: Some("shutting down".into()),
            }
        }
    };

    write_response(&mut writer, &resp).await?;
    Ok(())
}

async fn write_response(
    writer: &mut tokio::net::unix::OwnedWriteHalf,
    resp: &ClientResponse,
) -> Result<()> {
    let mut out = serde_json::to_string(resp)?;
    out.push('\n');
    writer.write_all(out.as_bytes()).await?;
    writer.shutdown().await?;
    Ok(())
}

async fn handle_price_check(
    state: Arc<DaemonState>,
    mode: Option<SearchMode>,
    raw_text: Option<String>,
    from_clipboard: bool,
) -> ClientResponse {
    let cfg = state.config.read().await.clone();

    // Debounce rapid double triggers.
    if raw_text.is_none() {
        let mut last = state.last_trigger.lock().await;
        if let Some(prev) = *last
            && prev.elapsed() < Duration::from_millis(cfg.clipboard.debounce_ms)
        {
            return ClientResponse::Ok {
                message: Some("debounced".into()),
            };
        }
        *last = Some(Instant::now());
    }

    // Do NOT invalidate the previous active overlay/request before focus verification,
    // clipboard capture, and item parsing succeed—otherwise an ignored or empty-space
    // hotkey would leave an earlier ShowLoading panel stuck without a result.
    let gen_at_start = state.current_gen();

    let (item_text, verified_active) = if let Some(text) = raw_text {
        (text, None)
    } else if from_clipboard || cfg.clipboard.copy_mode == CopyMode::Manual {
        let _cap = state.capture_state.lock().await;
        if state.current_gen() != gen_at_start {
            return ClientResponse::Ok {
                message: Some("superseded".into()),
            };
        }
        match read_clipboard_text().await {
            Ok(t) => (t, None),
            Err(e) => {
                return ClientResponse::Error {
                    message: format!("clipboard read failed: {e}"),
                };
            }
        }
    } else {
        let mut cap = state.capture_state.lock().await;
        if state.current_gen() != gen_at_start {
            return ClientResponse::Ok {
                message: Some("superseded".into()),
            };
        }

        // If the previous attempt timed out very recently, allow any lingering frame from
        // that attempt to drain before sampling `seq_before` and sending a fresh Ctrl+C.
        if let Some(prev_to) = cap.last_timeout_at {
            let drain_window = Duration::from_millis(150);
            if let Some(rem) = drain_window.checked_sub(prev_to.elapsed()) {
                tokio::time::sleep(rem).await;
            }
            cap.last_timeout_at = None;
        }

        // Verify activewindow immediately before sending Ctrl+C (no geometry queries in between).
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

        if state.current_gen() != gen_at_start {
            return ClientResponse::Ok {
                message: Some("cancelled".into()),
            };
        }

        let seq_before = state.clipboard.current_seq();
        let send_ms = now_unix_ms();
        if let Err(e) = hypr::send_copy_shortcut_to_address(&target_address).await {
            return ClientResponse::Error {
                message: format!("sendshortcut failed: {e}"),
            };
        }

        let maybe_event = state
            .clipboard
            .wait_for_fresh_event(
                seq_before,
                send_ms,
                Duration::from_millis(cfg.clipboard.copy_timeout_ms),
            )
            .await;

        if maybe_event.is_none() {
            cap.last_timeout_at = Some(Instant::now());
        }

        if state.current_gen() != gen_at_start {
            return ClientResponse::Ok {
                message: Some("cancelled".into()),
            };
        }

        // Re-verify focus after copy; abort on BOTH mismatch AND IPC query failure.
        if !cfg.ignore_focus_guard {
            match hypr::get_active_window().await {
                Ok(now_active) if now_active.address == target_address => {}
                Ok(now_active) => {
                    debug!(
                        expected = %target_address,
                        actual = %now_active.address,
                        "cancelling price-check: target window lost focus during copy"
                    );
                    return ClientResponse::Ok {
                        message: Some("cancelled (focus changed)".into()),
                    };
                }
                Err(e) => {
                    warn!(error = %e, "cancelling price-check: post-copy focus check failed");
                    return ClientResponse::Error {
                        message: format!("post-copy focus verification failed: {e}"),
                    };
                }
            }
        }

        match maybe_event {
            Some(ev) => {
                // Reject if another selection event arrived while verifying focus.
                if state.clipboard.current_seq() != ev.seq {
                    debug!(
                        captured_seq = ev.seq,
                        latest_seq = state.clipboard.current_seq(),
                        "discarding clipboard capture: selection changed mid-flight"
                    );
                    return ClientResponse::Ok {
                        message: Some("cancelled (clipboard changed)".into()),
                    };
                }
                (ev.text, Some(active_win))
            }
            None if cfg.clipboard.fallback_to_existing_item => match read_clipboard_text().await {
                Ok(t) => (t, Some(active_win)),
                Err(e) => {
                    return ClientResponse::Error {
                        message: format!("clipboard read failed: {e}"),
                    };
                }
            },
            None => {
                debug!("no fresh clipboard event after sendshortcut (cursor probably not over item)");
                return ClientResponse::Ok {
                    message: Some("no item copied".into()),
                };
            }
        }
    };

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

    // Only now that we have a valid new item to display, bump generation and supersede any older check.
    let req_gen = state.bump_generation();
    let placement = resolve_placement(&cfg, verified_active.as_ref()).await;
    let cancel = RequestCancel::new(req_gen, state.gen_tx.subscribe());
    let pricing = state.pricing.read().await.clone();
    let league = match pricing.active_league_cancellable(&cancel).await {
        Ok(l) => l,
        Err(_) => {
            return ClientResponse::Ok {
                message: Some("cancelled".into()),
            };
        }
    };

    let loading_cmd = UiCommand::ShowLoading {
        request_id: req_gen,
        item: item.clone(),
        placement: placement.clone(),
        league,
        opacity: cfg.overlay.opacity,
        auto_hide_secs: cfg.overlay.auto_hide_secs,
    };
    state.ui.deliver_for_gen(req_gen, loading_cmd).await;

    let title_for_resp = item.display_title();

    let st = state.clone();
    tokio::spawn(async move {
        let cancel = RequestCancel::new(req_gen, st.gen_tx.subscribe());
        match pricing.price_item(&item, mode, &cancel).await {
            Ok(price) => {
                if !st.is_current_gen(req_gen) {
                    debug!(req_gen, "dropping stale ShowPrice response");
                    return;
                }
                let rl = pricing.rate_limit_status();
                let cmd = UiCommand::ShowPrice {
                    request_id: req_gen,
                    item,
                    price,
                    placement,
                    rate_limit: rl,
                    opacity: cfg.overlay.opacity,
                    auto_hide_secs: cfg.overlay.auto_hide_secs,
                };
                st.ui.deliver_for_gen(req_gen, cmd).await;
            }
            Err(e) if e.is::<PricingError>() => {
                debug!(req_gen, "price lookup cancelled before completion");
            }
            Err(e) => {
                warn!(error = %e, item = %item.base_type, "price lookup failed");
                if !st.is_current_gen(req_gen) {
                    debug!(req_gen, "dropping stale ShowError response");
                    return;
                }
                let cmd = UiCommand::ShowError {
                    request_id: req_gen,
                    title: item.display_title(),
                    message: e.to_string(),
                    placement,
                    opacity: cfg.overlay.opacity,
                    auto_hide_secs: cfg.overlay.auto_hide_secs,
                };
                st.ui.deliver_for_gen(req_gen, cmd).await;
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
    .unwrap_or(OverlayPlacement {
        monitor_name: String::new(),
        margin_left: 24,
        margin_top: 24,
        is_fallback: true,
    })
}

struct UiConn {
    id: u64,
    tx: mpsc::UnboundedSender<String>,
}

/// Protected by a single mutex so registering a connection, replaying `last_active_cmd`,
/// delivering `Show*`, and applying `Hide` are strictly linearizable with zero race window.
#[derive(Default)]
struct UiState {
    conn: Option<UiConn>,
    last_active_cmd: Option<(u64, UiCommand)>,
}

/// Manages the separate `poe-overlay-ui` process, connection lifecycle, crash recovery,
/// and atomic delivery of the latest active generation's overlay command.
#[derive(Clone)]
struct UiSupervisor {
    ui_sock_path: PathBuf,
    renderer: String,
    gen_tx: Arc<watch::Sender<u64>>,
    conn_seq: Arc<AtomicU64>,
    state: Arc<Mutex<UiState>>,
    child: Arc<Mutex<Option<Child>>>,
}

impl UiSupervisor {
    fn new(ui_sock_path: PathBuf, renderer: String, gen_tx: Arc<watch::Sender<u64>>) -> Self {
        Self {
            ui_sock_path,
            renderer,
            gen_tx,
            conn_seq: Arc::new(AtomicU64::new(1)),
            state: Arc::new(Mutex::new(UiState::default())),
            child: Arc::new(Mutex::new(None)),
        }
    }

    fn spawn_accept_loop(&self, listener: UnixListener) {
        let ui_state = self.state.clone();
        let conn_seq = self.conn_seq.clone();
        let gen_tx = self.gen_tx.clone();

        tokio::spawn(async move {
            loop {
                match listener.accept().await {
                    Ok((stream, _)) => {
                        let conn_id = conn_seq.fetch_add(1, Ordering::SeqCst);
                        info!(conn_id, "poe-overlay-ui connected");
                        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel::<String>();

                        // Register connection AND enqueue any active replay atomically under one lock
                        // so Hide or ShowPrice cannot slip between replay and connection registration.
                        {
                            let mut st = ui_state.lock().await;
                            let current_gen = *gen_tx.borrow();
                            if let Some((cmd_gen, ref cmd)) = st.last_active_cmd
                                && cmd_gen == current_gen
                                && let Ok(mut line) = serde_json::to_string(cmd)
                            {
                                line.push('\n');
                                let _ = cmd_tx.send(line);
                            }
                            st.conn = Some(UiConn {
                                id: conn_id,
                                tx: cmd_tx,
                            });
                        }

                        let (reader, mut writer) = stream.into_split();
                        let cleanup_state = ui_state.clone();

                        tokio::spawn(async move {
                            let mut read_lines = BufReader::new(reader).lines();
                            loop {
                                tokio::select! {
                                    maybe_cmd = cmd_rx.recv() => {
                                        let Some(line) = maybe_cmd else { break };
                                        if let Err(e) = writer.write_all(line.as_bytes()).await {
                                            warn!(conn_id, error = %e, "failed writing to poe-overlay-ui");
                                            break;
                                        }
                                    }
                                    read_res = read_lines.next_line() => {
                                        match read_res {
                                            Ok(Some(msg)) => debug!(conn_id, msg = %msg, "message from UI"),
                                            Ok(None) | Err(_) => break,
                                        }
                                    }
                                }
                            }
                            info!(conn_id, "poe-overlay-ui disconnected");
                            let mut st = cleanup_state.lock().await;
                            if st.conn.as_ref().is_some_and(|c| c.id == conn_id) {
                                st.conn = None;
                            }
                        });
                    }
                    Err(e) => {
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

    async fn ensure_running(&self) {
        if self.is_connected().await {
            return;
        }

        let mut child_guard = self.child.lock().await;
        if let Some(child) = child_guard.as_mut() {
            match child.try_wait() {
                Ok(Some(status)) => {
                    warn!(?status, "previous poe-overlay-ui exited; respawning");
                    *child_guard = None;
                }
                Ok(None) => {
                    drop(child_guard);
                    self.wait_until_connected(Duration::from_millis(1200)).await;
                    return;
                }
                Err(_) => {
                    *child_guard = None;
                }
            }
        }

        let bin = find_ui_binary();
        let mut cmd = Command::new(&bin);
        cmd.arg("--socket")
            .arg(&self.ui_sock_path)
            .stdin(Stdio::null())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit());

        if !self.renderer.is_empty() && !self.renderer.eq_ignore_ascii_case("auto") {
            cmd.env("GSK_RENDERER", &self.renderer);
        }

        match cmd.spawn() {
            Ok(child) => {
                info!(bin = %bin.display(), renderer = %self.renderer, "spawned poe-overlay-ui");
                *child_guard = Some(child);
            }
            Err(e) => {
                error!(bin = %bin.display(), error = %e, "failed to spawn poe-overlay-ui");
                return;
            }
        }
        drop(child_guard);

        self.wait_until_connected(Duration::from_millis(1500)).await;
    }

    async fn wait_until_connected(&self, max_wait: Duration) {
        let start = Instant::now();
        while start.elapsed() < max_wait {
            if self.is_connected().await {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        warn!("timed out waiting for poe-overlay-ui to connect");
    }

    /// Atomically persist the latest state for `req_gen` and send it if UI is connected.
    /// If UI crashed mid-lookup, respawns it and lets the accept loop atomically replay `last_active_cmd`.
    async fn deliver_for_gen(&self, req_gen: u64, cmd: UiCommand) {
        let need_spawn = {
            let mut st = self.state.lock().await;
            if *self.gen_tx.borrow() != req_gen {
                return;
            }
            st.last_active_cmd = Some((req_gen, cmd.clone()));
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
        st.last_active_cmd = None;
        if let Some(conn) = st.conn.as_ref()
            && let Ok(mut line) = serde_json::to_string(&UiCommand::Hide { up_to_request_id })
        {
            line.push('\n');
            let _ = conn.tx.send(line);
        }
    }

    async fn send_quit(&self) {
        let mut st = self.state.lock().await;
        st.last_active_cmd = None;
        if let Some(conn) = st.conn.as_ref()
            && let Ok(mut line) = serde_json::to_string(&UiCommand::Quit)
        {
            line.push('\n');
            let _ = conn.tx.send(line);
        }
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
}
