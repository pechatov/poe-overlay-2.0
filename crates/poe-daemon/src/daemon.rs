use anyhow::{Context, Result, bail};
use poe_core::clipboard::{ClipboardWatcher, read_clipboard_text};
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

struct DaemonState {
    config: RwLock<Config>,
    /// Shared across ReloadConfig so active Retry-After / GGG windows are never reset.
    rate_limiter: Arc<RateLimiter>,
    pricing: RwLock<Arc<PricingEngine>>,
    clipboard: ClipboardWatcher,
    ui: UiSupervisor,
    /// Monotonic generation incremented on every new PriceCheck AND on every Hide.
    active_gen: Arc<AtomicU64>,
    /// Broadcasts every generation change to cancel in-flight rate-limiter waits immediately.
    gen_tx: watch::Sender<u64>,
    /// Serializes clipboard capture (focus check -> seq -> sendshortcut -> wait -> focus verify)
    /// so overlapping hotkeys cannot share a single clipboard selection event.
    capture_lock: Mutex<()>,
    last_trigger: Mutex<Option<Instant>>,
    shutdown_tx: mpsc::UnboundedSender<()>,
}

impl DaemonState {
    fn bump_generation(&self) -> u64 {
        let next = self.active_gen.fetch_add(1, Ordering::SeqCst) + 1;
        let _ = self.gen_tx.send(next);
        next
    }

    fn is_current_gen(&self, req_gen: u64) -> bool {
        self.active_gen.load(Ordering::SeqCst) == req_gen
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
    let active_gen = Arc::new(AtomicU64::new(0));
    let (gen_tx, _gen_rx) = watch::channel(0u64);

    let ui = UiSupervisor::new(
        ui_path.clone(),
        config.overlay.renderer.clone(),
        active_gen.clone(),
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
        active_gen,
        gen_tx,
        capture_lock: Mutex::new(()),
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

    state.ui.send_raw(&UiCommand::Quit).await;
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
            // Invalidate any pending async price-check and clear replayable overlay state.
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

    // Reserve a unique monotonic generation and cancel any older in-flight check.
    let req_gen = state.bump_generation();

    // Serialize clipboard capture + focus verification so overlapping hotkeys cannot share
    // one clipboard selection event or dispatch Ctrl+C to a window that lost focus.
    // Geometry queries happen AFTER clipboard capture so nothing delays the focus check -> Ctrl+C window.
    let (item_text, verified_active) = if let Some(text) = raw_text {
        (text, None)
    } else if from_clipboard || cfg.clipboard.copy_mode == CopyMode::Manual {
        let _cap = state.capture_lock.lock().await;
        if !state.is_current_gen(req_gen) {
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
        let _cap = state.capture_lock.lock().await;
        if !state.is_current_gen(req_gen) {
            return ClientResponse::Ok {
                message: Some("superseded".into()),
            };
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

        if !state.is_current_gen(req_gen) {
            return ClientResponse::Ok {
                message: Some("cancelled".into()),
            };
        }

        let seq_before = state.clipboard.current_seq();
        if let Err(e) = hypr::send_copy_shortcut_to_address(&target_address).await {
            return ClientResponse::Error {
                message: format!("sendshortcut failed: {e}"),
            };
        }

        let maybe_event = state
            .clipboard
            .wait_for_event(
                seq_before,
                Duration::from_millis(cfg.clipboard.copy_timeout_ms),
            )
            .await;

        if !state.is_current_gen(req_gen) {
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

    if !state.is_current_gen(req_gen) {
        return ClientResponse::Ok {
            message: Some("cancelled".into()),
        };
    }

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

    // Run network pricing asynchronously so the CLI hotkey returns immediately.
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

/// Manages the separate `poe-overlay-ui` process, connection lifecycle, crash recovery,
/// and delivery of the latest active generation's overlay command.
#[derive(Clone)]
struct UiSupervisor {
    ui_sock_path: PathBuf,
    renderer: String,
    active_gen: Arc<AtomicU64>,
    conn_seq: Arc<AtomicU64>,
    active_conn: Arc<RwLock<Option<UiConn>>>,
    /// Latest non-hidden UI command for crash recovery replay if UI dies mid-request.
    last_active_cmd: Arc<RwLock<Option<(u64, UiCommand)>>>,
    child: Arc<Mutex<Option<Child>>>,
}

impl UiSupervisor {
    fn new(ui_sock_path: PathBuf, renderer: String, active_gen: Arc<AtomicU64>) -> Self {
        Self {
            ui_sock_path,
            renderer,
            active_gen,
            conn_seq: Arc::new(AtomicU64::new(1)),
            active_conn: Arc::new(RwLock::new(None)),
            last_active_cmd: Arc::new(RwLock::new(None)),
            child: Arc::new(Mutex::new(None)),
        }
    }

    fn spawn_accept_loop(&self, listener: UnixListener) {
        let conn_slot = self.active_conn.clone();
        let conn_seq = self.conn_seq.clone();
        let last_cmd_slot = self.last_active_cmd.clone();
        let active_gen = self.active_gen.clone();

        tokio::spawn(async move {
            loop {
                match listener.accept().await {
                    Ok((stream, _)) => {
                        let conn_id = conn_seq.fetch_add(1, Ordering::SeqCst);
                        info!(conn_id, "poe-overlay-ui connected");
                        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel::<String>();

                        // Replay the latest active (non-hidden) card if UI just respawned mid-lookup.
                        {
                            let last = last_cmd_slot.read().await;
                            if let Some((cmd_gen, ref cmd)) = *last
                                && active_gen.load(Ordering::SeqCst) == cmd_gen
                                && let Ok(mut line) = serde_json::to_string(cmd)
                            {
                                line.push('\n');
                                let _ = cmd_tx.send(line);
                            }
                        }

                        *conn_slot.write().await = Some(UiConn {
                            id: conn_id,
                            tx: cmd_tx,
                        });

                        let (reader, mut writer) = stream.into_split();
                        let cleanup_slot = conn_slot.clone();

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
                            let mut slot = cleanup_slot.write().await;
                            if slot.as_ref().is_some_and(|c| c.id == conn_id) {
                                *slot = None;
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
        self.active_conn
            .read()
            .await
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

    /// Persist the latest state for `req_gen`, respawn UI if it crashed mid-lookup,
    /// verify `req_gen` is still current, and deliver the command.
    async fn deliver_for_gen(&self, req_gen: u64, cmd: UiCommand) {
        if self.active_gen.load(Ordering::SeqCst) != req_gen {
            return;
        }
        *self.last_active_cmd.write().await = Some((req_gen, cmd.clone()));

        let was_connected = self.is_connected().await;
        if !was_connected {
            self.ensure_running().await;
            // On reconnect, the accept loop already replayed `last_active_cmd` if still current.
            return;
        }

        if self.active_gen.load(Ordering::SeqCst) != req_gen {
            return;
        }
        if !self.send_raw(&cmd).await {
            // Connection dropped right during send -> respawn and let accept loop replay.
            self.ensure_running().await;
        }
    }

    async fn hide(&self, up_to_request_id: u64) {
        *self.last_active_cmd.write().await = None;
        let _ = self
            .send_raw(&UiCommand::Hide { up_to_request_id })
            .await;
    }

    async fn send_raw(&self, cmd: &UiCommand) -> bool {
        let Ok(mut line) = serde_json::to_string(cmd) else {
            return false;
        };
        line.push('\n');

        let guard = self.active_conn.read().await;
        if let Some(conn) = guard.as_ref() {
            conn.tx.send(line).is_ok()
        } else {
            false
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
