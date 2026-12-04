use anyhow::{Context, Result};
use poe_core::clipboard::{ClipboardWatcher, read_clipboard_text};
use poe_core::config::{Config, CopyMode, SearchMode};
use poe_core::hypr::{self, OverlayPlacement};
use poe_core::ipc::{ClientRequest, ClientResponse, DaemonStatus, UiCommand};
use poe_core::item::{is_poe_item_text, parse_item};
use poe_core::pricing::PricingEngine;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::process::{Child, Command};
use tokio::sync::{Mutex, RwLock, mpsc};
use tracing::{debug, error, info, warn};

struct DaemonState {
    config: RwLock<Config>,
    pricing: RwLock<Arc<PricingEngine>>,
    clipboard: ClipboardWatcher,
    ui: UiSupervisor,
    request_counter: AtomicU64,
    last_trigger: Mutex<Option<Instant>>,
    shutdown_tx: mpsc::UnboundedSender<()>,
}

pub async fn run(no_preload_ui: bool) -> Result<()> {
    let config = Config::load()?;
    let _ = config.save_default_if_missing();

    let runtime_dir = Config::runtime_dir();
    fs::create_dir_all(&runtime_dir)?;

    let ctl_path = Config::control_socket_path();
    let ui_path = Config::ui_socket_path();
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

    let pricing = Arc::new(PricingEngine::new(config.clone())?);
    let clipboard = ClipboardWatcher::spawn();
    let ui = UiSupervisor::new(ui_path.clone(), config.overlay.renderer.clone());
    ui.spawn_accept_loop(ui_listener);

    if !no_preload_ui {
        ui.ensure_running().await;
    }

    let (shutdown_tx, mut shutdown_rx) = mpsc::unbounded_channel();
    let state = Arc::new(DaemonState {
        config: RwLock::new(config),
        pricing: RwLock::new(pricing),
        clipboard,
        ui,
        request_counter: AtomicU64::new(1),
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

    let _ = state.ui.send(&UiCommand::Quit).await;
    let _ = fs::remove_file(&ctl_path);
    let _ = fs::remove_file(&ui_path);
    Ok(())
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
            state.ui.send(&UiCommand::Hide).await;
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
            Ok(new_cfg) => match PricingEngine::new(new_cfg.clone()) {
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

    // Query Hyprland state in parallel (monitors, cursor, active window).
    let (monitors_res, cursor_res, active_res) = tokio::join!(
        hypr::get_monitors(),
        hypr::get_cursor_pos(),
        hypr::get_active_window()
    );
    let monitors = monitors_res.unwrap_or_default();
    let cursor = cursor_res.ok();
    let active = active_res.ok();

    let placement = hypr::compute_placement(
        &monitors,
        cursor,
        active.as_ref(),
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
    });

    // Determine item text: explicit text -> manual clipboard -> focus-guarded sendshortcut.
    let item_text = if let Some(text) = raw_text {
        text
    } else if from_clipboard || cfg.clipboard.copy_mode == CopyMode::Manual {
        match read_clipboard_text().await {
            Ok(t) => t,
            Err(e) => {
                return ClientResponse::Error {
                    message: format!("clipboard read failed: {e}"),
                };
            }
        }
    } else {
        // Focus guard: ignore hotkey when PoE 2 is not focused.
        let active_win = active.unwrap_or_default();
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

        let seq_before = state.clipboard.current_seq();
        let target_class = if !active_win.class.is_empty() {
            active_win.class.as_str()
        } else {
            cfg.game_window_classes
                .first()
                .map(String::as_str)
                .unwrap_or("steam_app_2694490")
        };

        if let Err(e) = hypr::send_copy_shortcut(target_class).await {
            return ClientResponse::Error {
                message: format!("sendshortcut failed: {e}"),
            };
        }

        let changed = state
            .clipboard
            .wait_for_change(seq_before, Duration::from_millis(cfg.clipboard.copy_timeout_ms))
            .await;

        if !changed && !cfg.clipboard.fallback_to_existing_item {
            debug!("no fresh clipboard event after sendshortcut (cursor probably not over item)");
            return ClientResponse::Ok {
                message: Some("no item copied".into()),
            };
        }

        match read_clipboard_text().await {
            Ok(t) => t,
            Err(e) => {
                return ClientResponse::Error {
                    message: format!("clipboard read failed: {e}"),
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

    let req_id = state.request_counter.fetch_add(1, Ordering::SeqCst);
    let pricing = state.pricing.read().await.clone();
    let league = pricing.active_league().await;

    // Ensure overlay UI is connected before pushing ShowLoading.
    state.ui.ensure_running().await;
    state
        .ui
        .send(&UiCommand::ShowLoading {
            request_id: req_id,
            item: item.clone(),
            placement: placement.clone(),
            league,
            opacity: cfg.overlay.opacity,
            auto_hide_secs: cfg.overlay.auto_hide_secs,
        })
        .await;

    let title_for_resp = item.display_title();

    // Run network pricing asynchronously so the CLI hotkey returns immediately (<10ms).
    let st = state.clone();
    tokio::spawn(async move {
        match pricing.price_item(&item, mode).await {
            Ok(price) => {
                let latest = st.request_counter.load(Ordering::SeqCst).saturating_sub(1);
                if req_id < latest {
                    debug!(req_id, latest, "dropping stale price response");
                    return;
                }
                let rl = pricing.rate_limit_status();
                st.ui
                    .send(&UiCommand::ShowPrice {
                        request_id: req_id,
                        item,
                        price,
                        placement,
                        rate_limit: rl,
                        opacity: cfg.overlay.opacity,
                        auto_hide_secs: cfg.overlay.auto_hide_secs,
                    })
                    .await;
            }
            Err(e) => {
                warn!(error = %e, item = %item.base_type, "price lookup failed");
                st.ui
                    .send(&UiCommand::ShowError {
                        request_id: req_id,
                        title: item.display_title(),
                        message: e.to_string(),
                        placement,
                        opacity: cfg.overlay.opacity,
                        auto_hide_secs: cfg.overlay.auto_hide_secs,
                    })
                    .await;
            }
        }
    });

    ClientResponse::Ok {
        message: Some(format!("checking {title_for_resp}")),
    }
}

/// Manages the separate `poe-overlay-ui` process and its JSON-lines Unix socket channel.
#[derive(Clone)]
struct UiSupervisor {
    ui_sock_path: PathBuf,
    renderer: String,
    tx: Arc<RwLock<Option<mpsc::UnboundedSender<String>>>>,
    child: Arc<Mutex<Option<Child>>>,
}

impl UiSupervisor {
    fn new(ui_sock_path: PathBuf, renderer: String) -> Self {
        Self {
            ui_sock_path,
            renderer,
            tx: Arc::new(RwLock::new(None)),
            child: Arc::new(Mutex::new(None)),
        }
    }

    fn spawn_accept_loop(&self, listener: UnixListener) {
        let tx_slot = self.tx.clone();
        tokio::spawn(async move {
            loop {
                match listener.accept().await {
                    Ok((stream, _)) => {
                        info!("poe-overlay-ui connected");
                        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel::<String>();
                        *tx_slot.write().await = Some(cmd_tx);

                        let (reader, mut writer) = stream.into_split();
                        let tx_slot_cleanup = tx_slot.clone();

                        tokio::spawn(async move {
                            let mut read_lines = BufReader::new(reader).lines();
                            loop {
                                tokio::select! {
                                    maybe_cmd = cmd_rx.recv() => {
                                        let Some(line) = maybe_cmd else { break };
                                        if let Err(e) = writer.write_all(line.as_bytes()).await {
                                            warn!(error = %e, "failed writing to poe-overlay-ui");
                                            break;
                                        }
                                    }
                                    read_res = read_lines.next_line() => {
                                        match read_res {
                                            Ok(Some(msg)) => debug!(msg = %msg, "message from UI"),
                                            Ok(None) | Err(_) => break,
                                        }
                                    }
                                }
                            }
                            info!("poe-overlay-ui disconnected");
                            let mut slot = tx_slot_cleanup.write().await;
                            // Clear slot if it still points to this disconnected channel.
                            if slot.as_ref().is_some_and(|s| s.is_closed()) {
                                *slot = None;
                            } else {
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
        self.tx
            .read()
            .await
            .as_ref()
            .is_some_and(|s| !s.is_closed())
    }

    async fn ensure_running(&self) {
        if self.is_connected().await {
            return;
        }

        let mut child_guard = self.child.lock().await;
        // Reap exited child if any.
        if let Some(child) = child_guard.as_mut() {
            match child.try_wait() {
                Ok(Some(status)) => {
                    warn!(?status, "previous poe-overlay-ui exited; respawning");
                    *child_guard = None;
                }
                Ok(None) => {
                    // Process is alive and likely still connecting; wait briefly.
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

    async fn send(&self, cmd: &UiCommand) {
        let Ok(mut line) = serde_json::to_string(cmd) else {
            return;
        };
        line.push('\n');

        let guard = self.tx.read().await;
        if let Some(tx) = guard.as_ref() {
            let _ = tx.send(line);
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
