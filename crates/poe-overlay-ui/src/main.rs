mod panel;

use clap::Parser;
use gtk4::gdk;
use gtk4::glib;
use gtk4::prelude::*;
use gtk4::{Application, CssProvider, STYLE_PROVIDER_PRIORITY_APPLICATION};
use panel::PricePanel;
use poe_core::config::Config;
use poe_core::hypr::OverlayPlacement;
use poe_core::ipc::UiCommand;
use poe_core::item::parse_item;
use poe_core::pricing::{Listing, PriceResult, PriceSource};
use poe_core::ratelimit::RateLimitStatus;
use std::cell::RefCell;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(
    name = "poe-overlay-ui",
    version,
    about = "GTK4 + gtk4-layer-shell overlay UI for poe-overlay"
)]
struct Cli {
    /// Path to daemon UI Unix socket
    #[arg(long)]
    socket: Option<PathBuf>,
    /// Expected parent daemon PID; exit immediately if parent disappears before connect
    #[arg(long)]
    parent_pid: Option<u32>,
    /// Show a local demo price card for N seconds and exit (for Hyprland spike verification)
    #[arg(long)]
    demo_secs: Option<u64>,
    /// Monitor connector override for --demo-secs (e.g. DP-1 or HDMI-A-1)
    #[arg(long)]
    monitor: Option<String>,
    /// Left margin (logical px) for --demo-secs
    #[arg(long, default_value_t = 40)]
    left: i32,
    /// Top margin (logical px) for --demo-secs
    #[arg(long, default_value_t = 40)]
    top: i32,
}

fn main() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .init();

    let cli = Cli::parse();
    let socket_path = match cli.socket {
        Some(p) => p,
        None => match Config::ui_socket_path() {
            Ok(p) => p,
            Err(e) => {
                error!(error = %e, "cannot resolve secure UI socket path");
                std::process::exit(1);
            }
        },
    };
    let parent_pid = cli.parent_pid;
    let demo_secs = cli.demo_secs;
    let demo_monitor = cli.monitor.unwrap_or_default();
    let demo_left = cli.left;
    let demo_top = cli.top;

    let app = Application::builder()
        .application_id("dev.pechatov.PoeOverlayUi")
        .flags(gtk4::gio::ApplicationFlags::NON_UNIQUE)
        .build();

    let hold_guard: Rc<RefCell<Option<gtk4::gio::ApplicationHoldGuard>>> =
        Rc::new(RefCell::new(None));

    app.connect_activate(move |app| {
        if !gtk4_layer_shell::is_supported() {
            error!(
                "wlr-layer-shell is not supported on this display (ensure Wayland backend and libgtk4-layer-shell is loaded first); refusing to open a regular window"
            );
            std::process::exit(2);
        }
        load_css();

        // Keep process warm even while the overlay surface is unmapped (hidden).
        *hold_guard.borrow_mut() = Some(app.hold());

        let panel = Rc::new(PricePanel::new(app));

        if let Some(secs) = demo_secs {
            run_demo(&panel, app, &hold_guard, secs, &demo_monitor, demo_left, demo_top);
            return;
        }

        spawn_socket_reader(
            socket_path.clone(),
            parent_pid,
            panel.clone(),
            app.clone(),
            hold_guard.clone(),
        );
    });

    // Pass empty args to GTK so our clap flags are not rejected by GApplication.
    let empty_args: [&str; 0] = [];
    app.run_with_args(&empty_args);
}

fn load_css() {
    let provider = CssProvider::new();
    provider.load_from_string(include_str!("style.css"));
    if let Some(display) = gdk::Display::default() {
        gtk4::style_context_add_provider_for_display(
            &display,
            &provider,
            STYLE_PROVIDER_PRIORITY_APPLICATION,
        );
    }
}

const MAX_INITIAL_CONNECT_ATTEMPTS: u32 = 20;
/// Bounded so a stalled GTK main loop backs up into the socket instead of growing memory; the
/// daemon then sees missing heartbeat replies and restarts the UI.
const UI_COMMAND_QUEUE: usize = 64;

fn parent_still_alive(expected_parent_pid: Option<u32>) -> bool {
    match expected_parent_pid {
        Some(expected) => std::os::unix::process::parent_id() == expected,
        None => true,
    }
}

fn spawn_socket_reader(
    socket_path: PathBuf,
    parent_pid: Option<u32>,
    panel: Rc<PricePanel>,
    app: Application,
    hold_guard: Rc<RefCell<Option<gtk4::gio::ApplicationHoldGuard>>>,
) {
    let (tx, rx) = std::sync::mpsc::sync_channel::<UiCommand>(UI_COMMAND_QUEUE);
    // Write half shared with the GTK main loop, which answers heartbeats itself.
    let pong_writer: Arc<Mutex<Option<UnixStream>>> = Arc::new(Mutex::new(None));
    let pong_writer_loop = pong_writer.clone();

    // Poll channel cleanly on the GTK main loop without pulling in extra async crates.
    let panel_ref = panel.clone();
    let app_ref = app.clone();
    let hold_ref = hold_guard.clone();
    glib::timeout_add_local(Duration::from_millis(12), move || {
        while let Ok(cmd) = rx.try_recv() {
            match cmd {
                UiCommand::ShowLoading {
                    request_id,
                    item,
                    placement,
                    league,
                    opacity,
                    auto_hide_secs,
                } => {
                    panel_ref.show_loading(
                        request_id,
                        &item,
                        &placement,
                        &league,
                        opacity,
                        auto_hide_secs,
                    );
                }
                UiCommand::ShowPrice {
                    request_id,
                    item,
                    price,
                    placement,
                    rate_limit,
                    opacity,
                    auto_hide_secs,
                } => {
                    panel_ref.show_price(
                        request_id,
                        &item,
                        &price,
                        &placement,
                        &rate_limit,
                        opacity,
                        auto_hide_secs,
                    );
                }
                UiCommand::ShowError {
                    request_id,
                    title,
                    message,
                    placement,
                    opacity,
                    auto_hide_secs,
                } => {
                    panel_ref.show_error(
                        request_id,
                        &title,
                        &message,
                        &placement,
                        opacity,
                        auto_hide_secs,
                    );
                }
                UiCommand::Hide { up_to_request_id } => panel_ref.hide(up_to_request_id),
                UiCommand::Ping => {
                    if let Some(w) = pong_writer_loop.lock().unwrap().as_mut()
                        && let Err(e) = w.write_all(b"pong\n")
                    {
                        warn!(error = %e, "failed to answer daemon heartbeat");
                    }
                }
                UiCommand::Quit => {
                    info!("received Quit from daemon; exiting poe-overlay-ui");
                    panel_ref.hide(u64::MAX);
                    hold_ref.borrow_mut().take();
                    app_ref.quit();
                    return glib::ControlFlow::Break;
                }
            }
        }
        glib::ControlFlow::Continue
    });

    thread::spawn(move || {
        let mut attempts = 0u32;
        loop {
            if !parent_still_alive(parent_pid) {
                warn!(?parent_pid, "parent daemon exited before UI connected; exiting");
                let _ = tx.send(UiCommand::Quit);
                return;
            }
            match UnixStream::connect(&socket_path) {
                Ok(stream) => {
                    info!(socket = %socket_path.display(), "connected to poe-overlay daemon");
                    match stream.try_clone() {
                        Ok(w) => {
                            let _ = w.set_write_timeout(Some(Duration::from_millis(500)));
                            *pong_writer.lock().unwrap() = Some(w);
                        }
                        Err(e) => warn!(error = %e, "cannot clone UI socket for heartbeat replies"),
                    }
                    let reader = BufReader::new(stream);
                    for line in reader.lines() {
                        match line {
                            Ok(raw) if !raw.trim().is_empty() => {
                                match serde_json::from_str::<UiCommand>(&raw) {
                                    Ok(cmd) => {
                                        let is_quit = matches!(cmd, UiCommand::Quit);
                                        if tx.send(cmd).is_err() || is_quit {
                                            return;
                                        }
                                    }
                                    Err(e) => warn!(error = %e, "invalid UiCommand JSON"),
                                }
                            }
                            Ok(_) => {}
                            Err(e) => {
                                warn!(error = %e, "socket read error");
                                break;
                            }
                        }
                    }
                    warn!("daemon UI socket closed; exiting");
                    let _ = tx.send(UiCommand::Quit);
                    return;
                }
                Err(e) => {
                    attempts += 1;
                    if !parent_still_alive(parent_pid) || attempts >= MAX_INITIAL_CONNECT_ATTEMPTS {
                        error!(
                            socket = %socket_path.display(),
                            attempts,
                            error = %e,
                            "could not connect to daemon socket; exiting"
                        );
                        let _ = tx.send(UiCommand::Quit);
                        return;
                    }
                    warn!(
                        socket = %socket_path.display(),
                        attempt = attempts,
                        error = %e,
                        "waiting for daemon socket"
                    );
                    thread::sleep(Duration::from_millis(250));
                }
            }
        }
    });
}

fn run_demo(
    panel: &Rc<PricePanel>,
    app: &Application,
    hold_guard: &Rc<RefCell<Option<gtk4::gio::ApplicationHoldGuard>>>,
    secs: u64,
    monitor: &str,
    left: i32,
    top: i32,
) {
    let sample_raw = r#"Item Class: Quarterstaves
Rarity: Rare
Blight Spire
Expert Gothic Quarterstaff
--------
Quality: +20% (augmented)
Physical Damage: 185-315 (augmented)
Elemental Damage: 42-88 (augmented)
Critical Hit Chance: 11.50%
Attacks per Second: 1.68 (augmented)
--------
Item Level: 82
--------
+40% to Physical Damage (rune)
--------
142% increased Physical Damage
Adds 24 to 48 Physical Damage
20% increased Attack Speed
+28 to Dexterity"#;

    let item = parse_item(sample_raw).expect("sample item parses");
    let price = PriceResult {
        source: PriceSource::Trade2,
        currency: "divine".into(),
        min: 3.5,
        median: 4.0,
        mean: 4.2,
        total_listings: Some(18),
        exchange_volume: None,
        exchange_volume_currency: None,
        listings: vec![
            Listing {
                amount: 3.5,
                currency: "divine".into(),
                account: "exile1".into(),
                indexed: "2026-12-04T19:20:00Z".into(),
                stack_size: None,
            },
            Listing {
                amount: 4.0,
                currency: "divine".into(),
                account: "exile2".into(),
                indexed: "2026-12-04T19:15:00Z".into(),
                stack_size: None,
            },
            Listing {
                amount: 4.0,
                currency: "divine".into(),
                account: "exile3".into(),
                indexed: "2026-12-04T18:55:00Z".into(),
                stack_size: None,
            },
        ],
        stack_total: None,
        trade_url: None,
        mode_used: "narrow (3 mods)".into(),
        cached: false,
        unpriced: false,
        skip_cache: false,
        note: None,
        league: Some("Runes of Aldur".into()),
        league_stale: false,
    };
    let placement = OverlayPlacement {
        monitor_name: monitor.to_string(),
        margin_left: left,
        margin_top: top,
        is_fallback: monitor.is_empty(),
        anchor_corner: None,
    };
    let rl = RateLimitStatus {
        wait_secs: 0,
        summary: "2/5 (10s)".into(),
        throttled: false,
    };

    panel.show_price(1, &item, &price, &placement, &rl, 0.94, 0);

    let panel_hide = panel.clone();
    let app_quit = app.clone();
    let hold_drop = hold_guard.clone();
    glib::timeout_add_local_once(Duration::from_secs(secs), move || {
        panel_hide.hide(u64::MAX);
        // Give Wayland one frame to commit unmap before exiting so callers can observe unmapped state.
        glib::timeout_add_local_once(Duration::from_millis(200), move || {
            hold_drop.borrow_mut().take();
            app_quit.quit();
        });
    });
}
