mod client;
mod daemon;

use anyhow::Result;
use clap::{Parser, Subcommand, ValueEnum};
use poe_core::clipboard::{now_monotonic_ms, read_clipboard_text, run_clip_frame_blocking};
use poe_core::config::{Config, SearchMode};
use poe_core::hypr;
use poe_core::ipc::{ClientRequest, ClientResponse};
use poe_core::item::parse_item;
use std::io::Read;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(
    name = "poe-overlay",
    version,
    about = "Hyprland-native Path of Exile 2 overlay daemon and CLI"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Run the headless background daemon (no GTK linked)
    Daemon {
        /// Do not auto-spawn poe-overlay-ui on startup (spawn lazily on first show)
        #[arg(long)]
        no_preload_ui: bool,
    },
    /// Send a command to the running daemon over Unix socket
    Ipc {
        #[command(subcommand)]
        action: IpcAction,
    },
    /// Parse PoE 2 item text from stdin (or --clipboard) and dump JSON
    Parse {
        #[arg(long)]
        clipboard: bool,
    },
    /// Manage configuration file (~/.config/poe-overlay/config.toml)
    Config {
        #[command(subcommand)]
        action: ConfigAction,
    },
    /// Print Hyprland monitor, cursor, and placement diagnostics for the spike
    Spike,
    /// Internal helper used by `wl-paste --watch` to emit one atomic JSON frame per clipboard event
    #[command(hide = true)]
    ClipFrame,
}

#[derive(Clone, Copy, ValueEnum)]
enum CliMode {
    Narrow,
    Wide,
}

impl From<CliMode> for SearchMode {
    fn from(m: CliMode) -> Self {
        match m {
            CliMode::Narrow => SearchMode::Narrow,
            CliMode::Wide => SearchMode::Wide,
        }
    }
}

#[derive(Subcommand)]
enum IpcAction {
    /// Trigger a price check on the hovered item (or clipboard)
    PriceCheck {
        #[arg(long, value_enum)]
        mode: Option<CliMode>,
        /// Read current clipboard directly without focus guard / sendshortcut
        #[arg(long)]
        from_clipboard: bool,
        /// Pass item text explicitly (for testing)
        #[arg(long)]
        text: Option<String>,
    },
    /// Hide the active overlay panel (unmaps layer-shell surface)
    Hide,
    /// Query daemon status (league, UI connection, cache, rate-limit)
    Status,
    /// Reload ~/.config/poe-overlay/config.toml
    Reload,
    /// Gracefully stop the daemon and UI
    Quit,
}

#[derive(Subcommand)]
enum ConfigAction {
    /// Create default config.toml if missing and print its path
    Init,
    /// Print config file path
    Path,
}

fn main() -> Result<()> {
    // Capture `CLOCK_MONOTONIC` at process entry BEFORE initializing Tokio or clap so
    // `wl-paste --watch` hooks record arrival without ~15ms runtime-startup skew.
    let entry_mono_ms = now_monotonic_ms();
    if std::env::args_os().nth(1).as_deref() == Some(std::ffi::OsStr::new("clip-frame")) {
        if !run_clip_frame_blocking(entry_mono_ms)? {
            std::process::exit(124);
        }
        return Ok(());
    }

    tokio::runtime::Runtime::new()?.block_on(async_main(entry_mono_ms))
}

async fn async_main(entry_mono_ms: u64) -> Result<()> {
    let cli = Cli::parse();

    match cli.command {
        Commands::Daemon { no_preload_ui } => {
            init_logging();
            daemon::run(no_preload_ui).await
        }
        Commands::Ipc { action } => {
            let req = match action {
                IpcAction::PriceCheck {
                    mode,
                    from_clipboard,
                    text,
                } => ClientRequest::PriceCheck {
                    mode: mode.map(Into::into),
                    raw_text: text,
                    from_clipboard,
                },
                IpcAction::Hide => ClientRequest::Hide,
                IpcAction::Status => ClientRequest::Status,
                IpcAction::Reload => ClientRequest::ReloadConfig,
                IpcAction::Quit => ClientRequest::Quit,
            };
            let resp = client::send_request(&req).await?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
            if matches!(resp, ClientResponse::Error { .. }) {
                let _ = std::io::Write::flush(&mut std::io::stdout());
                std::process::exit(1);
            }
            Ok(())
        }
        Commands::Parse { clipboard } => {
            let text = if clipboard {
                read_clipboard_text().await?
            } else {
                let mut buf = String::new();
                std::io::stdin().read_to_string(&mut buf)?;
                buf
            };
            let item = parse_item(&text)?;
            println!("{}", serde_json::to_string_pretty(&item)?);
            Ok(())
        }
        Commands::Config { action } => match action {
            ConfigAction::Init => {
                let cfg = Config::load()?;
                let path = cfg.save_default_if_missing()?;
                println!("{}", path.display());
                Ok(())
            }
            ConfigAction::Path => {
                println!("{}", Config::config_path().display());
                Ok(())
            }
        },
        Commands::Spike => run_spike_diagnostics().await,
        Commands::ClipFrame => {
            if !run_clip_frame_blocking(entry_mono_ms)? {
                std::process::exit(124);
            }
            Ok(())
        }
    }
}

fn init_logging() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .init();
}

async fn run_spike_diagnostics() -> Result<()> {
    let cfg = Config::load().unwrap_or_default();
    let monitors = hypr::get_monitors().await?;
    let cursor = hypr::get_cursor_pos().await.ok();
    let active = hypr::get_active_window().await.ok();

    println!("=== Hyprland Monitors ===");
    for m in &monitors {
        let (lw, lh) = m.logical_size();
        println!(
            "  {} (id={}): phys={}x{} scale={:.2} logical={}x{} pos=({}, {}) focused={} vrr={} tearing={} solitaryBlocked={:?} directScanoutBlocked={:?}",
            m.name,
            m.id,
            m.width,
            m.height,
            m.scale,
            lw,
            lh,
            m.x,
            m.y,
            m.focused,
            m.vrr,
            m.actively_tearing,
            m.solitary_blocked_by,
            m.direct_scanout_blocked_by
        );
    }

    if let Some(c) = cursor {
        println!("\nCursor (logical): ({}, {})", c.x, c.y);
    }
    if let Some(w) = &active {
        println!(
            "Active window: class={:?} title={:?} monitor={} fullscreen={} fullscreenClient={} xwayland={}",
            w.class, w.title, w.monitor, w.fullscreen, w.fullscreen_client, w.xwayland
        );
    }

    if let Some(p) = hypr::compute_placement(
        &monitors,
        cursor,
        active.as_ref(),
        cfg.overlay.panel_width,
        cfg.overlay.panel_height,
        cfg.overlay.offset_x,
        cfg.overlay.offset_y,
        cfg.overlay.fallback_corner,
    ) {
        println!(
            "Computed placement: monitor={} left={} top={} fallback={}",
            p.monitor_name, p.margin_left, p.margin_top, p.is_fallback
        );
    }

    Ok(())
}
