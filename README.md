# poe-overlay (v0.1 — Phase 0 MVP)

Hyprland-native, lightweight open-source Path of Exile 2 overlay and multitool.

## Architecture (v0.1)

- **`crates/poe-core`** — pure Rust library without UI/GTK dependencies:
  - PoE 2 clipboard item parser (currency, gear, uniques, magic affix base resolution, waystones, gems, DPS, `Ctrl+Alt+C` tiers, corrupted state)
  - Pricing engine (`poe.ninja` PoE 2 exchange + active league auto-discovery; official `trade2` search + fetch with Narrow/Wide modes, slot category & corrupted filters, unique roll filtering, outlier trimming)
  - GGG `X-Rate-Limit-*` (IP & Account scopes) / `Retry-After` (delta-seconds & HTTP-date) rate limiter with cancellation support and disk-backed TTL cache (`~/.cache/poe-overlay`)
  - Hyprland IPC helpers (`activewindow` focus guard bound to window address, `sendshortcut CTRL, C`, logical-pixel multi-monitor placement)
  - Native Wayland `zwlr`/`ext_data_control_manager_v1` clipboard subscriber for one-key capture (`send_shortcut` mode), `wl-paste` reads for `manual` mode
- **`crates/poe-daemon` (`poe-overlay`)** — headless daemon (no GTK linked, exclusive `daemon.lock`, private `0700` runtime dir, `0600` config) + thin CLI `poe-overlay ipc <cmd>`.
- **`crates/poe-overlay-ui` (`poe-overlay-ui`)** — lightweight **GTK4 + `gtk4-layer-shell`** overlay (`Layer::Overlay`, `KeyboardMode::None`, empty `input_region` click-through, real unmap on hide, actual-size monitor edge clamping, `GSK_RENDERER=cairo` by default).

## Requirements

- Linux + Hyprland (`hyprctl`)
- `wl-clipboard` (`wl-paste`)
- `gtk4` and `gtk4-layer-shell`
- Rust toolchain (`cargo`, `rustc`)

## Build

```bash
cargo build --release
```

Binaries are placed in `target/release/poe-overlay` and `target/release/poe-overlay-ui`.

## Quick Start

1. Install both binaries side by side into a directory on Hyprland's `PATH` (the hotkeys call
   `poe-overlay` by name, the daemon launches `poe-overlay-ui` from its own directory, and
   [contrib/poe-overlay.service](contrib/poe-overlay.service) expects `~/.local/bin`):
   ```bash
   install -Dm755 -t ~/.local/bin target/release/poe-overlay target/release/poe-overlay-ui
   ```
   If `~/.local/bin` is not on the `PATH` Hyprland was started with, use absolute paths in the
   binds below (e.g. `exec, ~/.local/bin/poe-overlay ipc price-check`).
2. Initialize config (`~/.config/poe-overlay/config.toml`):
   ```bash
   poe-overlay config init
   ```
3. Start the headless daemon (or use `exec-once` / the systemd unit from `contrib/`):
   ```bash
   poe-overlay daemon
   ```
4. Add hotkeys & layerrules from [contrib/hyprland.conf](contrib/hyprland.conf) to `~/.config/hypr/hyprland.conf`:
   ```hyprlang
   layerrule = no_anim on, match:namespace poe-overlay
   bind = CTRL ALT, D, exec, poe-overlay ipc price-check
   bind = CTRL ALT SHIFT, D, exec, poe-overlay ipc price-check --mode wide
   bind = CTRL ALT, X, exec, poe-overlay ipc hide
   ```
5. Price-check an item. With the default `copy_mode = "manual"`:
   1. hover the item in PoE 2 and press **Ctrl+C** yourself;
   2. press **Ctrl+Alt+D** (or **Ctrl+Alt+Shift+D** for a wide search).

   Skipping step 1 prices whatever item is currently in the clipboard. For one-key price-checks
   (the hotkey injects Ctrl+C into the game), opt in with:
   ```toml
   [clipboard]
   copy_mode = "send_shortcut"
   ```
   This is a ToS gray zone and best-effort; see the caveats in
   [contrib/hyprland.conf](contrib/hyprland.conf) and [docs/PLAN.md](docs/PLAN.md).
6. Useful CLI commands:
   ```bash
   poe-overlay ipc status
   poe-overlay ipc price-check --from-clipboard
   poe-overlay ipc hide
   poe-overlay spike
   ```

## Docs

- [docs/PLAN.md](docs/PLAN.md) — roadmap (v0.1–v1.0) and Hyprland architecture
- [docs/RESEARCH.md](docs/RESEARCH.md) — ecosystem research
