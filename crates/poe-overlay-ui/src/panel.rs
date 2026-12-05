use gtk4::cairo;
use gtk4::gdk;
use gtk4::glib;
use gtk4::pango;
use gtk4::prelude::*;
use gtk4::{
    Application, ApplicationWindow, Box as GtkBox, Label, Orientation, PolicyType, ScrolledWindow,
    Separator,
};
use gtk4_layer_shell::{Edge, KeyboardMode, Layer, LayerShell};
use poe_core::config::Corner;
use poe_core::hypr::OverlayPlacement;
use poe_core::item::{ItemRarity, ModKind, ParsedItem};
use poe_core::pricing::PriceResult;
use poe_core::ratelimit::RateLimitStatus;
use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::Duration;
use tracing::{debug, info, warn};

const EDGE_PAD: i32 = 12;
const DEFAULT_CARD_WIDTH: i32 = 360;

/// Only the auto-hide of a `Final` card (price or error) dismisses its request; a `Loading`
/// card timing out just unmaps, so the still-running check can show its result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CardKind {
    Loading,
    Final,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CardLayoutBudget {
    card_width: i32,
    max_height: i32,
    max_width_chars: i32,
    max_listings: usize,
    max_mods: usize,
    compact: bool,
}

fn compute_card_budget(mon_w: i32, mon_h: i32) -> CardLayoutBudget {
    let avail_w = (mon_w - EDGE_PAD * 2).max(160);
    let card_width = DEFAULT_CARD_WIDTH.min(avail_w);
    let avail_h = (mon_h - EDGE_PAD * 2).max(140);
    let max_width_chars = ((card_width - 28).max(120) / 7).clamp(18, 48);
    let compact = card_width < 340 || avail_h < 420;
    let (max_listings, max_mods) = if avail_h < 280 {
        (1, 1)
    } else if avail_h < 420 {
        (2, 2)
    } else if avail_h < 560 {
        (3, 4)
    } else {
        (5, 6)
    };
    CardLayoutBudget {
        card_width,
        max_height: avail_h,
        max_width_chars,
        max_listings,
        max_mods,
        compact,
    }
}

pub struct PricePanel {
    window: ApplicationWindow,
    scroller: ScrolledWindow,
    card: GtkBox,
    last_request_id: Cell<u64>,
    /// Any Show* command with `request_id <= dismissed_up_to` is ignored (prevents late
    /// in-flight responses from reopening an already-hidden overlay).
    dismissed_up_to: Rc<Cell<u64>>,
    current_monitor: RefCell<Option<gdk::Monitor>>,
    current_budget: Cell<CardLayoutBudget>,
    /// Lines that may be dropped (newest first) when the measured card exceeds the monitor height.
    /// Price, title and footer are never listed here, so they always stay visible.
    optional_rows: RefCell<Vec<gtk4::Widget>>,
    timer_gen: Rc<Cell<u64>>,
}

impl PricePanel {
    pub fn new(app: &Application) -> Self {
        let window = ApplicationWindow::builder()
            .application(app)
            .decorated(false)
            .resizable(false)
            .focusable(false)
            .can_focus(false)
            .build();
        window.add_css_class("poe-overlay-window");

        // Configure wlr-layer-shell BEFORE the surface is realized.
        // Hyprland 0.56.2: OVERLAY renders reliably above true fullscreen;
        // KeyboardMode::None + empty input_region avoids stealing focus or releasing held mouse buttons.
        window.init_layer_shell();
        window.set_namespace(Some("poe-overlay"));
        window.set_layer(Layer::Overlay);
        window.set_keyboard_mode(KeyboardMode::None);
        window.set_exclusive_zone(-1);
        window.set_anchor(Edge::Top, true);
        window.set_anchor(Edge::Left, true);

        // Enforce empty input region (full click-through) on every realize and map.
        window.connect_realize(|w| {
            apply_empty_input_region(w);
        });
        window.connect_map(|w| {
            apply_empty_input_region(w);
        });

        let card = GtkBox::new(Orientation::Vertical, 4);
        card.add_css_class("poe-card");

        // Wrap card in a non-interactive ScrolledWindow with `PolicyType::External` on BOTH axes
        // so GTK4 decouples window minimum width/height from children and strictly enforces
        // `max_content_width`/`max_content_height` even under large fonts on narrow monitors.
        let scroller = ScrolledWindow::builder()
            .hscrollbar_policy(PolicyType::External)
            .vscrollbar_policy(PolicyType::External)
            .propagate_natural_width(true)
            .propagate_natural_height(true)
            .max_content_width(DEFAULT_CARD_WIDTH)
            .max_content_height(900)
            .child(&card)
            .build();
        window.set_child(Some(&scroller));

        Self {
            window,
            scroller,
            card,
            last_request_id: Cell::new(0),
            dismissed_up_to: Rc::new(Cell::new(0)),
            current_monitor: RefCell::new(None),
            current_budget: Cell::new(compute_card_budget(1920, 1080)),
            optional_rows: RefCell::new(Vec::new()),
            timer_gen: Rc::new(Cell::new(0)),
        }
    }

    pub fn show_loading(
        &self,
        request_id: u64,
        item: &ParsedItem,
        placement: &OverlayPlacement,
        league: &str,
        opacity: f64,
        auto_hide_secs: u64,
    ) {
        if request_id <= self.dismissed_up_to.get() || request_id < self.last_request_id.get() {
            debug!(request_id, "ignoring stale ShowLoading");
            return;
        }
        let (target_mon, budget) = self.resolve_monitor_and_budget(placement);
        self.clear_card(Some(item.rarity), false, budget);
        self.append_item_header(item, budget.max_width_chars);
        self.append_sep();

        let loading = Label::new(Some(&format!("Checking price in {league}…")));
        configure_wrapping_label(&loading, budget.max_width_chars);
        loading.add_css_class("poe-loading");
        self.card.append(&loading);

        self.append_mods(item, budget.max_mods, budget.max_width_chars);
        self.fit_card_to_budget(budget);
        // Without a countdown a long backoff would keep the loading card over the game. Its expiry
        // only unmaps the card: the request stays live, so its ShowPrice/ShowError still appears.
        self.present_at(
            request_id,
            placement,
            target_mon,
            opacity,
            auto_hide_secs,
            CardKind::Loading,
        );
    }

    pub fn show_price(
        &self,
        request_id: u64,
        item: &ParsedItem,
        price: &PriceResult,
        placement: &OverlayPlacement,
        rate_limit: &RateLimitStatus,
        opacity: f64,
        auto_hide_secs: u64,
    ) {
        if request_id <= self.dismissed_up_to.get() || request_id < self.last_request_id.get() {
            debug!(request_id, "ignoring stale ShowPrice");
            return;
        }
        let (target_mon, budget) = self.resolve_monitor_and_budget(placement);
        self.clear_card(Some(item.rarity), false, budget);
        self.append_item_header(item, budget.max_width_chars);
        self.append_sep();

        // Hero price row
        let price_row = GtkBox::new(Orientation::Horizontal, 8);
        let main_text = if price.unpriced {
            "No usable prices".to_string()
        } else if price.total_listings == Some(0) {
            "No listings".to_string()
        } else {
            format!(
                "{} {}",
                format_num(price.median),
                short_currency(&price.currency)
            )
        };
        let main_lbl = Label::new(Some(&main_text));
        // Wrappable so a long price + badges never forces the card wider than its budget.
        configure_wrapping_label(&main_lbl, budget.max_width_chars);
        main_lbl.set_hexpand(true);
        main_lbl.add_css_class("poe-price-main");
        price_row.append(&main_lbl);

        let src_badge = Label::new(Some(price.source.label()));
        src_badge.set_ellipsize(pango::EllipsizeMode::End);
        src_badge.add_css_class("poe-badge");
        price_row.append(&src_badge);

        if price.cached {
            let cached_badge = Label::new(Some("cached"));
            cached_badge.set_ellipsize(pango::EllipsizeMode::End);
            cached_badge.add_css_class("poe-badge");
            cached_badge.add_css_class("poe-badge-cached");
            price_row.append(&cached_badge);
        }
        self.card.append(&price_row);

        // Sub-line: min / listings or exchange volume / stack total
        let mut sub_parts = Vec::new();
        if !price.unpriced && (price.min - price.median).abs() > 0.01 && price.min > 0.0 {
            sub_parts.push(format!(
                "min {} {}",
                format_num(price.min),
                short_currency(&price.currency)
            ));
        }
        if let Some(count) = price.total_listings
            && count > 0
        {
            sub_parts.push(format!("{count} listings"));
        } else if let Some(vol) = price.exchange_volume
            && vol > 0
        {
            if let Some(ref vol_cur) = price.exchange_volume_currency {
                sub_parts.push(format!("vol {vol} {}", short_currency(vol_cur)));
            } else {
                sub_parts.push(format!("vol {vol}"));
            }
        }
        if let Some(stack_total) = price.stack_total
            && let Some(stack) = item.stack_size
            && stack > 1
        {
            sub_parts.push(format!(
                "stack ×{stack}: {} {}",
                format_num(stack_total),
                short_currency(&price.currency)
            ));
        }
        if let Some(note) = &price.note {
            sub_parts.push(note.clone());
        }
        if !sub_parts.is_empty() {
            let sub_lbl = Label::new(Some(&sub_parts.join("  •  ")));
            configure_wrapping_label(&sub_lbl, budget.max_width_chars);
            sub_lbl.add_css_class("poe-price-sub");
            self.card.append(&sub_lbl);
        }

        // Top listings (compact)
        if !price.listings.is_empty() && budget.max_listings > 0 {
            self.append_optional_sep();
            for l in price.listings.iter().take(budget.max_listings) {
                let text = format!(
                    "{:>6} {:<4}  {}",
                    format_num(l.amount),
                    short_currency(&l.currency),
                    compact_indexed(&l.indexed)
                );
                let lbl = Label::new(Some(&text));
                lbl.set_xalign(0.0);
                lbl.set_ellipsize(pango::EllipsizeMode::End);
                lbl.set_width_chars(1);
                lbl.set_max_width_chars(budget.max_width_chars);
                lbl.add_css_class("poe-listing-row");
                self.append_optional(&lbl);
            }
        }

        self.append_mods(item, budget.max_mods, budget.max_width_chars);

        // Footer (always includes confirmed league and stale indicator when applicable)
        self.append_sep();
        let mut footer_parts = Vec::new();
        if let Some(ref lg) = price.league
            && !lg.is_empty()
        {
            if price.league_stale {
                footer_parts.push(format!("{lg} (league stale)"));
            } else {
                footer_parts.push(lg.clone());
            }
        }
        footer_parts.push(price.mode_used.clone());
        if rate_limit.throttled {
            footer_parts.push(format!(
                "RL wait {}s ({})",
                rate_limit.wait_secs, rate_limit.summary
            ));
        } else {
            footer_parts.push(format!("RL: {}", rate_limit.summary));
        }
        let footer = Label::new(Some(&footer_parts.join("  •  ")));
        configure_wrapping_label(&footer, budget.max_width_chars);
        footer.add_css_class("poe-footer");
        self.card.append(&footer);

        self.fit_card_to_budget(budget);
        self.present_at(
            request_id,
            placement,
            target_mon,
            opacity,
            auto_hide_secs,
            CardKind::Final,
        );
    }

    pub fn show_error(
        &self,
        request_id: u64,
        title: &str,
        message: &str,
        placement: &OverlayPlacement,
        opacity: f64,
        auto_hide_secs: u64,
    ) {
        if request_id <= self.dismissed_up_to.get() || request_id < self.last_request_id.get() {
            debug!(request_id, "ignoring stale ShowError");
            return;
        }
        let (target_mon, budget) = self.resolve_monitor_and_budget(placement);
        self.clear_card(None, true, budget);

        let title_lbl = Label::new(Some(title));
        configure_wrapping_label(&title_lbl, budget.max_width_chars);
        title_lbl.add_css_class("poe-title");
        self.card.append(&title_lbl);

        self.append_sep();

        let err_lbl = Label::new(Some(message));
        configure_wrapping_label(&err_lbl, budget.max_width_chars);
        err_lbl.set_ellipsize(pango::EllipsizeMode::End);
        err_lbl.set_lines(error_max_lines(budget.max_height));
        err_lbl.add_css_class("poe-error-text");
        self.card.append(&err_lbl);

        self.present_at(
            request_id,
            placement,
            target_mon,
            opacity,
            auto_hide_secs.min(8),
            CardKind::Final,
        );
    }

    /// Real unmap: removes the OVERLAY layer surface from Hyprland's active layers
    /// so solitary/direct-scanout/tearing paths are not blocked while hidden.
    /// A delayed Hide (`up_to_request_id < last_request_id`) updates the dismissal watermark
    /// without hiding a newer active card or cancelling its timer.
    pub fn hide(&self, up_to_request_id: u64) {
        if up_to_request_id > self.dismissed_up_to.get() {
            self.dismissed_up_to.set(up_to_request_id);
        }
        if self.last_request_id.get() > up_to_request_id {
            debug!(
                up_to_request_id,
                current = self.last_request_id.get(),
                "ignoring delayed Hide for older request"
            );
            return;
        }
        self.timer_gen.set(self.timer_gen.get().wrapping_add(1));
        if self.window.is_visible() {
            debug!(up_to_request_id, "unmapping poe-overlay layer surface");
            self.window.set_visible(false);
        }
    }

    fn resolve_monitor_and_budget(
        &self,
        placement: &OverlayPlacement,
    ) -> (Option<gdk::Monitor>, CardLayoutBudget) {
        let mon = if !placement.monitor_name.is_empty() {
            match find_gdk_monitor(&placement.monitor_name) {
                Some(m) => Some(m),
                None => {
                    warn!(
                        connector = %placement.monitor_name,
                        "GdkMonitor not found for connector; falling back to first monitor"
                    );
                    first_gdk_monitor()
                }
            }
        } else {
            first_gdk_monitor()
        };
        let budget = match mon.as_ref() {
            Some(m) => {
                let g = m.geometry();
                compute_card_budget(g.width(), g.height())
            }
            None => compute_card_budget(1920, 1080),
        };
        (mon, budget)
    }

    fn clear_card(&self, rarity: Option<ItemRarity>, is_error: bool, budget: CardLayoutBudget) {
        while let Some(child) = self.card.first_child() {
            self.card.remove(&child);
        }
        self.optional_rows.borrow_mut().clear();
        self.current_budget.set(budget);
        // Hard upper bounds enforced by ScrolledWindow; GTK requires `min_content_width <=
        // max_content_width` at every setter call, so raise max before min when widening and
        // lower min before max when narrowing.
        apply_width_bounds(
            budget.card_width,
            self.scroller.max_content_width(),
            |w| self.scroller.set_min_content_width(w),
            |w| self.scroller.set_max_content_width(w),
        );
        self.scroller.set_max_content_height(budget.max_height);
        self.window.set_default_size(budget.card_width, -1);
        if budget.compact {
            self.card.add_css_class("poe-compact");
        } else {
            self.card.remove_css_class("poe-compact");
        }
        for cls in [
            "rarity-unique",
            "rarity-rare",
            "rarity-magic",
            "rarity-currency",
            "rarity-gem",
            "rarity-normal",
            "state-error",
        ] {
            self.card.remove_css_class(cls);
        }
        if is_error {
            self.card.add_css_class("state-error");
        } else if let Some(r) = rarity {
            self.card.add_css_class(rarity_css_class(r));
        }
    }

    fn append_item_header(&self, item: &ParsedItem, max_width_chars: i32) {
        let title_text = item.name.as_deref().unwrap_or(&item.base_type);
        let title = Label::new(Some(title_text));
        configure_wrapping_label(&title, max_width_chars);
        title.add_css_class("poe-title");
        title.add_css_class(rarity_css_class(item.rarity));
        self.card.append(&title);

        if item.name.is_some() {
            let sub = Label::new(Some(&item.base_type));
            configure_wrapping_label(&sub, max_width_chars);
            sub.add_css_class("poe-subtitle");
            self.card.append(&sub);
        }

        let mut meta = Vec::new();
        if let Some(ilvl) = item.item_level {
            meta.push(format!("iLvl {ilvl}"));
        }
        if let Some(q) = item.quality
            && q > 0
        {
            meta.push(format!("Q+{q}%"));
        }
        if let Some(tier) = item.waystone_tier {
            meta.push(format!("Tier {tier}"));
        }
        if let Some(glvl) = item.gem_level {
            meta.push(format!("Lvl {glvl}"));
        }
        if let Some(dps) = item.stats.dps {
            meta.push(format!("DPS {dps:.1}"));
        }
        if let Some(pdps) = item.stats.pdps {
            meta.push(format!("pDPS {pdps:.1}"));
        }
        if let Some(edps) = item.stats.edps {
            meta.push(format!("eDPS {edps:.1}"));
        }
        if let Some(es) = item.stats.energy_shield {
            meta.push(format!("ES {es}"));
        }
        if let Some(ev) = item.stats.evasion {
            meta.push(format!("EV {ev}"));
        }
        if let Some(ar) = item.stats.armour {
            meta.push(format!("AR {ar}"));
        }
        if item.corrupted {
            meta.push("Corrupted".into());
        }

        if !meta.is_empty() {
            let meta_lbl = Label::new(Some(&meta.join("  •  ")));
            configure_wrapping_label(&meta_lbl, max_width_chars);
            meta_lbl.add_css_class("poe-meta");
            if item.corrupted {
                meta_lbl.add_css_class("poe-corrupted");
            }
            self.append_optional(&meta_lbl);
        }
    }

    fn append_mods(&self, item: &ParsedItem, max_mods: usize, max_width_chars: i32) {
        if item.mods.is_empty() || max_mods == 0 {
            return;
        }
        self.append_optional_sep();
        for m in item.mods.iter().take(max_mods) {
            let prefix = match (&m.tier, m.kind) {
                (Some(t), _) => format!("[{t}] "),
                (None, ModKind::Implicit) => "(imp) ".to_string(),
                (None, ModKind::Fractured) => "(frac) ".to_string(),
                (None, ModKind::Rune) => "(rune) ".to_string(),
                (None, ModKind::Enchant) => "(ench) ".to_string(),
                _ => String::new(),
            };
            let lbl = Label::new(Some(&format!("{prefix}{}", m.text)));
            configure_wrapping_label(&lbl, max_width_chars);
            lbl.add_css_class("poe-mod-line");
            match m.kind {
                ModKind::Implicit => lbl.add_css_class("poe-mod-implicit"),
                ModKind::Rune => lbl.add_css_class("poe-mod-rune"),
                ModKind::Fractured => lbl.add_css_class("poe-mod-fractured"),
                _ => {}
            }
            self.append_optional(&lbl);
        }
        if item.mods.len() > max_mods {
            let more = Label::new(Some(&format!("+{} more mods", item.mods.len() - max_mods)));
            more.set_xalign(0.0);
            more.add_css_class("poe-meta");
            self.append_optional(&more);
        }
    }

    fn append_sep(&self) {
        let sep = Separator::new(Orientation::Horizontal);
        sep.add_css_class("poe-sep");
        self.card.append(&sep);
    }

    fn append_optional_sep(&self) {
        let sep = Separator::new(Orientation::Horizontal);
        sep.add_css_class("poe-sep");
        self.append_optional(&sep);
    }

    fn append_optional(&self, widget: &impl IsA<gtk4::Widget>) {
        self.card.append(widget);
        self.optional_rows
            .borrow_mut()
            .push(widget.clone().upcast());
    }

    /// Wrapped lines and font scaling make row-count budgets approximate, and the click-through
    /// overlay cannot be scrolled, so drop optional rows until the measured card fits.
    fn fit_card_to_budget(&self, budget: CardLayoutBudget) {
        loop {
            let (_, nat_h, _, _) = self.card.measure(Orientation::Vertical, budget.card_width);
            if nat_h <= budget.max_height {
                return;
            }
            let Some(row) = self.optional_rows.borrow_mut().pop() else {
                debug!(nat_h, max_h = budget.max_height, "card exceeds monitor even without optional rows");
                return;
            };
            self.card.remove(&row);
        }
    }

    fn present_at(
        &self,
        request_id: u64,
        placement: &OverlayPlacement,
        resolved_mon: Option<gdk::Monitor>,
        opacity: f64,
        auto_hide_secs: u64,
        kind: CardKind,
    ) {
        self.window.set_opacity(opacity.clamp(0.2, 1.0));

        let same_visible_request =
            self.window.is_visible() && self.last_request_id.get() == request_id;

        if !same_visible_request {
            // If moving to a new monitor or showing fresh, unmap first so set_monitor()
            // takes effect cleanly before the first mapped frame without a visible jump.
            if self.window.is_visible() {
                self.window.set_visible(false);
            }

            // Always bind layer-shell and margin clamping to the exact same GdkMonitor so
            // falling back never leaves the surface on a previous output with mismatched geometry.
            if let Some(ref mon) = resolved_mon {
                self.window.set_monitor(Some(mon));
            }
            *self.current_monitor.borrow_mut() = resolved_mon;

            let (clamped_left, clamped_top) = self.clamp_margins_to_actual_card(placement);
            self.window.set_margin(Edge::Left, clamped_left);
            self.window.set_margin(Edge::Top, clamped_top);
            self.window.present();
            apply_empty_input_region(&self.window);
            info!(
                monitor = %placement.monitor_name,
                left = clamped_left,
                top = clamped_top,
                "mapped poe-overlay layer surface"
            );
        } else {
            // Card content grew (e.g. ShowLoading -> ShowPrice): re-clamp margins against the
            // monitor's logical bounds using the actual measured card size without calling set_monitor().
            let (clamped_left, clamped_top) = self.clamp_margins_to_actual_card(placement);
            self.window.set_margin(Edge::Left, clamped_left);
            self.window.set_margin(Edge::Top, clamped_top);
            apply_empty_input_region(&self.window);
        }

        self.last_request_id.set(request_id);

        // Schedule auto-hide timer (cancelling any previous timer via generation counter).
        let next_gen = self.timer_gen.get().wrapping_add(1);
        self.timer_gen.set(next_gen);
        if auto_hide_secs > 0 {
            let gen_ref = self.timer_gen.clone();
            let dismissed_ref = self.dismissed_up_to.clone();
            let win = self.window.clone();
            glib::timeout_add_local_once(Duration::from_secs(auto_hide_secs), move || {
                if gen_ref.get() == next_gen {
                    if kind == CardKind::Final && request_id > dismissed_ref.get() {
                        dismissed_ref.set(request_id);
                    }
                    if win.is_visible() {
                        debug!(request_id, "auto-hiding poe-overlay layer surface");
                        win.set_visible(false);
                    }
                }
            });
        }
    }

    fn clamp_margins_to_actual_card(&self, placement: &OverlayPlacement) -> (i32, i32) {
        let (req_left, req_top) = (placement.margin_left, placement.margin_top);
        let budget = self.current_budget.get();
        let (min_w, nat_w, _, _) = self.scroller.measure(Orientation::Horizontal, -1);
        // GTK never allocates less than the minimum width, so position by at least that much
        // even if it exceeds the budget (e.g. large fonts on a narrow output).
        let width = nat_w
            .clamp(budget.card_width.min(160), budget.card_width)
            .max(min_w);
        let (_, nat_h, _, _) = self.scroller.measure(Orientation::Vertical, width);
        let height = nat_h.clamp(80, budget.max_height);

        let mon_opt = self.current_monitor.borrow().clone().or_else(|| {
            gdk::Display::default().and_then(|d| {
                d.monitors()
                    .item(0)
                    .and_then(|o| o.downcast::<gdk::Monitor>().ok())
            })
        });

        let Some(mon) = mon_opt else {
            return (req_left.max(EDGE_PAD), req_top.max(EDGE_PAD));
        };
        let geom = mon.geometry();
        card_margins(
            placement.anchor_corner,
            (req_left, req_top),
            (geom.width(), geom.height()),
            (width, height),
        )
    }
}

/// Final top/left margins for a card of measured `card` size on a `monitor`-sized output. A
/// fallback card hugs its corner using the MEASURED size (the daemon only had an estimate);
/// a cursor-placed card keeps its requested margins, clamped on-screen.
fn card_margins(
    anchor: Option<Corner>,
    requested: (i32, i32),
    monitor: (i32, i32),
    card: (i32, i32),
) -> (i32, i32) {
    let max_left = (monitor.0 - card.0 - EDGE_PAD).max(EDGE_PAD);
    let max_top = (monitor.1 - card.1 - EDGE_PAD).max(EDGE_PAD);
    match anchor {
        Some(Corner::TopLeft) => (EDGE_PAD, EDGE_PAD),
        Some(Corner::TopRight) => (max_left, EDGE_PAD),
        Some(Corner::BottomLeft) => (EDGE_PAD, max_top),
        Some(Corner::BottomRight) => (max_left, max_top),
        None => (
            requested.0.clamp(EDGE_PAD, max_left),
            requested.1.clamp(EDGE_PAD, max_top),
        ),
    }
}

/// Line cap for error text so the title and message never overflow a short monitor
/// (~70 px of card chrome, ~18 px per wrapped line).
fn error_max_lines(max_height: i32) -> i32 {
    ((max_height - 70) / 18).clamp(2, 20)
}

/// Configure a wrapping label so even long unbroken tokens (e.g. URLs in ShowError) break at
/// character boundaries instead of expanding the overlay card beyond `card_width`.
fn configure_wrapping_label(lbl: &Label, max_width_chars: i32) {
    lbl.set_xalign(0.0);
    lbl.set_wrap(true);
    lbl.set_wrap_mode(pango::WrapMode::WordChar);
    lbl.set_width_chars(1);
    lbl.set_max_width_chars(max_width_chars);
}

fn apply_empty_input_region(window: &ApplicationWindow) {
    if let Some(surface) = window.surface() {
        let empty = cairo::Region::create();
        surface.set_input_region(Some(&empty));
    }
}

fn first_gdk_monitor() -> Option<gdk::Monitor> {
    gdk::Display::default().and_then(|d| {
        d.monitors()
            .item(0)
            .and_then(|o| o.downcast::<gdk::Monitor>().ok())
    })
}

fn find_gdk_monitor(connector: &str) -> Option<gdk::Monitor> {
    let display = gdk::Display::default()?;
    let monitors = display.monitors();
    for idx in 0..monitors.n_items() {
        if let Some(obj) = monitors.item(idx)
            && let Ok(mon) = obj.downcast::<gdk::Monitor>()
            && mon
                .connector()
                .is_some_and(|c| c.as_str().eq_ignore_ascii_case(connector))
        {
            return Some(mon);
        }
    }
    None
}

fn rarity_css_class(r: ItemRarity) -> &'static str {
    match r {
        ItemRarity::Unique => "rarity-unique",
        ItemRarity::Rare => "rarity-rare",
        ItemRarity::Magic => "rarity-magic",
        ItemRarity::Currency => "rarity-currency",
        ItemRarity::Gem => "rarity-gem",
        ItemRarity::Normal | ItemRarity::Unknown => "rarity-normal",
    }
}

fn short_currency(cur: &str) -> &str {
    match cur.to_ascii_lowercase().as_str() {
        "exalted" | "exalted orb" => "ex",
        "divine" | "divine orb" => "div",
        "chaos" | "chaos orb" => "chaos",
        "alchemy" | "orb of alchemy" => "alch",
        "regal" | "regal orb" => "regal",
        "vaal" | "vaal orb" => "vaal",
        _ => cur,
    }
}

fn format_num(v: f64) -> String {
    if v > 0.0 && v < 1.0 {
        // A positive price must never render as "0": keep two significant digits below 0.01
        // (0.00003 -> "0.00003"), and mark anything below the precision floor explicitly.
        if v < 1e-6 {
            return "<0.000001".to_string();
        }
        let formatted = if v < 0.01 {
            let decimals = ((-v.log10()).ceil() as usize + 1).min(7);
            format!("{v:.decimals$}")
        } else {
            format!("{v:.2}")
        };
        formatted
            .trim_end_matches('0')
            .trim_end_matches('.')
            .to_string()
    } else if (v - v.round()).abs() < 0.05 {
        format!("{:.0}", v.round())
    } else if v < 10.0 {
        format!("{v:.2}")
    } else {
        format!("{v:.1}")
    }
}

fn compact_indexed(raw: &str) -> &str {
    // ISO timestamp like "2026-12-04T19:30:00Z" -> show date/time compactly.
    if raw.len() >= 16 {
        &raw[5..16]
    } else {
        raw
    }
}

/// Update a `gtk4::ScrolledWindow`'s `(min_content_width, max_content_width)` pair without ever
/// violating GTK's `min_content_width <= max_content_width` invariant when switching between
/// narrow and wide outputs.
fn apply_width_bounds(
    new_width: i32,
    current_max: i32,
    set_min: impl FnOnce(i32),
    set_max: impl FnOnce(i32),
) {
    if new_width >= current_max {
        set_max(new_width);
        set_min(new_width);
    } else {
        set_min(new_width);
        set_max(new_width);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_num_preserves_small_positive_fractions() {
        assert_eq!(format_num(0.03), "0.03");
        assert_eq!(format_num(0.005), "0.005");
        assert_eq!(format_num(0.00003), "0.00003");
        assert_eq!(format_num(0.000034), "0.000034");
        assert_eq!(format_num(0.0000001), "<0.000001");
        assert_eq!(format_num(0.5), "0.5");
        assert_eq!(format_num(1.0), "1");
        assert_eq!(format_num(3.5), "3.50");
        assert_eq!(format_num(557.6), "557.6");
    }

    #[test]
    fn fallback_corner_uses_measured_card_size() {
        // Daemon estimated 460px height; the real card is 200px tall on a 1080p output.
        let (left, top) = card_margins(
            Some(Corner::BottomRight),
            (1920 - 420 - EDGE_PAD, 1080 - 460 - EDGE_PAD),
            (1920, 1080),
            (360, 200),
        );
        assert_eq!((left, top), (1920 - 360 - EDGE_PAD, 1080 - 200 - EDGE_PAD));

        let cursor = card_margins(None, (5000, 40), (1920, 1080), (360, 200));
        assert_eq!(cursor, (1920 - 360 - EDGE_PAD, 40));
    }

    #[test]
    fn card_budget_scales_down_and_compacts_on_small_monitors() {
        let small = compute_card_budget(360, 300);
        assert_eq!(small.card_width, 336);
        assert_eq!(small.max_height, 276);
        assert!(small.card_width + EDGE_PAD * 2 <= 360);
        assert!(small.max_height + EDGE_PAD * 2 <= 300);
        assert!(small.compact);
        assert!(small.max_listings <= 2);
        assert!(small.max_mods <= 2);

        assert_eq!(error_max_lines(small.max_height), 11);
        assert_eq!(error_max_lines(100), 2);

        let ultrawide = compute_card_budget(2752, 1152);
        assert_eq!(ultrawide.card_width, 360);
        assert_eq!(ultrawide.max_height, 1128);
        assert!(!ultrawide.compact);
        assert_eq!(ultrawide.max_listings, 5);
        assert_eq!(ultrawide.max_mods, 6);
    }

    #[test]
    fn moving_panel_from_narrow_to_wide_monitor_never_violates_min_le_max() {
        // Simulate GtkScrolledWindow enforcing `min <= max` on every individual setter call:
        // GTK rejects `set_min(w)` if `w > current_max` (and warns/rejects `set_max(w)` if `w < current_min`).
        let narrow = compute_card_budget(320, 400).card_width;
        let wide = compute_card_budget(2560, 1440).card_width;
        assert!(wide > narrow);

        let min_w = Cell::new(narrow);
        let max_w = Cell::new(narrow);

        // Transition narrow -> wide: max MUST be raised before min.
        apply_width_bounds(
            wide,
            max_w.get(),
            |w| {
                assert!(w <= max_w.get(), "GTK rejects min={w} > max={}", max_w.get());
                min_w.set(w);
            },
            |w| {
                assert!(w >= min_w.get(), "GTK rejects max={w} < min={}", min_w.get());
                max_w.set(w);
            },
        );
        assert_eq!((min_w.get(), max_w.get()), (wide, wide));

        // Transition wide -> narrow: min MUST be lowered before max.
        apply_width_bounds(
            narrow,
            max_w.get(),
            |w| {
                assert!(w <= max_w.get(), "GTK rejects min={w} > max={}", max_w.get());
                min_w.set(w);
            },
            |w| {
                assert!(w >= min_w.get(), "GTK rejects max={w} < min={}", min_w.get());
                max_w.set(w);
            },
        );
        assert_eq!((min_w.get(), max_w.get()), (narrow, narrow));
    }
}
