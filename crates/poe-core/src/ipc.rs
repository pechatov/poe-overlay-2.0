use crate::config::SearchMode;
use crate::hypr::OverlayPlacement;
use crate::item::ParsedItem;
use crate::pricing::PriceResult;
use crate::ratelimit::RateLimitStatus;
use serde::{Deserialize, Serialize};

/// Commands sent from CLI (`poe-overlay ipc <cmd>`) to the headless daemon over `ctl.sock`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "cmd", rename_all = "snake_case")]
pub enum ClientRequest {
    PriceCheck {
        #[serde(default)]
        mode: Option<SearchMode>,
        /// Optional explicit clipboard text (bypasses sendshortcut + focus guard; useful for tests).
        #[serde(default)]
        raw_text: Option<String>,
        /// Force reading current clipboard without sendshortcut / focus guard.
        #[serde(default)]
        from_clipboard: bool,
    },
    Hide,
    Status,
    ReloadConfig,
    Quit,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ClientResponse {
    Ok {
        #[serde(skip_serializing_if = "Option::is_none")]
        message: Option<String>,
    },
    Status(DaemonStatus),
    Error {
        message: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DaemonStatus {
    pub version: String,
    pub league: String,
    pub ui_connected: bool,
    pub cache_entries: usize,
    pub clipboard_seq: u64,
    pub rate_limit: RateLimitStatus,
}

/// Commands pushed from the headless daemon to `poe-overlay-ui` over `ui.sock` (JSON-lines).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum UiCommand {
    ShowLoading {
        request_id: u64,
        item: ParsedItem,
        placement: OverlayPlacement,
        league: String,
        opacity: f64,
        auto_hide_secs: u64,
    },
    ShowPrice {
        request_id: u64,
        item: ParsedItem,
        price: PriceResult,
        placement: OverlayPlacement,
        rate_limit: RateLimitStatus,
        opacity: f64,
        auto_hide_secs: u64,
    },
    ShowError {
        request_id: u64,
        title: String,
        message: String,
        placement: OverlayPlacement,
        opacity: f64,
        auto_hide_secs: u64,
    },
    Hide {
        #[serde(default)]
        up_to_request_id: u64,
    },
    Ping,
    Quit,
}
