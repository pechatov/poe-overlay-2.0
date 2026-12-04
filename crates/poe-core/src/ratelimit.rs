use reqwest::header::HeaderMap;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};
use tracing::{debug, warn};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RateLimitRule {
    pub max_hits: u32,
    pub period_secs: u64,
    pub penalty_secs: u64,
    pub current_hits: u32,
    pub active_penalty_secs: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RateLimitStatus {
    /// Seconds to wait before next trade2 request is allowed (0 if ready).
    pub wait_secs: u64,
    /// Worst utilization across tracked rules (e.g. "4/5 in 10s").
    pub summary: String,
    pub throttled: bool,
}

#[derive(Debug, Default)]
struct BucketState {
    rules: Vec<RateLimitRule>,
    blocked_until: Option<Instant>,
    last_updated: Option<Instant>,
}

/// Tracks GGG's `X-Rate-Limit-*` headers and `Retry-After` across endpoints.
#[derive(Debug, Default)]
pub struct RateLimiter {
    buckets: Mutex<HashMap<String, BucketState>>,
}

impl RateLimiter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Wait if this bucket is currently near a limit or in penalty backoff.
    pub async fn acquire(&self, bucket: &str) {
        let delay = {
            let guard = self.buckets.lock().unwrap();
            guard.get(bucket).and_then(compute_delay)
        };
        if let Some(d) = delay
            && !d.is_zero()
        {
            debug!(bucket, delay_ms = d.as_millis(), "rate-limit backoff wait");
            tokio::time::sleep(d).await;
        }
    }

    /// Update limiter state from an HTTP response header map.
    pub fn update_from_headers(&self, bucket: &str, headers: &HeaderMap, status_code: u16) {
        let mut guard = self.buckets.lock().unwrap();
        let state = guard.entry(bucket.to_string()).or_default();
        let now = Instant::now();
        state.last_updated = Some(now);

        if let Some(retry) = headers
            .get("retry-after")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u64>().ok())
        {
            let until = now + Duration::from_secs(retry);
            state.blocked_until = Some(match state.blocked_until {
                Some(prev) if prev > until => prev,
                _ => until,
            });
            warn!(bucket, retry_secs = retry, status_code, "received Retry-After");
        } else if status_code == 429 {
            state.blocked_until = Some(now + Duration::from_secs(10));
            warn!(bucket, "received 429 without Retry-After; backing off 10s");
        }

        // Parse GGG headers: X-Rate-Limit-Ip & X-Rate-Limit-Ip-State (and Account variants).
        let mut parsed_rules = Vec::new();
        for prefix in ["x-rate-limit-ip", "x-rate-limit-account"] {
            let state_key = format!("{prefix}-state");
            if let (Some(limit_hdr), Some(state_hdr)) = (
                headers.get(prefix).and_then(|v| v.to_str().ok()),
                headers.get(&state_key).and_then(|v| v.to_str().ok()),
            ) {
                parsed_rules.extend(parse_ggg_rate_limit(limit_hdr, state_hdr));
            }
        }

        if !parsed_rules.is_empty() {
            for r in &parsed_rules {
                if r.active_penalty_secs > 0 {
                    let until = now + Duration::from_secs(r.active_penalty_secs);
                    state.blocked_until = Some(match state.blocked_until {
                        Some(prev) if prev > until => prev,
                        _ => until,
                    });
                }
            }
            state.rules = parsed_rules;
        }
    }

    pub fn status(&self, bucket: &str) -> RateLimitStatus {
        let guard = self.buckets.lock().unwrap();
        let Some(state) = guard.get(bucket) else {
            return RateLimitStatus {
                wait_secs: 0,
                summary: "ready".into(),
                throttled: false,
            };
        };

        let delay = compute_delay(state).unwrap_or_default();
        let wait_secs = delay.as_secs() + u64::from(delay.subsec_nanos() > 0);
        let summary = state
            .rules
            .iter()
            .max_by(|a, b| {
                let ra = (a.current_hits as f64) / (a.max_hits.max(1) as f64);
                let rb = (b.current_hits as f64) / (b.max_hits.max(1) as f64);
                ra.total_cmp(&rb)
            })
            .map(|r| format!("{}/{} ({}s)", r.current_hits, r.max_hits, r.period_secs))
            .unwrap_or_else(|| "ready".into());

        RateLimitStatus {
            wait_secs,
            summary,
            throttled: wait_secs > 0,
        }
    }
}

fn compute_delay(state: &BucketState) -> Option<Duration> {
    let now = Instant::now();
    if let Some(until) = state.blocked_until
        && until > now
    {
        return Some(until.duration_since(now));
    }

    let updated = state.last_updated?;
    let elapsed = now.duration_since(updated);

    // If any rule is already at >= max_hits - 1, wait a conservative fraction of its window
    // so we stay safely below GGG's hard 429 cutoff.
    let mut max_wait = Duration::ZERO;
    for rule in &state.rules {
        if rule.max_hits > 0 && rule.current_hits >= rule.max_hits {
            let period = Duration::from_secs(rule.period_secs);
            if let Some(rem) = period.checked_sub(elapsed) {
                max_wait = max_wait.max(rem);
            }
        } else if rule.max_hits >= 3
            && rule.current_hits + 1 >= rule.max_hits
            && elapsed < Duration::from_secs(2)
        {
            max_wait = max_wait.max(Duration::from_millis(1200));
        }
    }

    if max_wait.is_zero() {
        None
    } else {
        Some(max_wait)
    }
}

/// Parse GGG header pairs like:
/// `X-Rate-Limit-Ip: 5:10:60,15:60:300`
/// `X-Rate-Limit-Ip-State: 3:10:0,7:60:0`
pub fn parse_ggg_rate_limit(limit_hdr: &str, state_hdr: &str) -> Vec<RateLimitRule> {
    let limits: Vec<&str> = limit_hdr.split(',').map(str::trim).collect();
    let states: Vec<&str> = state_hdr.split(',').map(str::trim).collect();
    let mut out = Vec::new();

    for (lim, st) in limits.iter().zip(states.iter()) {
        let l: Vec<&str> = lim.split(':').collect();
        let s: Vec<&str> = st.split(':').collect();
        if l.len() == 3 && s.len() == 3 {
            if let (Ok(max_hits), Ok(period_secs), Ok(penalty_secs), Ok(current_hits), Ok(active_penalty_secs)) = (
                l[0].parse::<u32>(),
                l[1].parse::<u64>(),
                l[2].parse::<u64>(),
                s[0].parse::<u32>(),
                s[2].parse::<u64>(),
            ) {
                out.push(RateLimitRule {
                    max_hits,
                    period_secs,
                    penalty_secs,
                    current_hits,
                    active_penalty_secs,
                });
            }
        }
    }

    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::header::{HeaderName, HeaderValue};

    #[test]
    fn parses_ggg_rate_limit_headers() {
        let rules = parse_ggg_rate_limit("5:10:60,15:60:300", "4:10:0,7:60:0");
        assert_eq!(rules.len(), 2);
        assert_eq!(rules[0].max_hits, 5);
        assert_eq!(rules[0].current_hits, 4);
        assert_eq!(rules[0].period_secs, 10);
        assert_eq!(rules[1].max_hits, 15);
        assert_eq!(rules[1].current_hits, 7);
    }

    #[test]
    fn retry_after_marks_bucket_throttled() {
        let rl = RateLimiter::new();
        let mut hdrs = HeaderMap::new();
        hdrs.insert(
            HeaderName::from_static("retry-after"),
            HeaderValue::from_static("5"),
        );
        rl.update_from_headers("trade2_search", &hdrs, 429);
        let st = rl.status("trade2_search");
        assert!(st.throttled);
        assert!(st.wait_secs >= 4);
    }
}
