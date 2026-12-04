use reqwest::header::HeaderMap;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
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
    /// Worst utilization across tracked rules (e.g. "4/5 (10s)").
    pub summary: String,
    pub throttled: bool,
}

#[derive(Debug, Default)]
struct BucketState {
    rules: Vec<RateLimitRule>,
    blocked_until: Option<Instant>,
    last_updated: Option<Instant>,
    /// Number of permits reserved and not yet reflected in response headers.
    in_flight: u32,
    /// Timestamp of the last permit issued (used for pacing when approaching limits).
    last_acquired: Option<Instant>,
    /// Set when a 429 / Retry-After occurs so only one probe runs until headers confirm recovery.
    recovering_from_backoff: bool,
}

#[derive(Debug)]
struct Bucket {
    /// Serializes permit acquisition so concurrent callers cannot both slip past a
    /// saturated window or wake simultaneously after Retry-After.
    gate: Arc<tokio::sync::Mutex<()>>,
    state: Arc<Mutex<BucketState>>,
}

impl Default for Bucket {
    fn default() -> Self {
        Self {
            gate: Arc::new(tokio::sync::Mutex::new(())),
            state: Arc::new(Mutex::new(BucketState::default())),
        }
    }
}

/// RAII guard representing an in-flight request reservation against a rate-limit bucket.
pub struct RateLimitPermit {
    state: Arc<Mutex<BucketState>>,
    settled: bool,
}

impl RateLimitPermit {
    /// Update bucket rules from the HTTP response headers and release the in-flight reservation.
    pub fn finish_with_headers(mut self, headers: &HeaderMap, status_code: u16) {
        let mut st = self.state.lock().unwrap();
        st.in_flight = st.in_flight.saturating_sub(1);
        apply_headers_to_state(&mut st, headers, status_code);
        self.settled = true;
    }
}

impl Drop for RateLimitPermit {
    fn drop(&mut self) {
        if !self.settled {
            let mut st = self.state.lock().unwrap();
            st.in_flight = st.in_flight.saturating_sub(1);
        }
    }
}

/// Tracks GGG's `X-Rate-Limit-*` headers and `Retry-After` across endpoints with
/// serialized permit issuance and in-flight reservation tracking.
#[derive(Debug, Default)]
pub struct RateLimiter {
    buckets: Mutex<HashMap<String, Arc<Bucket>>>,
}

impl RateLimiter {
    pub fn new() -> Self {
        Self::default()
    }

    fn bucket(&self, name: &str) -> Arc<Bucket> {
        let mut guard = self.buckets.lock().unwrap();
        guard
            .entry(name.to_string())
            .or_insert_with(|| Arc::new(Bucket::default()))
            .clone()
    }

    /// Wait until this bucket allows another request, atomically reserving an in-flight slot.
    /// Re-checks windows and backoff after every sleep while serialized by the bucket gate.
    pub async fn acquire(&self, bucket_name: &str) -> RateLimitPermit {
        let bucket = self.bucket(bucket_name);
        let _gate_guard = bucket.gate.lock().await;

        loop {
            let delay = {
                let mut st = bucket.state.lock().unwrap();
                match compute_delay(&st) {
                    Some(d) if !d.is_zero() => Some(d),
                    _ => {
                        st.in_flight = st.in_flight.saturating_add(1);
                        st.last_acquired = Some(Instant::now());
                        None
                    }
                }
            };

            match delay {
                Some(d) => {
                    debug!(
                        bucket = bucket_name,
                        delay_ms = d.as_millis(),
                        "rate-limit backoff wait"
                    );
                    tokio::time::sleep(d).await;
                }
                None => {
                    return RateLimitPermit {
                        state: bucket.state.clone(),
                        settled: false,
                    };
                }
            }
        }
    }

    /// Directly update limiter state from headers (for callers without a permit, or tests).
    pub fn update_from_headers(&self, bucket_name: &str, headers: &HeaderMap, status_code: u16) {
        let bucket = self.bucket(bucket_name);
        let mut st = bucket.state.lock().unwrap();
        apply_headers_to_state(&mut st, headers, status_code);
    }

    pub fn status(&self, bucket_name: &str) -> RateLimitStatus {
        let bucket = {
            let guard = self.buckets.lock().unwrap();
            guard.get(bucket_name).cloned()
        };
        let Some(bucket) = bucket else {
            return RateLimitStatus {
                wait_secs: 0,
                summary: "ready".into(),
                throttled: false,
            };
        };

        let st = bucket.state.lock().unwrap();
        let delay = compute_delay(&st).unwrap_or_default();
        let wait_secs = delay.as_secs() + u64::from(delay.subsec_nanos() > 0);
        let summary = st
            .rules
            .iter()
            .max_by(|a, b| {
                let ra = ((a.current_hits + st.in_flight) as f64) / (a.max_hits.max(1) as f64);
                let rb = ((b.current_hits + st.in_flight) as f64) / (b.max_hits.max(1) as f64);
                ra.total_cmp(&rb)
            })
            .map(|r| {
                format!(
                    "{}/{} ({}s)",
                    r.current_hits + st.in_flight,
                    r.max_hits,
                    r.period_secs
                )
            })
            .unwrap_or_else(|| "ready".into());

        RateLimitStatus {
            wait_secs,
            summary,
            throttled: wait_secs > 0,
        }
    }
}

fn apply_headers_to_state(state: &mut BucketState, headers: &HeaderMap, status_code: u16) {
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
        state.recovering_from_backoff = true;
        warn!(retry_secs = retry, status_code, "received Retry-After");
    } else if status_code == 429 {
        let until = now + Duration::from_secs(10);
        state.blocked_until = Some(match state.blocked_until {
            Some(prev) if prev > until => prev,
            _ => until,
        });
        state.recovering_from_backoff = true;
        warn!("received 429 without Retry-After; backing off 10s");
    } else if status_code < 400 {
        state.recovering_from_backoff = false;
    }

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

fn compute_delay(state: &BucketState) -> Option<Duration> {
    let now = Instant::now();
    if let Some(until) = state.blocked_until
        && until > now
    {
        return Some(until.duration_since(now));
    }

    // After a 429/Retry-After, allow only a single probe in flight until headers confirm recovery.
    if state.recovering_from_backoff && state.in_flight > 0 {
        return Some(Duration::from_millis(150));
    }

    let updated = state.last_updated?;
    let elapsed = now.duration_since(updated);

    let mut max_wait = Duration::ZERO;
    for rule in &state.rules {
        let period = Duration::from_secs(rule.period_secs);
        // Once the server window has fully elapsed since the last observation, server-reported hits reset,
        // so only currently reserved in-flight hits count against the fresh window.
        let effective_hits = if elapsed >= period {
            state.in_flight
        } else {
            rule.current_hits.saturating_add(state.in_flight)
        };

        if rule.max_hits > 0 && effective_hits >= rule.max_hits {
            if let Some(rem) = period.checked_sub(elapsed) {
                max_wait = max_wait.max(rem);
            } else if let Some(last_acq) = state.last_acquired
                && let Some(rem) = period.checked_sub(now.duration_since(last_acq))
            {
                max_wait = max_wait.max(rem);
            }
        } else if rule.max_hits >= 3
            && effective_hits + 1 >= rule.max_hits
            && let Some(last_acq) = state.last_acquired
            && let Some(rem) = Duration::from_millis(1200).checked_sub(now.duration_since(last_acq))
        {
            max_wait = max_wait.max(rem);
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
        if l.len() == 3
            && s.len() == 3
            && let (
                Ok(max_hits),
                Ok(period_secs),
                Ok(penalty_secs),
                Ok(current_hits),
                Ok(active_penalty_secs),
            ) = (
                l[0].parse::<u32>(),
                l[1].parse::<u64>(),
                l[2].parse::<u64>(),
                s[0].parse::<u32>(),
                s[2].parse::<u64>(),
            )
        {
            out.push(RateLimitRule {
                max_hits,
                period_secs,
                penalty_secs,
                current_hits,
                active_penalty_secs,
            });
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

    #[tokio::test]
    async fn concurrent_waiters_cannot_both_claim_last_slot() {
        let rl = Arc::new(RateLimiter::new());
        let mut hdrs = HeaderMap::new();
        // 2 hits max per 1s window, currently at 1/2 -> only 1 slot remains!
        hdrs.insert(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("2:1:10"),
        );
        hdrs.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("1:1:0"),
        );
        rl.update_from_headers("trade2_test", &hdrs, 200);

        let rl1 = rl.clone();
        let rl2 = rl.clone();
        let start = Instant::now();

        let (t1, t2) = tokio::join!(
            async move {
                let _p = rl1.acquire("trade2_test").await;
                let elapsed = start.elapsed();
                tokio::time::sleep(Duration::from_millis(120)).await;
                elapsed
            },
            async move {
                // Slight yield so task 1 claims the single remaining slot first.
                tokio::time::sleep(Duration::from_millis(20)).await;
                let _p = rl2.acquire("trade2_test").await;
                start.elapsed()
            }
        );

        // First waiter gets the last slot immediately; second must wait for the 1s window.
        assert!(t1 < Duration::from_millis(200), "first elapsed: {t1:?}");
        assert!(
            t2 >= Duration::from_millis(900),
            "second waiter bypassed rate limit: {t2:?}"
        );
    }

    #[tokio::test]
    async fn retry_after_serializes_concurrent_waiters_on_wakeup() {
        let rl = Arc::new(RateLimiter::new());
        let mut hdrs = HeaderMap::new();
        hdrs.insert(
            HeaderName::from_static("retry-after"),
            HeaderValue::from_static("1"),
        );
        rl.update_from_headers("trade2_retry", &hdrs, 429);

        let rl1 = rl.clone();
        let rl2 = rl.clone();
        let start = Instant::now();

        let (t1, t2) = tokio::join!(
            async move {
                let p = rl1.acquire("trade2_retry").await;
                let got_at = start.elapsed();
                tokio::time::sleep(Duration::from_millis(250)).await;
                p.finish_with_headers(&HeaderMap::new(), 200);
                got_at
            },
            async move {
                tokio::time::sleep(Duration::from_millis(20)).await;
                let _p = rl2.acquire("trade2_retry").await;
                start.elapsed()
            }
        );

        assert!(t1 >= Duration::from_millis(900), "first woke early: {t1:?}");
        assert!(
            t2 >= t1 + Duration::from_millis(200),
            "second waiter did not wait for post-backoff probe: t1={t1:?}, t2={t2:?}"
        );
    }
}
