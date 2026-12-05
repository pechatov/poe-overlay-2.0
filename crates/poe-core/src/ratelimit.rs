use reqwest::header::HeaderMap;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::Write;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::watch;
use tracing::{debug, warn};

/// Upper bound (10 years) for any server- or disk-supplied duration (`Retry-After`, window,
/// penalty) so `Instant + Duration` can never overflow and panic while the bucket mutex is held.
/// It is far beyond any real GGG pause, so clamping never resumes requests earlier than asked.
const MAX_SERVER_DURATION_SECS: u64 = 10 * 365 * 86_400;

/// Cancellation handle tied to a monotonic generation watch channel.
/// When the watch value moves away from `expected_gen`, waiting acquires cancel immediately.
#[derive(Clone, Debug)]
pub struct RequestCancel {
    expected_gen: u64,
    rx: watch::Receiver<u64>,
}

impl RequestCancel {
    pub fn new(expected_gen: u64, rx: watch::Receiver<u64>) -> Self {
        Self { expected_gen, rx }
    }

    pub fn never() -> Self {
        let (_tx, rx) = watch::channel(0u64);
        Self {
            expected_gen: 0,
            rx,
        }
    }

    pub fn is_cancelled(&self) -> bool {
        *self.rx.borrow() != self.expected_gen
    }

    pub async fn cancelled(&self) {
        let mut rx = self.rx.clone();
        if *rx.borrow_and_update() != self.expected_gen {
            return;
        }
        loop {
            if rx.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
            if *rx.borrow() != self.expected_gen {
                return;
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RateLimitScope {
    Ip,
    Account,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RateLimitRule {
    pub scope: RateLimitScope,
    pub max_hits: u32,
    pub period_secs: u64,
    pub penalty_secs: u64,
    pub current_hits: u32,
    pub active_penalty_secs: u64,
}

#[derive(Debug, Clone)]
struct ServerObservation {
    hits: u32,
    observed_at: Instant,
}

#[derive(Debug, Clone)]
struct TrackedRule {
    rule: RateLimitRule,
    /// Active server-reported `(hits, observed_at)` observations within `period_secs`.
    /// Retaining non-dominated newer observations ensures a lower fresh server count near
    /// the end of an older window is never forgotten once the older window expires.
    observations: Vec<ServerObservation>,
    /// Individual expiration timestamps for dispatched requests whose outcome/headers
    /// were not reported for this scope (timeouts, 503s, partial headers).
    unconfirmed_expiries: Vec<Instant>,
    /// Monotonic registry generation at which `(max_hits, penalty_secs)` was last updated.
    /// A late response dispatched before this generation may tighten, but never relax, this limit.
    def_gen: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RateLimitStatus {
    /// Seconds to wait before next trade2 request is allowed (0 if ready).
    pub wait_secs: u64,
    /// Worst utilization across tracked rules (e.g. "4/5 (10s)").
    pub summary: String,
    pub throttled: bool,
}

#[derive(Debug)]
struct LiveBucketTarget {
    /// All buckets currently holding an `in_flight` / `dispatched_in_flight` / `active_dispatched`
    /// reservation for this permit, kept sorted by bucket key (no duplicates). Starts with 1
    /// bucket; on a policy switch (`P -> Q`), `policy:Q` is ADDED while keeping `policy:P` until
    /// this permit settles or times out so neither policy can exceed its quota prematurely.
    buckets: Vec<(String, Arc<Bucket>)>,
}

impl LiveBucketTarget {
    fn new(key: String, bucket: Arc<Bucket>) -> Self {
        Self {
            buckets: vec![(key, bucket)],
        }
    }

    fn add_bucket(&mut self, key: String, bucket: Arc<Bucket>) -> bool {
        match self.buckets.binary_search_by(|(k, _)| k.cmp(&key)) {
            Ok(_) => false,
            Err(pos) => {
                self.buckets.insert(pos, (key, bucket));
                true
            }
        }
    }
}

#[derive(Debug)]
struct ActiveDispatched {
    route: String,
    http_timeout: Duration,
    live: Arc<Mutex<LiveBucketTarget>>,
    /// Set to `true` once `mark_dispatched_checked` finishes its post-persist re-check and hands
    /// the permit to the HTTP client. Before commit, the entry still supplies `http_timeout` to
    /// concurrent disk snapshots so they never fall back to `DEFAULT_HTTP_TIMEOUT_SECS`, while
    /// policy switches skip migrating uncommitted permits (which roll back and retry cleanly).
    committed: bool,
}

#[derive(Debug, Default)]
struct BucketState {
    rules: Vec<TrackedRule>,
    blocked_until: Option<Instant>,
    /// Number of permits reserved and not yet reflected in response headers.
    in_flight: u32,
    /// Subset of `in_flight` already handed to the network; persisted as pending hits so a crash
    /// before their responses cannot free their slots after a restart.
    dispatched_in_flight: u32,
    /// Live handles and per-request HTTP timeouts for every dispatched permit currently accounted
    /// in this bucket, keyed by monotonic permit ID. On a policy switch (`P -> Q`), every active
    /// committed dispatched permit of the switching route stays accounted in `policy:P` AND is
    /// also added to `policy:Q` until its response headers identify which policy GGG charged it
    /// to (or until a timeout `Drop` records a conservative unconfirmed hit in both buckets).
    active_dispatched: HashMap<u64, ActiveDispatched>,
    /// Timestamp of the last permit issued (used for pacing when approaching limits).
    last_acquired: Option<Instant>,
    /// Set when a 429 / Retry-After occurs so only one probe runs until headers confirm recovery.
    recovering_from_backoff: bool,
    /// Monotonic registry generation when `recovering_from_backoff` was last set; a stale 2xx
    /// response dispatched earlier cannot clear backoff recovery prematurely.
    backoff_gen: u64,
    /// Server `X-Rate-Limit-Policy` last reported for this route; routes sharing a policy share quota.
    policy: Option<String>,
}

impl BucketState {
    /// Per-permit HTTP timeouts for every dispatched request currently in this bucket (plus an
    /// optional external probe timeout).
    fn pending_dispatched_timeouts(&self, probe_timeout: Option<Duration>) -> Vec<Duration> {
        let mut out: Vec<Duration> = self
            .active_dispatched
            .values()
            .map(|a| a.http_timeout)
            .collect();
        let fallback = Duration::from_secs(DEFAULT_HTTP_TIMEOUT_SECS);
        while out.len() < self.dispatched_in_flight as usize {
            out.push(fallback);
        }
        if let Some(pt) = probe_timeout {
            out.push(pt);
        }
        out
    }

    fn cold_inflight_pause(&self) -> Option<Duration> {
        if !self.rules.is_empty() || self.dispatched_in_flight == 0 {
            return None;
        }
        let max_timeout = self
            .pending_dispatched_timeouts(None)
            .into_iter()
            .max()
            .unwrap_or(Duration::from_secs(DEFAULT_HTTP_TIMEOUT_SECS));
        Some(
            max_timeout
                .saturating_add(Duration::from_secs(COLD_POST_TIMEOUT_MARGIN_SECS))
                .clamp(
                    Duration::from_secs(COLD_POST_TIMEOUT_MARGIN_SECS),
                    Duration::from_secs(MAX_SERVER_DURATION_SECS),
                ),
        )
    }
}

#[derive(Debug)]
struct Bucket {
    gate: Arc<tokio::sync::Mutex<()>>,
    state: Arc<Mutex<BucketState>>,
    released: Arc<tokio::sync::Notify>,
}

impl Default for Bucket {
    fn default() -> Self {
        Self {
            gate: Arc::new(tokio::sync::Mutex::new(())),
            state: Arc::new(Mutex::new(BucketState::default())),
            released: Arc::new(tokio::sync::Notify::new()),
        }
    }
}

/// Persisted pseudo-bucket for the official-API-wide pause.
const GLOBAL_BUCKET: &str = "global";

const POLICY_KEY_PREFIX: &str = "policy:";

/// Default HTTP timeout (10s) plus a 2s post-timeout safety margin so a cold-bucket crash marker
/// never expires while the first HTTP request could still be running or just hitting GGG.
const DEFAULT_HTTP_TIMEOUT_SECS: u64 = 10;
const COLD_POST_TIMEOUT_MARGIN_SECS: u64 = 2;

/// Buckets plus state shared across routes. Once a route reports its `X-Rate-Limit-Policy`, it is
/// aliased to ONE bucket per policy, so routes sharing a GGG quota reserve slots atomically from
/// the same counters. The scope of a `Retry-After`/429 is unknown, so it pauses the whole API and
/// is checked on every reservation.
#[derive(Debug)]
struct Registry {
    /// Keyed by route name, or by `policy:<name>` for aliased routes.
    buckets: Mutex<HashMap<String, Arc<Bucket>>>,
    /// `route -> (policy_name, binding_generation)`. The monotonic generation prevents a late,
    /// out-of-order response from an earlier policy from reverting a newer policy switch.
    route_policy: Mutex<HashMap<String, (String, u64)>>,
    global_blocked_until: Mutex<Option<Instant>>,
    /// Set while the first request of a route with unknown policy is in flight. That probe may
    /// share any known policy's quota, so it runs exclusively: it starts only when no policy
    /// bucket has requests in flight, and every other reservation waits until it settles.
    probe_active: AtomicBool,
    /// Set on daemon shutdown: no new reservations; already-dispatched requests may finish.
    shutting_down: AtomicBool,
    /// Configured HTTP request timeout (seconds); used both to size cold-bucket crash pauses
    /// (`http_timeout + 2s`) and to pad persisted in-flight window deadlines (`http_timeout + period`).
    http_timeout_secs: AtomicU64,
    /// Monotonic permit ID generator for tracking/migrating dispatched permits across policy switches.
    next_permit_id: AtomicU64,
    /// Monotonic state-change generation bumped whenever any rule definition `(max_hits, penalty)`
    /// or backoff recovery state changes, so stale out-of-order responses dispatched earlier cannot
    /// relax a stricter limit or clear a newer backoff.
    state_gen: AtomicU64,
}

impl Default for Registry {
    fn default() -> Self {
        Self {
            buckets: Mutex::new(HashMap::new()),
            route_policy: Mutex::new(HashMap::new()),
            global_blocked_until: Mutex::new(None),
            probe_active: AtomicBool::new(false),
            shutting_down: AtomicBool::new(false),
            http_timeout_secs: AtomicU64::new(DEFAULT_HTTP_TIMEOUT_SECS),
            next_permit_id: AtomicU64::new(1),
            state_gen: AtomicU64::new(1),
        }
    }
}

/// Poll interval for reservations waiting on an exclusive probe (or for policy requests to drain).
const PROBE_POLL: Duration = Duration::from_millis(25);

impl Registry {
    fn current_state_gen(&self) -> u64 {
        self.state_gen.load(Ordering::SeqCst)
    }

    fn bump_state_gen(&self) -> u64 {
        self.state_gen.fetch_add(1, Ordering::SeqCst) + 1
    }
    fn http_timeout(&self) -> Duration {
        Duration::from_secs(
            self.http_timeout_secs
                .load(Ordering::SeqCst)
                .min(MAX_SERVER_DURATION_SECS),
        )
    }

    fn set_http_timeout(&self, http_timeout: Duration) {
        let secs = http_timeout
            .as_secs()
            .saturating_add(u64::from(http_timeout.subsec_nanos() > 0))
            .min(MAX_SERVER_DURATION_SECS);
        self.http_timeout_secs.store(secs, Ordering::SeqCst);
    }

    fn bucket_by_key(&self, key: &str) -> Arc<Bucket> {
        let mut guard = self.buckets.lock().unwrap();
        guard
            .entry(key.to_string())
            .or_insert_with(|| Arc::new(Bucket::default()))
            .clone()
    }

    /// Resolve a route to its current bucket key (the shared policy bucket once aliased).
    fn key_for_route(&self, route: &str) -> String {
        match self.route_policy.lock().unwrap().get(route) {
            Some((policy, _)) => format!("{POLICY_KEY_PREFIX}{policy}"),
            None => route.to_string(),
        }
    }

    fn route_binding_gen(&self, route: &str) -> u64 {
        self.route_policy
            .lock()
            .unwrap()
            .get(route)
            .map(|(_, g)| *g)
            .unwrap_or(0)
    }

    /// Whether any bucket other than `own_key` (whose lock the caller holds) has requests in
    /// flight. Only the probe-flag holder calls this while holding a route lock, so the nested
    /// route -> other-bucket locking cannot deadlock.
    fn others_in_flight(&self, own_key: &str) -> bool {
        let others: Vec<Arc<Bucket>> = {
            let guard = self.buckets.lock().unwrap();
            guard
                .iter()
                .filter(|(key, _)| key.as_str() != own_key)
                .map(|(_, b)| b.clone())
                .collect()
        };
        others.iter().any(|b| b.state.lock().unwrap().in_flight > 0)
    }

    /// Longest wait of any bucket other than `own_key`: route buckets that received limits without
    /// a policy as well as policy buckets, since the probe may share any of their quotas.
    fn others_delay(&self, own_key: &str) -> Option<Duration> {
        let others: Vec<Arc<Bucket>> = {
            let guard = self.buckets.lock().unwrap();
            guard
                .iter()
                .filter(|(key, _)| key.as_str() != own_key)
                .map(|(_, b)| b.clone())
                .collect()
        };
        others
            .iter()
            .filter_map(|b| compute_delay(&b.state.lock().unwrap()))
            .max()
    }

    /// Claim the exclusive probe slot for a request on the unaliased route `own_key`, or return how
    /// long to wait. The flag is raised BEFORE inspecting other buckets and every non-probe
    /// reservation reads it under its own lock, so after the claim nothing else can reserve; with
    /// no request in flight anywhere, no response can change the quotas checked here before the
    /// permit is issued. Exhaustion is therefore checked after the claim, across ALL buckets.
    fn try_begin_probe(&self, own_key: &str, own_in_flight: u32) -> Result<(), Duration> {
        if own_in_flight > 0 {
            return Err(PROBE_POLL);
        }
        if self
            .probe_active
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return Err(PROBE_POLL);
        }
        let wait = if self.others_in_flight(own_key) {
            Some(PROBE_POLL)
        } else {
            self.others_delay(own_key).filter(|d| !d.is_zero())
        };
        match wait {
            Some(d) => {
                self.probe_active.store(false, Ordering::SeqCst);
                Err(d)
            }
            None => Ok(()),
        }
    }

    /// A dispatched probe whose policy stayed unknown (timeout, or a response without
    /// `X-Rate-Limit-Policy`) may have used a slot of ANY known bucket (policy or unaliased route):
    /// count it as an unconfirmed hit in every other bucket with rules before the probe slot is
    /// released.
    fn charge_unattributed_probe(&self, origin_key: &str, persister: Option<&DeadlinePersister>) {
        let other_buckets: Vec<(String, Arc<Bucket>)> = {
            let guard = self.buckets.lock().unwrap();
            guard
                .iter()
                .filter(|(key, _)| key.as_str() != origin_key)
                .map(|(k, b)| (k.clone(), b.clone()))
                .collect()
        };
        let now = Instant::now();
        for (key, bucket) in other_buckets {
            let mut deadlines = Vec::new();
            {
                let mut st = bucket.state.lock().unwrap();
                if st.rules.is_empty() {
                    continue;
                }
                for tracked in &mut st.rules {
                    tracked.unconfirmed_expiries.retain(|&exp| exp > now);
                    tracked
                        .unconfirmed_expiries
                        .push(now + Duration::from_secs(tracked.rule.period_secs));
                    if let Some(d) = exhausted_rule_deadline(tracked, now) {
                        deadlines.push(d);
                    }
                }
                if let Some(p) = persister {
                    p.record_bucket_rules(&key, &st);
                }
            }
            if let Some(p) = persister {
                for (scope_key, rem) in deadlines {
                    p.record_deadline(&key, &scope_key, rem);
                }
            }
        }
    }

    /// Crash protection for a probe: while it is dispatched, persist for EVERY other bucket with
    /// known rules (both `policy:*` and unaliased routes) both the provisional extra hit (even if
    /// the window is not yet exhausted, e.g. 3/5 -> 4/5) and any exhaustion deadline (`active`),
    /// and clear/re-sync once the probe settles (`!active`).
    fn sync_probe_deadlines(
        &self,
        origin_key: &str,
        persister: &DeadlinePersister,
        probe_timeout: Option<Duration>,
    ) -> std::io::Result<()> {
        let other_buckets: Vec<(String, Arc<Bucket>)> = {
            let guard = self.buckets.lock().unwrap();
            guard
                .iter()
                .filter(|(key, _)| key.as_str() != origin_key)
                .map(|(k, b)| (k.clone(), b.clone()))
                .collect()
        };
        let now = Instant::now();
        for (key, bucket) in other_buckets {
            let st = bucket.state.lock().unwrap();
            if st.rules.is_empty() {
                continue;
            }
            for tracked in &st.rules {
                let rem = probe_timeout
                    .and_then(|pt| {
                        let mut projected = tracked.clone();
                        let period = Duration::from_secs(tracked.rule.period_secs);
                        let timeouts = st.pending_dispatched_timeouts(Some(pt));
                        for t in timeouts {
                            let exp = now
                                + period
                                    .saturating_add(t)
                                    .min(Duration::from_secs(MAX_SERVER_DURATION_SECS));
                            projected.unconfirmed_expiries.push(exp);
                        }
                        // Also include any undispatched in_flight slots conservatively.
                        let undispatched = st.in_flight.saturating_sub(st.dispatched_in_flight);
                        if undispatched > 0 {
                            let exp = now + period;
                            projected
                                .unconfirmed_expiries
                                .extend(std::iter::repeat_n(exp, undispatched as usize));
                        }
                        exhausted_rule_deadline(&projected, now).map(|(_, rem)| rem)
                    });
                persister.replace_deadline(
                    &key,
                    &format!("{}_probe_inflight", rule_scope_key(&tracked.rule)),
                    rem,
                )?;
            }
            persister.record_bucket_rules_with(&key, &st, probe_timeout)?;
        }
        Ok(())
    }

    fn end_probe(&self) {
        self.probe_active.store(false, Ordering::SeqCst);
        let buckets: Vec<Arc<Bucket>> = self.buckets.lock().unwrap().values().cloned().collect();
        for b in buckets {
            b.released.notify_waiters();
        }
    }

    fn global_delay(&self, now: Instant) -> Option<Duration> {
        self.global_blocked_until
            .lock()
            .unwrap()
            .filter(|&until| until > now)
            .map(|until| until - now)
    }

    /// Alias an unaliased `route` to `policy:P` and apply this response's headers **once** to the
    /// final bucket: prior state on `route` is merged into `policy:P` BEFORE applying `headers` so
    /// a response without `*-State` is never double-counted.
    ///
    /// Lock order is strictly route state -> policy state -> `route_policy`.
    /// When `finishing_permit` is `Some((permit_id, was_dispatched))`, the finishing permit's
    /// in-flight slot on `route` is decremented under the same dual lock.
    #[allow(clippy::too_many_arguments)]
    fn alias_route_and_apply(
        &self,
        route: &str,
        policy: &str,
        headers: &HeaderMap,
        status_code: u16,
        was_dispatched: bool,
        finishing_permit: Option<(u64, bool, u64)>,
        global_backoff: Option<Duration>,
        persister: Option<&DeadlinePersister>,
    ) -> String {
        let policy_key = format!("{POLICY_KEY_PREFIX}{policy}");
        let route_bucket = self.bucket_by_key(route);
        let policy_bucket = self.bucket_by_key(&policy_key);
        let dispatch_state_gen = finishing_permit.map(|(_, _, g)| g);
        {
            let mut route_st = route_bucket.state.lock().unwrap();
            if let Some((permit_id, permit_dispatched, _)) = finishing_permit {
                route_st.in_flight = route_st.in_flight.saturating_sub(1);
                if permit_dispatched {
                    route_st.dispatched_in_flight = route_st.dispatched_in_flight.saturating_sub(1);
                    route_st.active_dispatched.remove(&permit_id);
                }
            }
            let can_alias =
                route_st.in_flight == 0 && !self.route_policy.lock().unwrap().contains_key(route);
            let mut st = policy_bucket.state.lock().unwrap();
            st.policy = Some(policy.to_string());
            if can_alias {
                // Merge ONLY prior route state BEFORE applying the current response once to `policy:P`.
                if let Some(until) = route_st.blocked_until
                    && st.blocked_until.is_none_or(|prev| prev < until)
                {
                    st.blocked_until = Some(until);
                    st.backoff_gen = st.backoff_gen.max(route_st.backoff_gen);
                }
                for rule in &route_st.rules {
                    match st.rules.iter_mut().find(|t| {
                        t.rule.scope == rule.rule.scope && t.rule.period_secs == rule.rule.period_secs
                    }) {
                        Some(existing) => {
                            // Keep the stricter `max_hits` and longer `penalty_secs` until a
                            // newer response explicitly overrides this window.
                            existing.rule.max_hits = existing.rule.max_hits.min(rule.rule.max_hits);
                            existing.rule.penalty_secs =
                                existing.rule.penalty_secs.max(rule.rule.penalty_secs);
                            existing
                                .unconfirmed_expiries
                                .extend(rule.unconfirmed_expiries.iter().copied());
                            existing.observations.extend(rule.observations.iter().cloned());
                            existing.def_gen = existing.def_gen.max(rule.def_gen);
                        }
                        None => st.rules.push(rule.clone()),
                    }
                }
                let server_deadlines = apply_headers_to_state(
                    self,
                    &mut st,
                    headers,
                    status_code,
                    was_dispatched,
                    dispatch_state_gen,
                );
                // Publish `route -> policy` ONLY AFTER `policy_bucket` has the updated quota.
                self.route_policy
                    .lock()
                    .unwrap()
                    .insert(route.to_string(), (policy.to_string(), 1));
                if let Some(p) = persister {
                    let now = Instant::now();
                    let route_inflight = compute_inflight_deadlines(&route_st, now);
                    let route_cold = route_st.cold_inflight_pause();
                    let policy_inflight = compute_inflight_deadlines(&st, now);
                    let policy_cold = st.cold_inflight_pause();
                    let _ = p.commit_policy_switch_snapshot(
                        route,
                        &route_st,
                        &route_inflight,
                        route_cold,
                        &policy_key,
                        &st,
                        &server_deadlines,
                        &policy_inflight,
                        policy_cold,
                        route,
                        policy,
                        global_backoff,
                    );
                }
            } else {
                // Alias deferred because `route` still has reservations in flight (e.g. external
                // `update_from_headers`): apply headers once to `route` and once to `policy:P`
                // without merging `route` into `policy:P`.
                let route_deadlines = apply_headers_to_state(
                    self,
                    &mut route_st,
                    headers,
                    status_code,
                    was_dispatched,
                    dispatch_state_gen,
                );
                let policy_deadlines = apply_headers_to_state(
                    self,
                    &mut st,
                    headers,
                    status_code,
                    was_dispatched,
                    dispatch_state_gen,
                );
                if let Some(p) = persister {
                    let now = Instant::now();
                    let route_inflight = compute_inflight_deadlines(&route_st, now);
                    let route_cold = route_st.cold_inflight_pause();
                    let _ = p.commit_bucket_snapshot(
                        route,
                        &route_st,
                        &route_deadlines,
                        &route_inflight,
                        route_cold,
                        global_backoff,
                        None,
                    );
                    let policy_inflight = compute_inflight_deadlines(&st, now);
                    let policy_cold = st.cold_inflight_pause();
                    let _ = p.commit_bucket_snapshot(
                        &policy_key,
                        &st,
                        &policy_deadlines,
                        &policy_inflight,
                        policy_cold,
                        global_backoff,
                        None,
                    );
                }
            }
        }
        route_bucket.released.notify_waiters();
        policy_bucket.released.notify_waiters();
        policy_key
    }

    /// Atomically rebind an already-aliased `route` from `old_key` (`policy:P`) to `new_policy`
    /// (`policy:Q`), keeping ALL remaining committed dispatched permits of `route` accounted in
    /// `policy:P` AND ALSO reserving their slots in `policy:Q` (both in memory and on disk) until
    /// each permit settles with response headers or times out.
    ///
    /// Both `policy:*` state locks are acquired in strict lexicographical key order to prevent
    /// AB-BA deadlocks (and nothing holding a `policy:*` lock ever locks an unaliased route lock).
    #[allow(clippy::too_many_arguments)]
    fn rebind_and_apply_policy(
        &self,
        route: &str,
        old_key: &str,
        new_policy: &str,
        headers: &HeaderMap,
        status_code: u16,
        was_dispatched: bool,
        global_backoff: Option<Duration>,
        persister: Option<&DeadlinePersister>,
    ) -> Option<String> {
        let new_key = format!("{POLICY_KEY_PREFIX}{new_policy}");
        debug_assert_ne!(old_key, new_key);
        let old_bucket = self.bucket_by_key(old_key);
        let new_bucket = self.bucket_by_key(&new_key);
        {
            let (old_st, mut new_st) = if old_key < new_key.as_str() {
                let a = old_bucket.state.lock().unwrap();
                let b = new_bucket.state.lock().unwrap();
                (a, b)
            } else {
                let b = new_bucket.state.lock().unwrap();
                let a = old_bucket.state.lock().unwrap();
                (a, b)
            };

            let current_gen = self.route_binding_gen(route);
            // Keep every remaining committed dispatched permit of `route` on `old_key` (`policy:P`)
            // AND add it to `new_key` (`policy:Q`), since in-flight requests may have already been
            // counted against `policy:P` or may land on `policy:Q`.
            let shared_permits: Vec<(u64, String, Duration, Arc<Mutex<LiveBucketTarget>>)> = old_st
                .active_dispatched
                .iter()
                .filter(|(_, a)| a.committed && a.route == route)
                .map(|(&id, a)| (id, a.route.clone(), a.http_timeout, a.live.clone()))
                .collect();
            for (id, permit_route, http_timeout, live) in shared_permits {
                if !new_st.active_dispatched.contains_key(&id) {
                    live.lock()
                        .unwrap()
                        .add_bucket(new_key.clone(), new_bucket.clone());
                    new_st.in_flight = new_st.in_flight.saturating_add(1);
                    new_st.dispatched_in_flight = new_st.dispatched_in_flight.saturating_add(1);
                    new_st.active_dispatched.insert(
                        id,
                        ActiveDispatched {
                            route: permit_route,
                            http_timeout,
                            live,
                            committed: true,
                        },
                    );
                }
            }

            let old_blocked_until = old_st.blocked_until;
            new_st.policy = Some(new_policy.to_string());
            if let Some(until) = old_blocked_until
                && new_st.blocked_until.is_none_or(|prev| prev < until)
            {
                new_st.blocked_until = Some(until);
            }
            let new_deadlines = apply_headers_to_state(
                self,
                &mut new_st,
                headers,
                status_code,
                was_dispatched,
                None,
            );

            // Publish the new `route -> policy` mapping with an incremented binding generation
            // ONLY AFTER `policy:Q` has the new quota and dual-accounted in-flight reservations.
            let next_gen = current_gen.saturating_add(1);
            self.route_policy
                .lock()
                .unwrap()
                .insert(route.to_string(), (new_policy.to_string(), next_gen));

            if let Some(p) = persister {
                let now = Instant::now();
                let old_inflight = compute_inflight_deadlines(&old_st, now);
                let old_cold = old_st.cold_inflight_pause();
                let new_inflight = compute_inflight_deadlines(&new_st, now);
                let new_cold = new_st.cold_inflight_pause();
                let _ = p.commit_policy_switch_snapshot(
                    old_key,
                    &old_st,
                    &old_inflight,
                    old_cold,
                    &new_key,
                    &new_st,
                    &new_deadlines,
                    &new_inflight,
                    new_cold,
                    route,
                    new_policy,
                    global_backoff,
                );
            }
        }
        old_bucket.released.notify_waiters();
        new_bucket.released.notify_waiters();
        Some(new_key)
    }

    fn siblings(&self, origin: &str) -> Vec<(String, Arc<Bucket>)> {
        let guard = self.buckets.lock().unwrap();
        guard
            .iter()
            .filter(|(name, _)| name.as_str() != origin)
            .map(|(name, b)| (name.clone(), b.clone()))
            .collect()
    }
}

/// Combine all HTTP header fields with `name` into a single comma-separated string (RFC 9110 §5.3),
/// so repeated `X-Rate-Limit-*` / `X-Rate-Limit-*-State` fields are never truncated.
fn joined_header_values(headers: &HeaderMap, name: &str) -> Option<String> {
    let parts: Vec<&str> = headers
        .get_all(name)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    if parts.is_empty() {
        None
    } else {
        Some(parts.join(","))
    }
}

/// Parse `Retry-After` across all header fields, using the server's `Date` header as reference
/// clock whenever valid (falling back to local `SystemTime::now()`) so fast local clocks cannot
/// shorten an HTTP-date pause. Returns the longest non-zero pause.
fn retry_after_from_headers(headers: &HeaderMap) -> Option<Duration> {
    let reference_now = headers
        .get("date")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| parse_http_date(s.trim()))
        .unwrap_or_else(SystemTime::now);
    headers
        .get_all("retry-after")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .filter_map(|s| parse_retry_after(s, reference_now))
        .filter(|d| !d.is_zero())
        .max()
}

/// Server-requested pause from this response (`Retry-After`, active `*-State` penalties, or 10s
/// for a bare 429).
fn response_backoff(headers: &HeaderMap, status_code: u16) -> Option<Duration> {
    let retry = retry_after_from_headers(headers);
    // The API-wide pause is the longest of `Retry-After` and every active `*-State` penalty (their
    // policy is not known for certain); a bare 429 with neither still pauses at least 10s.
    let penalty = state_header_penalties(headers)
        .into_iter()
        .map(|(_, d)| d)
        .max();
    let bare_429 = (status_code == 429 && retry.is_none()).then(|| Duration::from_secs(10));
    retry.max(penalty).max(bare_429)
}

/// Active penalties from ALL `X-Rate-Limit-{Ip,Account}-State` header fields
/// (`hits:period:active_penalty`), parsed independently of the matching limit-definition header,
/// which GGG may omit.
fn state_header_penalties(headers: &HeaderMap) -> Vec<(&'static str, Duration)> {
    let mut out = Vec::new();
    for (label, state_key) in [
        ("ip", "x-rate-limit-ip-state"),
        ("account", "x-rate-limit-account-state"),
    ] {
        let Some(state_hdr) = joined_header_values(headers, state_key) else {
            continue;
        };
        let max_penalty = state_hdr
            .split(',')
            .filter_map(|entry| entry.trim().split(':').nth(2)?.parse::<u64>().ok())
            .max()
            .unwrap_or(0)
            .min(MAX_SERVER_DURATION_SECS);
        if max_penalty > 0 {
            out.push((label, Duration::from_secs(max_penalty)));
        }
    }
    out
}

fn header_policy(headers: &HeaderMap) -> Option<String> {
    headers
        .get("x-rate-limit-policy")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

/// Publish a `Retry-After`/429 API-wide pause in memory BEFORE any bucket update or disk write,
/// so every later reservation (which re-reads it under its bucket lock) observes it immediately.
fn publish_global_backoff(registry: &Registry, backoff: Option<Duration>) {
    let Some(d) = backoff else {
        return;
    };
    let until = Instant::now() + d;
    let mut global = registry.global_blocked_until.lock().unwrap();
    if global.is_none_or(|prev| prev < until) {
        *global = Some(until);
    }
}

/// After a response was applied to `origin` (whose lock must already be released): pause every
/// route in memory for a `Retry-After`/429 of unknown scope, and apply the same quota headers to
/// routes sharing its `X-Rate-Limit-Policy`. The global `Retry-After` deadline is already persisted
/// atomically inside the origin bucket's snapshot. Never holds two bucket locks at once.
#[allow(clippy::too_many_arguments)]
fn propagate_response(
    registry: &Registry,
    persister: Option<&DeadlinePersister>,
    origin: &str,
    already_applied: Option<&str>,
    headers: &HeaderMap,
    status_code: u16,
    global_backoff: Option<Duration>,
    dispatch_state_gen: Option<u64>,
) {
    let policy = header_policy(headers);
    if global_backoff.is_none() && policy.is_none() {
        return;
    }
    let now = Instant::now();
    for (name, bucket) in registry.siblings(origin) {
        if already_applied == Some(name.as_str()) {
            continue;
        }
        let deadlines = {
            let mut st = bucket.state.lock().unwrap();
            if policy.is_some() && st.policy == policy {
                let deadlines = apply_headers_to_state(
                    registry,
                    &mut st,
                    headers,
                    status_code,
                    false,
                    dispatch_state_gen,
                );
                if let Some(p) = persister {
                    p.record_bucket_rules(&name, &st);
                }
                deadlines
            } else if let Some(d) = global_backoff {
                let until = now + d;
                if st.blocked_until.is_none_or(|prev| prev < until) {
                    st.blocked_until = Some(until);
                }
                st.recovering_from_backoff = true;
                st.backoff_gen = registry.bump_state_gen();
                Vec::new()
            } else {
                continue;
            }
        };
        if let Some(p) = persister {
            for (scope_key, rem) in deadlines {
                p.record_deadline(&name, &scope_key, rem);
            }
        }
        bucket.released.notify_waiters();
    }
}

/// A dispatched request that never got headers may have been counted against its policy: add the
/// same conservative unconfirmed hit to every sibling route sharing that policy.
fn propagate_unconfirmed(
    registry: &Registry,
    persister: Option<&DeadlinePersister>,
    origin: &str,
    policy: Option<String>,
) {
    let Some(policy) = policy else {
        return;
    };
    let now = Instant::now();
    for (name, bucket) in registry.siblings(origin) {
        let mut st = bucket.state.lock().unwrap();
        if st.policy.as_deref() != Some(policy.as_str()) {
            continue;
        }
        for tracked in &mut st.rules {
            tracked.unconfirmed_expiries.retain(|&exp| exp > now);
            tracked
                .unconfirmed_expiries
                .push(now + Duration::from_secs(tracked.rule.period_secs));
        }
        if let Some(p) = persister {
            p.record_bucket_rules(&name, &st);
        }
    }
}

/// Outcome of `RateLimitPermit::mark_dispatched_checked` / `mark_dispatched_cancellable`.
#[derive(Debug)]
pub enum DispatchStatus {
    /// Permit is dispatched and its crash-recovery snapshot is persisted; safe to send HTTP request.
    Ready,
    /// Reservation was invalidated before dispatch (API pause, policy switch, quota exhausted);
    /// caller should release this permit and acquire a fresh one.
    Retry,
    /// `RequestCancel` triggered (e.g. `Hide`, newer hotkey, or `POESESSID` credential change on
    /// `ipc reload`) before dispatch committed; reservation was rolled back and NO HTTP request
    /// may be sent.
    Cancelled,
    /// Persisting the crash-recovery snapshot to disk failed; caller MUST NOT send the HTTP request.
    PersistFailed(std::io::Error),
}

/// RAII guard representing an in-flight request reservation against a rate-limit bucket.
pub struct RateLimitPermit {
    id: u64,
    route: String,
    /// HTTP timeout of the specific `reqwest::Client` that will execute this request, fixed at
    /// permit acquisition so a concurrent config reload cannot shrink its persisted crash deadline.
    http_timeout: Duration,
    /// `route_policy` binding generation observed when this permit was dispatched; prevents a late
    /// out-of-order response from reverting a newer policy switch.
    dispatch_policy_gen: u64,
    /// Registry state generation observed when this permit was dispatched; prevents a late
    /// out-of-order response from relaxing a stricter window limit or clearing a newer backoff.
    dispatch_state_gen: u64,
    /// Live target bucket (`(key, bucket)`); updated atomically if `route` switches policy while
    /// this dispatched permit is still in flight.
    live: Arc<Mutex<LiveBucketTarget>>,
    persister: Option<Arc<DeadlinePersister>>,
    registry: Arc<Registry>,
    dispatched: bool,
    settled: bool,
    /// Holds the registry's exclusive probe slot until this permit settles (after aliasing).
    probe: bool,
}

impl RateLimitPermit {
    fn current_buckets(&self) -> Vec<(String, Arc<Bucket>)> {
        self.live.lock().unwrap().buckets.clone()
    }

    fn current_keys(&self) -> Vec<String> {
        self.live
            .lock()
            .unwrap()
            .buckets
            .iter()
            .map(|(k, _)| k.clone())
            .collect()
    }

    fn current_bucket(&self) -> (String, Arc<Bucket>) {
        self.live.lock().unwrap().buckets[0].clone()
    }

    #[cfg(test)]
    fn current_key(&self) -> String {
        self.live.lock().unwrap().buckets[0].0.clone()
    }
}

/// Returns `true` when `st` still has capacity for the permit currently holding one of its
/// `in_flight` slots (so `st.in_flight - 1` counts only OTHER in-flight permits).
fn quota_allows_this_permit(st: &BucketState, now: Instant) -> bool {
    if st.blocked_until.is_some_and(|u| u > now) {
        return false;
    }
    let other_in_flight = st.in_flight.saturating_sub(1);
    if (st.rules.is_empty() || st.recovering_from_backoff) && other_in_flight > 0 {
        return false;
    }
    for tracked in &st.rules {
        if tracked.rule.max_hits > 0
            && effective_hits_for_rule(tracked, other_in_flight, now) >= tracked.rule.max_hits
        {
            return false;
        }
    }
    true
}

fn compute_inflight_deadlines(
    st: &BucketState,
    now: Instant,
) -> Vec<(String, Option<Duration>)> {
    st.rules
        .iter()
        .map(|tracked| {
            let key = format!("{}_inflight", rule_scope_key(&tracked.rule));
            let rem = (st.in_flight > 0)
                .then(|| {
                    let mut projected = tracked.clone();
                    let period = Duration::from_secs(tracked.rule.period_secs);
                    // GGG may accept each dispatched request anywhere up to THAT request's own
                    // `http_timeout`, so its server-side window can run until `now + http_timeout + period`.
                    for t in st.pending_dispatched_timeouts(None) {
                        let exp = now
                            + period
                                .saturating_add(t)
                                .min(Duration::from_secs(MAX_SERVER_DURATION_SECS));
                        projected.unconfirmed_expiries.push(exp);
                    }
                    let undispatched = st.in_flight.saturating_sub(st.dispatched_in_flight);
                    if undispatched > 0 {
                        let exp = now + period;
                        projected
                            .unconfirmed_expiries
                            .extend(std::iter::repeat_n(exp, undispatched as usize));
                    }
                    exhausted_rule_deadline(&projected, now).map(|(_, rem)| rem)
                })
                .flatten();
            (key, rem)
        })
        .collect()
}

impl RateLimitPermit {
    /// Mark that the HTTP request has been handed to the network layer. If the permit is
    /// later dropped without response headers (e.g. network timeout), the quota is accounted
    /// conservatively because GGG may already have counted the request.
    ///
    /// Persists crash-recovery state (including a conservative pause marker for cold buckets
    /// without rules yet) BEFORE returning `true`, and re-checks both the global pause and this
    /// bucket's live rules under its lock right before handing off to the HTTP client.
    ///
    /// Returns `false` (leaving the permit undispatched, so dropping it consumes no quota) when
    /// an API-wide pause, shutdown, or a concurrent response exhausting this bucket's quota
    /// invalidated the reservation before dispatch.
    /// Mark that the HTTP request has been handed to the network layer, returning `DispatchStatus`
    /// so callers distinguish retryable quota/pause races (`Retry`) from disk persistence failures
    /// (`PersistFailed`, where the HTTP request MUST NOT be sent).
    pub fn mark_dispatched_checked(&mut self) -> DispatchStatus {
        self.mark_dispatched_cancellable(&RequestCancel::never())
    }

    /// Like `mark_dispatched_checked`, re-checking `cancel` BOTH before persisting AND inside
    /// the post-persist commit lock so a concurrent `Hide` or `POESESSID` reload rolls back the
    /// unsent reservation cleanly instead of letting an old client send with stale credentials.
    pub fn mark_dispatched_cancellable(&mut self, cancel: &RequestCancel) -> DispatchStatus {
        // Before `mark_dispatched_cancellable()` commits, this permit is uncommitted in
        // `active_dispatched`, so its target bucket cannot be migrated yet.
        let (bucket_key, bucket) = self.current_bucket();
        {
            let mut st = bucket.state.lock().unwrap();
            if cancel.is_cancelled() {
                return DispatchStatus::Cancelled;
            }
            let now = Instant::now();
            if self.registry.global_delay(now).is_some()
                || self.registry.shutting_down.load(Ordering::SeqCst)
                || self.registry.key_for_route(&self.route) != bucket_key
                || !quota_allows_this_permit(&st, now)
            {
                return DispatchStatus::Retry;
            }
            st.dispatched_in_flight += 1;
            // Register this permit's exact `http_timeout` BEFORE releasing lock 1 so any
            // concurrent response writing a disk snapshot between lock 1 and lock 2 uses THIS
            // permit's real timeout rather than falling back to `DEFAULT_HTTP_TIMEOUT_SECS`.
            st.active_dispatched.insert(
                self.id,
                ActiveDispatched {
                    route: self.route.clone(),
                    http_timeout: self.http_timeout,
                    live: self.live.clone(),
                    committed: false,
                },
            );
            if let Some(persister) = self.persister.as_ref() {
                let inflight = compute_inflight_deadlines(&st, now);
                let cold = st.cold_inflight_pause();
                if let Err(e) = persister.commit_bucket_snapshot(
                    &bucket_key,
                    &st,
                    &[],
                    &inflight,
                    cold,
                    None,
                    None,
                ) {
                    st.dispatched_in_flight = st.dispatched_in_flight.saturating_sub(1);
                    st.active_dispatched.remove(&self.id);
                    return DispatchStatus::PersistFailed(e);
                }
            }
        }
        if self.probe
            && let Some(persister) = self.persister.as_ref()
            && let Err(e) =
                self.registry
                    .sync_probe_deadlines(&bucket_key, persister, Some(self.http_timeout))
        {
            let mut st = bucket.state.lock().unwrap();
            let now = Instant::now();
            st.dispatched_in_flight = st.dispatched_in_flight.saturating_sub(1);
            st.active_dispatched.remove(&self.id);
            let inflight = compute_inflight_deadlines(&st, now);
            let cold = st.cold_inflight_pause();
            let _ = persister.commit_bucket_snapshot(
                &bucket_key,
                &st,
                &[],
                &inflight,
                cold,
                None,
                None,
            );
            drop(st);
            let _ = self.registry.sync_probe_deadlines(&bucket_key, persister, None);
            return DispatchStatus::PersistFailed(e);
        }
        // Final re-check under the bucket lock AFTER disk writes (which may have yielded while
        // another response arrived, a window exhausted, a policy switched, or `cancel` triggered
        // e.g. because `ipc reload` changed/removed `POESESSID`).
        {
            let mut st = bucket.state.lock().unwrap();
            let now = Instant::now();
            let cancelled = cancel.is_cancelled();
            if cancelled
                || self.registry.global_delay(now).is_some()
                || self.registry.shutting_down.load(Ordering::SeqCst)
                || self.registry.key_for_route(&self.route) != bucket_key
                || !quota_allows_this_permit(&st, now)
            {
                st.dispatched_in_flight = st.dispatched_in_flight.saturating_sub(1);
                st.active_dispatched.remove(&self.id);
                if let Some(persister) = self.persister.as_ref() {
                    let inflight = compute_inflight_deadlines(&st, now);
                    let cold = st.cold_inflight_pause();
                    let _ = persister.commit_bucket_snapshot(
                        &bucket_key,
                        &st,
                        &[],
                        &inflight,
                        cold,
                        None,
                        None,
                    );
                    drop(st);
                    if self.probe {
                        let _ = self
                            .registry
                            .sync_probe_deadlines(&bucket_key, persister, None);
                    }
                }
                return if cancelled {
                    DispatchStatus::Cancelled
                } else {
                    DispatchStatus::Retry
                };
            }
            // Commit this active dispatched permit so subsequent policy switches migrate it
            // cleanly, and snapshot both route-binding and rule-definition generations.
            self.dispatch_policy_gen = self.registry.route_binding_gen(&self.route);
            self.dispatch_state_gen = self.registry.current_state_gen();
            if let Some(active) = st.active_dispatched.get_mut(&self.id) {
                active.committed = true;
            }
        }
        self.dispatched = true;
        DispatchStatus::Ready
    }

    /// Convenience boolean wrapper around `mark_dispatched_checked`.
    pub fn mark_dispatched(&mut self) -> bool {
        matches!(self.mark_dispatched_checked(), DispatchStatus::Ready)
    }

    /// Update bucket rules from HTTP response headers and release the in-flight reservation
    /// across every bucket currently accounting for this permit (including both old and new
    /// policies if `route` switched policy while this permit was in flight).
    pub fn finish_with_headers(mut self, headers: &HeaderMap, status_code: u16) {
        let global_backoff = response_backoff(headers, status_code);
        publish_global_backoff(&self.registry, global_backoff);
        let resp_policy = header_policy(headers);

        let dispatch_state_gen = self.dispatched.then_some(self.dispatch_state_gen);
        let (origin_key, already_applied, notify_buckets) = loop {
            let held = self.current_buckets();
            let held_keys: Vec<String> = held.iter().map(|(k, _)| k.clone()).collect();

            // First-time aliasing of an unaliased exclusive route probe.
            if held.len() == 1
                && held[0].0 == self.route
                && let Some(ref policy) = resp_policy
            {
                let applied = self.registry.alias_route_and_apply(
                    &self.route,
                    policy,
                    headers,
                    status_code,
                    self.dispatched,
                    Some((self.id, self.dispatched, self.dispatch_state_gen)),
                    global_backoff,
                    self.persister.as_deref(),
                );
                break (held[0].0.clone(), Some(applied), vec![held[0].1.clone()]);
            }

            let route_key_before = self.registry.key_for_route(&self.route);
            let target_key = if let Some(ref policy) = resp_policy {
                format!("{POLICY_KEY_PREFIX}{policy}")
            } else if route_key_before.starts_with(POLICY_KEY_PREFIX)
                && held_keys.binary_search(&route_key_before).is_ok()
            {
                route_key_before.clone()
            } else {
                held[0].0.clone()
            };

            // Collect every bucket we will read or mutate and lock ALL of them in strict
            // lexicographical key order to guarantee deadlock freedom.
            let mut locked_buckets: Vec<(String, Arc<Bucket>)> = held.clone();
            if locked_buckets.iter().all(|(k, _)| k != &target_key) {
                locked_buckets.push((target_key.clone(), self.registry.bucket_by_key(&target_key)));
            }
            if resp_policy.is_some()
                && route_key_before.starts_with(POLICY_KEY_PREFIX)
                && locked_buckets.iter().all(|(k, _)| k != &route_key_before)
            {
                locked_buckets.push((
                    route_key_before.clone(),
                    self.registry.bucket_by_key(&route_key_before),
                ));
            }
            locked_buckets.sort_by(|a, b| a.0.cmp(&b.0));
            locked_buckets.dedup_by(|a, b| a.0 == b.0);

            let mut states: Vec<std::sync::MutexGuard<'_, BucketState>> = locked_buckets
                .iter()
                .map(|(_, b)| b.state.lock().unwrap())
                .collect();

            if self.current_keys() != held_keys
                || (resp_policy.is_some()
                    && self.registry.key_for_route(&self.route) != route_key_before)
            {
                drop(states);
                continue;
            }

            // Release this permit's reservation from EVERY bucket currently holding it.
            for (idx, (k, _)) in locked_buckets.iter().enumerate() {
                if held_keys.binary_search(k).is_ok() {
                    let st = &mut states[idx];
                    st.in_flight = st.in_flight.saturating_sub(1);
                    if self.dispatched {
                        st.dispatched_in_flight = st.dispatched_in_flight.saturating_sub(1);
                        st.active_dispatched.remove(&self.id);
                    }
                }
            }

            let target_idx = locked_buckets
                .iter()
                .position(|(k, _)| k == &target_key)
                .expect("target_key included in locked_buckets");

            let current_gen = self.registry.route_binding_gen(&self.route);
            let stale_policy_response = self.dispatched && self.dispatch_policy_gen < current_gen;
            let switch_policy = resp_policy.as_ref().filter(|_| {
                route_key_before.starts_with(POLICY_KEY_PREFIX)
                    && route_key_before != target_key
                    && !stale_policy_response
            });

            let mut per_bucket_deadlines: Vec<Vec<(String, Duration)>> =
                vec![Vec::new(); locked_buckets.len()];
            let mut updated_route_policy: Option<(&str, &str)> = None;

            if let Some(new_policy) = switch_policy {
                let old_idx = locked_buckets
                    .iter()
                    .position(|(k, _)| k == &route_key_before)
                    .expect("route_key_before included in locked_buckets");
                // Keep every remaining committed dispatched permit of `self.route` accounted in
                // `old_st` (`policy:P`) AND also reserve it in `new_st` (`policy:Q`) so neither
                // policy can exceed its GGG quota while those requests are still in flight.
                let shared_permits: Vec<(u64, String, Duration, Arc<Mutex<LiveBucketTarget>>)> =
                    states[old_idx]
                        .active_dispatched
                        .iter()
                        .filter(|(_, a)| a.committed && a.route == self.route)
                        .map(|(&id, a)| (id, a.route.clone(), a.http_timeout, a.live.clone()))
                        .collect();
                let old_blocked_until = states[old_idx].blocked_until;
                let target_bucket_arc = locked_buckets[target_idx].1.clone();
                let new_st = &mut states[target_idx];
                for (id, permit_route, http_timeout, live) in shared_permits {
                    if !new_st.active_dispatched.contains_key(&id) {
                        live.lock()
                            .unwrap()
                            .add_bucket(target_key.clone(), target_bucket_arc.clone());
                        new_st.in_flight = new_st.in_flight.saturating_add(1);
                        new_st.dispatched_in_flight = new_st.dispatched_in_flight.saturating_add(1);
                        new_st.active_dispatched.insert(
                            id,
                            ActiveDispatched {
                                route: permit_route,
                                http_timeout,
                                live,
                                committed: true,
                            },
                        );
                    }
                }
                new_st.policy = Some(new_policy.clone());
                if let Some(until) = old_blocked_until
                    && new_st.blocked_until.is_none_or(|prev| prev < until)
                {
                    new_st.blocked_until = Some(until);
                }
                per_bucket_deadlines[target_idx] = apply_headers_to_state(
                    &self.registry,
                    new_st,
                    headers,
                    status_code,
                    self.dispatched,
                    dispatch_state_gen,
                );
                let next_gen = current_gen.saturating_add(1);
                self.registry
                    .route_policy
                    .lock()
                    .unwrap()
                    .insert(self.route.clone(), (new_policy.clone(), next_gen));
                updated_route_policy = Some((self.route.as_str(), new_policy.as_str()));
            } else if resp_policy.is_none() && held_keys.len() > 1 {
                // Headerless response (e.g. 503) for a dual-accounted permit: we still do not know
                // which policy GGG counted it against, so apply conservatively to EVERY held bucket.
                for (idx, (k, _)) in locked_buckets.iter().enumerate() {
                    if held_keys.binary_search(k).is_ok() {
                        per_bucket_deadlines[idx] = apply_headers_to_state(
                            &self.registry,
                            &mut states[idx],
                            headers,
                            status_code,
                            self.dispatched,
                            dispatch_state_gen,
                        );
                    }
                }
            } else {
                if let Some(ref policy) = resp_policy {
                    states[target_idx].policy = Some(policy.clone());
                }
                per_bucket_deadlines[target_idx] = apply_headers_to_state(
                    &self.registry,
                    &mut states[target_idx],
                    headers,
                    status_code,
                    self.dispatched,
                    dispatch_state_gen,
                );
            }

            if let Some(persister) = self.persister.as_ref() {
                let now = Instant::now();
                let inflights: Vec<Vec<(String, Option<Duration>)>> = states
                    .iter()
                    .map(|st| compute_inflight_deadlines(st, now))
                    .collect();
                let colds: Vec<Option<Duration>> =
                    states.iter().map(|st| st.cold_inflight_pause()).collect();
                let snaps: Vec<BucketSnapshot<'_>> = locked_buckets
                    .iter()
                    .enumerate()
                    .map(|(idx, (k, _))| BucketSnapshot {
                        key: k.as_str(),
                        st: &states[idx],
                        server_deadlines: &per_bucket_deadlines[idx],
                        inflight_deadlines: &inflights[idx],
                        cold_inflight_pause: colds[idx],
                    })
                    .collect();
                let _ = persister.commit_multi_buckets_snapshot(
                    &snaps,
                    updated_route_policy,
                    global_backoff,
                );
            }

            drop(states);
            let notify_buckets: Vec<Arc<Bucket>> =
                locked_buckets.into_iter().map(|(_, b)| b).collect();
            let applied = (target_key != held_keys[0]).then(|| target_key.clone());
            break (target_key, applied, notify_buckets);
        };

        propagate_response(
            &self.registry,
            self.persister.as_deref(),
            &origin_key,
            already_applied.as_deref(),
            headers,
            status_code,
            global_backoff,
            dispatch_state_gen,
        );

        if self.probe {
            if self.dispatched && resp_policy.is_none() {
                self.registry
                    .charge_unattributed_probe(&origin_key, self.persister.as_deref());
            }
            if let Some(persister) = self.persister.as_ref() {
                let _ = self
                    .registry
                    .sync_probe_deadlines(&origin_key, persister, None);
            }
            self.registry.end_probe();
        }
        self.settled = true;
        for b in notify_buckets {
            b.released.notify_waiters();
        }
    }
}

fn rule_scope_key(rule: &RateLimitRule) -> String {
    let scope_label = match rule.scope {
        RateLimitScope::Ip => "ip",
        RateLimitScope::Account => "account",
    };
    format!("{scope_label}_{}_{}", rule.max_hits, rule.period_secs)
}

impl Drop for RateLimitPermit {
    fn drop(&mut self) {
        if !self.settled {
            let mut unconfirmed_policies: Vec<(String, Option<String>)> = Vec::new();
            let held = loop {
                let held = self.current_buckets();
                let held_keys: Vec<String> = held.iter().map(|(k, _)| k.clone()).collect();
                // `held` is already sorted in strict lexicographical key order.
                let mut states: Vec<std::sync::MutexGuard<'_, BucketState>> =
                    held.iter().map(|(_, b)| b.state.lock().unwrap()).collect();
                if self.current_keys() != held_keys {
                    drop(states);
                    continue;
                }

                let mut per_bucket_deadlines: Vec<Vec<(String, Duration)>> =
                    vec![Vec::new(); held.len()];
                unconfirmed_policies.clear();
                let now = Instant::now();

                for (idx, (key, _)) in held.iter().enumerate() {
                    let st = &mut states[idx];
                    if self.dispatched {
                        unconfirmed_policies.push((key.clone(), st.policy.clone()));
                        st.dispatched_in_flight = st.dispatched_in_flight.saturating_sub(1);
                        st.active_dispatched.remove(&self.id);
                    }
                    st.in_flight = st.in_flight.saturating_sub(1);
                    if self.dispatched {
                        // Request reached the network but no response headers arrived (timeout/reset):
                        // record a conservative unconfirmed hit in EVERY policy bucket that held this
                        // permit (including both old and new policies across a switch) so neither
                        // policy can exceed its quota, AND persist all of them atomically to disk.
                        if st.rules.is_empty() {
                            let dur = Duration::from_secs(2);
                            let until = now + dur;
                            st.blocked_until = Some(match st.blocked_until {
                                Some(prev) if prev > until => prev,
                                _ => until,
                            });
                            st.recovering_from_backoff = true;
                            st.backoff_gen = self.registry.bump_state_gen();
                            per_bucket_deadlines[idx].push(("cold_timeout".to_string(), dur));
                        } else {
                            for tracked in &mut st.rules {
                                tracked.unconfirmed_expiries.retain(|&exp| exp > now);
                                let exp = now + Duration::from_secs(tracked.rule.period_secs);
                                tracked.unconfirmed_expiries.push(exp);
                                if let Some((scope_key, rem)) =
                                    exhausted_rule_deadline(tracked, now)
                                {
                                    per_bucket_deadlines[idx].push((scope_key, rem));
                                }
                            }
                        }
                    }
                }

                if let Some(persister) = self.persister.as_ref() {
                    let inflights: Vec<Vec<(String, Option<Duration>)>> = states
                        .iter()
                        .map(|st| compute_inflight_deadlines(st, now))
                        .collect();
                    let colds: Vec<Option<Duration>> =
                        states.iter().map(|st| st.cold_inflight_pause()).collect();
                    let snaps: Vec<BucketSnapshot<'_>> = held
                        .iter()
                        .enumerate()
                        .map(|(idx, (k, _))| BucketSnapshot {
                            key: k.as_str(),
                            st: &states[idx],
                            server_deadlines: &per_bucket_deadlines[idx],
                            inflight_deadlines: &inflights[idx],
                            cold_inflight_pause: colds[idx],
                        })
                        .collect();
                    let _ = persister.commit_multi_buckets_snapshot(&snaps, None, None);
                }
                drop(states);
                break held;
            };
            for (origin_key, policy) in unconfirmed_policies {
                propagate_unconfirmed(
                    &self.registry,
                    self.persister.as_deref(),
                    &origin_key,
                    policy,
                );
            }
            if self.probe {
                let probe_key = &held[0].0;
                if self.dispatched {
                    self.registry
                        .charge_unattributed_probe(probe_key, self.persister.as_deref());
                }
                if let Some(persister) = self.persister.as_ref() {
                    let _ = self
                        .registry
                        .sync_probe_deadlines(probe_key, persister, None);
                }
                self.registry.end_probe();
            }
            for (_, bucket) in held {
                bucket.released.notify_waiters();
            }
        }
    }
}

/// Compute the conservative remaining duration until this exhausted rule can FIRST drop below
/// `max_hits`. Rather than returning the earliest single expiry (which may still leave
/// `effective_hits >= max_hits` when a fresher observation alone saturates the limit), evaluate
/// every candidate expiry in ascending order until `effective_hits < max_hits`.
fn exhausted_rule_deadline(tracked: &TrackedRule, now: Instant) -> Option<(String, Duration)> {
    if tracked.rule.max_hits == 0 {
        return None;
    }
    let effective_now = effective_hits_for_rule(tracked, 0, now);
    if effective_now < tracked.rule.max_hits {
        return None;
    }
    let period = Duration::from_secs(tracked.rule.period_secs);
    let mut candidates: Vec<Instant> = tracked
        .observations
        .iter()
        .map(|o| o.observed_at + period)
        .chain(tracked.unconfirmed_expiries.iter().copied())
        .filter(|&exp| exp > now)
        .collect();
    candidates.sort_unstable();
    candidates.dedup();

    let free_at = candidates
        .iter()
        .copied()
        .find(|&t| effective_hits_for_rule(tracked, 0, t) < tracked.rule.max_hits)
        .or_else(|| candidates.last().copied());

    let rem = free_at
        .map(|t| t.saturating_duration_since(now))
        .filter(|d| !d.is_zero())
        .unwrap_or(period);
    Some((rule_scope_key(&tracked.rule), rem))
}

/// Conservative minimum API-wide pause applied on restart when `ratelimit_deadlines.json` still
/// carries an unconfirmed in-flight reservation (crash or failed post-response disk write), so a
/// lost `Retry-After` from that request cannot resume early.
const UNCONFIRMED_RESTART_PAUSE_SECS: u64 = 60;

#[derive(Debug, Default, Serialize, Deserialize)]
struct PersistedDeadlinesFile {
    #[serde(default)]
    deadlines_unix_ms: HashMap<String, u64>,
    /// Route -> `X-Rate-Limit-Policy`, so routes resolve to their shared policy bucket (and its
    /// restored deadlines) immediately after a restart.
    #[serde(default)]
    route_policies: HashMap<String, String>,
    /// Bucket key -> known windows with their live usage, so partially used (not yet exhausted)
    /// quota survives a restart instead of the bucket coming back cold.
    #[serde(default)]
    bucket_rules: HashMap<String, Vec<PersistedRule>>,
    /// Set whenever a snapshot on disk still has an unanswered dispatched request whose response
    /// (which may include a long `Retry-After`) was never successfully persisted. Cleared once
    /// all dispatched requests settle and their final snapshot is written cleanly.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    unconfirmed_inflight_since_unix_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedRule {
    rule: RateLimitRule,
    /// `(hits, window_end_unix_ms)` of server observations still inside their window.
    observations: Vec<(u32, u64)>,
    /// Expiry (unix ms) of each unconfirmed hit still counting against the window.
    unconfirmed_until_unix_ms: Vec<u64>,
}

impl PersistedRule {
    fn capture(tracked: &TrackedRule, now: Instant, now_ms: u64) -> Self {
        let period = Duration::from_secs(tracked.rule.period_secs);
        Self {
            rule: tracked.rule.clone(),
            observations: tracked
                .observations
                .iter()
                .filter_map(|o| {
                    let rem = period.checked_sub(now.duration_since(o.observed_at))?;
                    (!rem.is_zero()).then(|| (o.hits, now_ms + rem.as_millis() as u64))
                })
                .collect(),
            unconfirmed_until_unix_ms: tracked
                .unconfirmed_expiries
                .iter()
                .filter(|&&exp| exp > now)
                .map(|&exp| now_ms + (exp - now).as_millis() as u64)
                .collect(),
        }
    }

    fn restore(&self, now: Instant, now_ms: u64) -> TrackedRule {
        let period = Duration::from_secs(self.rule.period_secs.min(MAX_SERVER_DURATION_SECS));
        let remaining = |end_ms: u64| {
            (end_ms > now_ms)
                .then(|| Duration::from_millis((end_ms - now_ms).min(MAX_SERVER_DURATION_SECS * 1000)))
        };
        let mut observations = Vec::new();
        let mut unconfirmed_expiries: Vec<Instant> = self
            .unconfirmed_until_unix_ms
            .iter()
            .filter_map(|&end_ms| Some(now + remaining(end_ms)?))
            .collect();
        for &(hits, end_ms) in &self.observations {
            let Some(rem) = remaining(end_ms) else {
                continue;
            };
            if let Some(observed_at) = (now + rem).checked_sub(period) {
                observations.push(ServerObservation { hits, observed_at });
            } else {
                // System uptime shorter than `period`: preserve hits conservatively as unconfirmed.
                unconfirmed_expiries.extend(std::iter::repeat_n(now + rem, hits as usize));
            }
        }
        TrackedRule {
            rule: self.rule.clone(),
            observations,
            unconfirmed_expiries,
            def_gen: 1,
        }
    }
}

struct LoadedLimiterState {
    deadlines: HashMap<String, Duration>,
    route_policies: HashMap<String, String>,
    bucket_rules: HashMap<String, Vec<PersistedRule>>,
}

struct BucketSnapshot<'a> {
    key: &'a str,
    st: &'a BucketState,
    server_deadlines: &'a [(String, Duration)],
    inflight_deadlines: &'a [(String, Option<Duration>)],
    cold_inflight_pause: Option<Duration>,
}

#[derive(Debug)]
struct DeadlinePersister {
    path: PathBuf,
    /// Lock order: `lock` before `route_policies` before `bucket_rules` before `inflight_buckets`.
    lock: Mutex<HashMap<String, u64>>,
    route_policies: Mutex<HashMap<String, String>>,
    bucket_rules: Mutex<HashMap<String, Vec<PersistedRule>>>,
    /// Buckets currently holding at least one dispatched request whose outcome has not yet settled.
    inflight_buckets: Mutex<HashSet<String>>,
    /// Set whenever a post-response disk write fails (e.g. ENOSPC), so `flush_if_dirty` /
    /// `seal_persistence` retries persisting the latest in-memory deadlines (including `Retry-After`).
    dirty: AtomicBool,
    /// Set to `true` (under `lock`) right before the daemon releases `daemon.lock` on shutdown,
    /// guaranteeing no lingering background task can overwrite `ratelimit_deadlines.json` after a
    /// successor daemon may have taken ownership of the file.
    sealed: AtomicBool,
}

impl DeadlinePersister {
    fn load(path: PathBuf, unconfirmed_restart_pause: Duration) -> (Self, LoadedLimiterState) {
        let now_ms = now_unix_ms();
        let mut active_ms = HashMap::new();
        let mut restored = HashMap::new();
        let mut route_policies = HashMap::new();
        let mut bucket_rules = HashMap::new();
        let mut dirty_on_load = false;
        let apply_conservative_pause =
            |active_ms: &mut HashMap<String, u64>,
             restored: &mut HashMap<String, Duration>,
             reason_key: &str| {
                if !unconfirmed_restart_pause.is_zero() {
                    let pause_ms = (unconfirmed_restart_pause.as_millis() as u64)
                        .min(MAX_SERVER_DURATION_SECS.saturating_mul(1000));
                    let conservative_until = now_ms.saturating_add(pause_ms);
                    let key = format!("{GLOBAL_BUCKET}::{reason_key}");
                    active_ms.insert(key.clone(), conservative_until);
                    restored.insert(key, Duration::from_millis(pause_ms));
                }
            };
        match fs::read_to_string(&path) {
            Ok(raw) => match serde_json::from_str::<PersistedDeadlinesFile>(&raw) {
                Ok(parsed) => {
                    route_policies = parsed.route_policies;
                    bucket_rules = parsed.bucket_rules;
                    for (bucket, deadline_ms) in parsed.deadlines_unix_ms {
                        if deadline_ms > now_ms {
                            let rem_ms = deadline_ms - now_ms;
                            active_ms.insert(bucket.clone(), deadline_ms);
                            restored.insert(
                                bucket,
                                Duration::from_millis(rem_ms.min(MAX_SERVER_DURATION_SECS * 1000)),
                            );
                        }
                    }
                    // If the previous process crashed or failed to persist a response (e.g. disk
                    // full on 429) while a dispatched request was still unconfirmed on disk,
                    // enforce a conservative API-wide pause so a lost `Retry-After` cannot be
                    // bypassed after restart.
                    if !unconfirmed_restart_pause.is_zero()
                        && let Some(since_ms) = parsed.unconfirmed_inflight_since_unix_ms
                    {
                        let pause_ms = (unconfirmed_restart_pause.as_millis() as u64)
                            .min(MAX_SERVER_DURATION_SECS.saturating_mul(1000));
                        let conservative_until = since_ms.saturating_add(pause_ms);
                        if conservative_until > now_ms {
                            let rem_ms = conservative_until - now_ms;
                            let key = format!("{GLOBAL_BUCKET}::unconfirmed_inflight");
                            active_ms.insert(key.clone(), conservative_until);
                            restored.insert(
                                key,
                                Duration::from_millis(rem_ms.min(MAX_SERVER_DURATION_SECS * 1000)),
                            );
                        }
                    }
                }
                Err(e) => {
                    warn!(
                        error = %e,
                        path = %path.display(),
                        "corrupt persisted rate-limit state; enforcing conservative startup pause"
                    );
                    apply_conservative_pause(&mut active_ms, &mut restored, "corrupt_state");
                    dirty_on_load = true;
                }
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                // Clean first start: no persisted deadlines yet.
            }
            Err(e) => {
                warn!(
                    error = %e,
                    path = %path.display(),
                    "failed to read persisted rate-limit state; enforcing conservative startup pause"
                );
                apply_conservative_pause(&mut active_ms, &mut restored, "unreadable_state");
                dirty_on_load = true;
            }
        }
        (
            Self {
                path,
                lock: Mutex::new(active_ms),
                route_policies: Mutex::new(route_policies.clone()),
                bucket_rules: Mutex::new(bucket_rules.clone()),
                inflight_buckets: Mutex::new(HashSet::new()),
                dirty: AtomicBool::new(dirty_on_load),
                sealed: AtomicBool::new(false),
            },
            LoadedLimiterState {
                deadlines: restored,
                route_policies,
                bucket_rules,
            },
        )
    }

    fn flush_if_dirty(&self) -> std::io::Result<()> {
        if !self.dirty.load(Ordering::SeqCst) {
            return Ok(());
        }
        let guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        self.write_snapshot(&guard)
    }

    fn seal(&self) {
        let guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        if self.dirty.load(Ordering::SeqCst) {
            let _ = self.write_snapshot(&guard);
        }
        self.sealed.store(true, Ordering::SeqCst);
    }

    fn write_snapshot_locked(
        &self,
        deadlines: &HashMap<String, u64>,
        route_policies: &HashMap<String, String>,
        bucket_rules: &HashMap<String, Vec<PersistedRule>>,
        has_inflight: bool,
    ) -> std::io::Result<()> {
        if self.sealed.load(Ordering::SeqCst) {
            return Ok(());
        }
        let snapshot = PersistedDeadlinesFile {
            deadlines_unix_ms: deadlines.clone(),
            route_policies: route_policies.clone(),
            bucket_rules: bucket_rules.clone(),
            unconfirmed_inflight_since_unix_ms: has_inflight.then(now_unix_ms),
        };
        if let Err(e) = write_deadlines_atomic(&self.path, &snapshot) {
            self.dirty.store(true, Ordering::SeqCst);
            warn!(error = %e, path = %self.path.display(), "failed to persist rate-limit deadlines");
            return Err(e);
        }
        self.dirty.store(false, Ordering::SeqCst);
        Ok(())
    }

    fn write_snapshot(&self, deadlines: &HashMap<String, u64>) -> std::io::Result<()> {
        let route_policies = self.route_policies.lock().unwrap_or_else(|e| e.into_inner());
        let bucket_rules = self.bucket_rules.lock().unwrap_or_else(|e| e.into_inner());
        let has_inflight = !self
            .inflight_buckets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty();
        self.write_snapshot_locked(deadlines, &route_policies, &bucket_rules, has_inflight)
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_bucket_to_maps(
        guard: &mut HashMap<String, u64>,
        bucket_rules: &mut HashMap<String, Vec<PersistedRule>>,
        inflight_buckets: &mut HashSet<String>,
        now: Instant,
        now_ms: u64,
        key: &str,
        st: &BucketState,
        server_deadlines: &[(String, Duration)],
        inflight_deadlines: &[(String, Option<Duration>)],
        cold_inflight_pause: Option<Duration>,
    ) {
        if st.dispatched_in_flight > 0 {
            inflight_buckets.insert(key.to_string());
        } else {
            inflight_buckets.remove(key);
        }
        let pending_timeouts = st.pending_dispatched_timeouts(None);
        let captured: Vec<PersistedRule> = st
            .rules
            .iter()
            .map(|t| {
                let mut r = PersistedRule::capture(t, now, now_ms);
                let period_ms = t.rule.period_secs.saturating_mul(1000);
                // Pad each pending in-flight hit by THAT request's own `http_timeout` because GGG
                // may count the request late in its network lifetime; normal completion immediately
                // replaces this snapshot.
                for timeout in &pending_timeouts {
                    let timeout_ms = (timeout.as_millis() as u64)
                        .min(MAX_SERVER_DURATION_SECS.saturating_mul(1000));
                    let until = now_ms
                        .saturating_add(timeout_ms)
                        .saturating_add(period_ms);
                    r.unconfirmed_until_unix_ms.push(until);
                }
                r
            })
            .collect();

        for (scope_key, rem) in server_deadlines {
            if !rem.is_zero() {
                let dkey = format!("{key}::{scope_key}");
                let deadline_ms = now_ms.saturating_add(rem.as_millis() as u64);
                let entry = guard.entry(dkey).or_insert(0);
                if deadline_ms > *entry {
                    *entry = deadline_ms;
                }
            }
        }
        for (scope_key, rem_opt) in inflight_deadlines {
            let dkey = format!("{key}::{scope_key}");
            match rem_opt.filter(|d| !d.is_zero()) {
                Some(rem) => {
                    guard.insert(dkey, now_ms.saturating_add(rem.as_millis() as u64));
                }
                None => {
                    guard.remove(&dkey);
                }
            }
        }
        let cold_key = format!("{key}::cold_inflight");
        match cold_inflight_pause.filter(|d| !d.is_zero()) {
            Some(rem) => {
                guard.insert(cold_key, now_ms.saturating_add(rem.as_millis() as u64));
            }
            None => {
                guard.remove(&cold_key);
            }
        }
        bucket_rules.insert(key.to_string(), captured);
    }

    fn apply_global_backoff_locked(
        guard: &mut HashMap<String, u64>,
        now_ms: u64,
        global_backoff: Option<Duration>,
    ) {
        if let Some(rem) = global_backoff.filter(|d| !d.is_zero()) {
            let dkey = format!("{GLOBAL_BUCKET}::retry_after");
            let deadline_ms = now_ms.saturating_add(rem.as_millis() as u64);
            let entry = guard.entry(dkey).or_insert(0);
            if deadline_ms > *entry {
                *entry = deadline_ms;
            }
        }
    }

    /// Atomically publish bucket rules, server-confirmed deadlines, recomputed in-flight
    /// projections, cold-bucket dispatch marker, optional global `Retry-After`, and optional
    /// route-policy alias in a single disk snapshot.
    #[allow(clippy::too_many_arguments)]
    fn commit_bucket_snapshot(
        &self,
        key: &str,
        st: &BucketState,
        server_deadlines: &[(String, Duration)],
        inflight_deadlines: &[(String, Option<Duration>)],
        cold_inflight_pause: Option<Duration>,
        global_backoff: Option<Duration>,
        route_policy: Option<(&str, &str)>,
    ) -> std::io::Result<()> {
        let now = Instant::now();
        let now_ms = now_unix_ms();

        let mut guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        guard.retain(|_, &mut exp| exp > now_ms);
        Self::apply_global_backoff_locked(&mut guard, now_ms, global_backoff);

        let mut route_policies = self.route_policies.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((route, policy)) = route_policy {
            route_policies.insert(route.to_string(), policy.to_string());
        }

        let mut bucket_rules = self.bucket_rules.lock().unwrap_or_else(|e| e.into_inner());
        let mut inflight_buckets = self
            .inflight_buckets
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        Self::apply_bucket_to_maps(
            &mut guard,
            &mut bucket_rules,
            &mut inflight_buckets,
            now,
            now_ms,
            key,
            st,
            server_deadlines,
            inflight_deadlines,
            cold_inflight_pause,
        );
        self.write_snapshot_locked(
            &guard,
            &route_policies,
            &bucket_rules,
            !inflight_buckets.is_empty(),
        )
    }

    /// Atomically persist a policy switch (`old_key -> new_key`) along with the updated
    /// `route -> new_policy` mapping and any global `Retry-After` pause in ONE disk snapshot.
    #[allow(clippy::too_many_arguments)]
    fn commit_policy_switch_snapshot(
        &self,
        old_key: &str,
        old_st: &BucketState,
        old_inflight: &[(String, Option<Duration>)],
        old_cold: Option<Duration>,
        new_key: &str,
        new_st: &BucketState,
        new_deadlines: &[(String, Duration)],
        new_inflight: &[(String, Option<Duration>)],
        new_cold: Option<Duration>,
        route: &str,
        new_policy: &str,
        global_backoff: Option<Duration>,
    ) -> std::io::Result<()> {
        self.commit_two_buckets_snapshot(
            old_key,
            old_st,
            old_inflight,
            old_cold,
            new_key,
            new_st,
            new_deadlines,
            new_inflight,
            new_cold,
            Some((route, new_policy)),
            global_backoff,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_two_buckets_snapshot(
        &self,
        old_key: &str,
        old_st: &BucketState,
        old_inflight: &[(String, Option<Duration>)],
        old_cold: Option<Duration>,
        new_key: &str,
        new_st: &BucketState,
        new_deadlines: &[(String, Duration)],
        new_inflight: &[(String, Option<Duration>)],
        new_cold: Option<Duration>,
        route_policy: Option<(&str, &str)>,
        global_backoff: Option<Duration>,
    ) -> std::io::Result<()> {
        let snaps = [
            BucketSnapshot {
                key: old_key,
                st: old_st,
                server_deadlines: &[],
                inflight_deadlines: old_inflight,
                cold_inflight_pause: old_cold,
            },
            BucketSnapshot {
                key: new_key,
                st: new_st,
                server_deadlines: new_deadlines,
                inflight_deadlines: new_inflight,
                cold_inflight_pause: new_cold,
            },
        ];
        self.commit_multi_buckets_snapshot(&snaps, route_policy, global_backoff)
    }

    fn commit_multi_buckets_snapshot(
        &self,
        snapshots: &[BucketSnapshot<'_>],
        route_policy: Option<(&str, &str)>,
        global_backoff: Option<Duration>,
    ) -> std::io::Result<()> {
        let now = Instant::now();
        let now_ms = now_unix_ms();

        let mut guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        guard.retain(|_, &mut exp| exp > now_ms);
        Self::apply_global_backoff_locked(&mut guard, now_ms, global_backoff);

        let mut route_policies = self.route_policies.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((route, new_policy)) = route_policy {
            route_policies.insert(route.to_string(), new_policy.to_string());
        }

        let mut bucket_rules = self.bucket_rules.lock().unwrap_or_else(|e| e.into_inner());
        let mut inflight_buckets = self
            .inflight_buckets
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        for snap in snapshots {
            Self::apply_bucket_to_maps(
                &mut guard,
                &mut bucket_rules,
                &mut inflight_buckets,
                now,
                now_ms,
                snap.key,
                snap.st,
                snap.server_deadlines,
                snap.inflight_deadlines,
                snap.cold_inflight_pause,
            );
        }
        self.write_snapshot_locked(
            &guard,
            &route_policies,
            &bucket_rules,
            !inflight_buckets.is_empty(),
        )
    }

    /// Persist the current windows and usage of bucket `key` (called whenever its rules change).
    fn record_bucket_rules(&self, key: &str, st: &BucketState) {
        let _ = self.record_bucket_rules_with(key, st, None);
    }

    /// Like `record_bucket_rules`, with every dispatched-but-unanswered request of this bucket
    /// (plus an optional active probe timeout) saved as an unconfirmed hit expiring
    /// `http_timeout + period` from now.
    fn record_bucket_rules_with(
        &self,
        key: &str,
        st: &BucketState,
        probe_timeout: Option<Duration>,
    ) -> std::io::Result<()> {
        let now = Instant::now();
        let now_ms = now_unix_ms();
        let pending_timeouts = st.pending_dispatched_timeouts(probe_timeout);
        let captured: Vec<PersistedRule> = st
            .rules
            .iter()
            .map(|t| {
                let mut r = PersistedRule::capture(t, now, now_ms);
                let period_ms = t.rule.period_secs.saturating_mul(1000);
                for timeout in &pending_timeouts {
                    let timeout_ms = (timeout.as_millis() as u64)
                        .min(MAX_SERVER_DURATION_SECS.saturating_mul(1000));
                    let until = now_ms
                        .saturating_add(timeout_ms)
                        .saturating_add(period_ms);
                    r.unconfirmed_until_unix_ms.push(until);
                }
                r
            })
            .collect();
        let guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        self.bucket_rules
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key.to_string(), captured);
        self.write_snapshot(&guard)
    }

    fn record_deadline(&self, bucket: &str, scope_key: &str, remaining: Duration) {
        if remaining.is_zero() {
            return;
        }
        let now_ms = now_unix_ms();
        let deadline_ms = now_ms.saturating_add(remaining.as_millis() as u64);
        let key = format!("{bucket}::{scope_key}");
        let mut guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        guard.retain(|_, &mut exp| exp > now_ms);
        let entry = guard.entry(key).or_insert(0);
        if deadline_ms > *entry {
            *entry = deadline_ms;
        }
        let _ = self.write_snapshot(&guard);
    }

    /// Set (or remove, with `None`) a recomputed deadline exactly, unlike the monotonic
    /// `record_deadline`; used for the in-flight projection, which may legitimately shrink.
    fn replace_deadline(
        &self,
        bucket: &str,
        scope_key: &str,
        remaining: Option<Duration>,
    ) -> std::io::Result<()> {
        let now_ms = now_unix_ms();
        let key = format!("{bucket}::{scope_key}");
        let mut guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        let previous = guard.get(&key).copied();
        let next = remaining
            .filter(|d| !d.is_zero())
            .map(|d| now_ms.saturating_add(d.as_millis() as u64));
        if previous == next {
            return Ok(());
        }
        match next {
            Some(deadline_ms) => {
                guard.insert(key, deadline_ms);
            }
            None => {
                guard.remove(&key);
            }
        }
        guard.retain(|_, &mut exp| exp > now_ms);
        self.write_snapshot(&guard)
    }
}

fn bucket_name_from_persisted_key(key: &str) -> &str {
    key.split("::").next().unwrap_or(key)
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn write_deadlines_atomic(path: &Path, data: &PersistedDeadlinesFile) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension(format!("json.tmp.{}", std::process::id()));
    let bytes = serde_json::to_vec(data)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&tmp)?;
        let _ = file.set_permissions(fs::Permissions::from_mode(0o600));
        file.write_all(&bytes)?;
        file.sync_all()?;
    }
    fs::rename(&tmp, path)?;
    if let Some(parent) = path.parent() {
        let dir = fs::File::open(parent)?;
        if let Err(e) = dir.sync_all()
            && e.raw_os_error() != Some(libc::EINVAL)
        {
            return Err(e);
        }
    }
    Ok(())
}

/// Tracks GGG's `X-Rate-Limit-*` headers and `Retry-After` (delta-seconds and HTTP-date)
/// with serialized permit issuance, per-scope monotonic hit merging, cold-bucket single-flight
/// protection, disk-persisted server deadlines across daemon restarts, and immediate cancellation.
#[derive(Debug, Default)]
pub struct RateLimiter {
    registry: Arc<Registry>,
    persister: Option<Arc<DeadlinePersister>>,
}

impl RateLimiter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Configure the default HTTP timeout for callers that do not pass an explicit per-request
    /// timeout via `acquire_dispatch_with_timeout`.
    pub fn set_http_timeout(&self, http_timeout: Duration) {
        self.registry.set_http_timeout(http_timeout);
    }

    /// Longest HTTP timeout among all currently dispatched requests across all buckets, so
    /// graceful shutdown waits long enough even if a reload shortened the current config's timeout.
    pub fn max_active_http_timeout(&self) -> Option<Duration> {
        let buckets: Vec<Arc<Bucket>> =
            self.registry.buckets.lock().unwrap().values().cloned().collect();
        buckets
            .iter()
            .filter_map(|b| {
                b.state
                    .lock()
                    .unwrap()
                    .active_dispatched
                    .values()
                    .map(|a| a.http_timeout)
                    .max()
            })
            .max()
    }

    /// Load a rate limiter that persists server-confirmed `Retry-After`, active penalties, and
    /// exhausted window deadlines (per bucket & scope) under `cache_dir/ratelimit_deadlines.json`
    /// and restores them before the first HTTP request.
    pub fn load(cache_dir: PathBuf) -> Self {
        Self::load_with_unconfirmed_pause(
            cache_dir,
            Duration::from_secs(UNCONFIRMED_RESTART_PAUSE_SECS),
        )
    }

    fn load_with_unconfirmed_pause(
        cache_dir: PathBuf,
        unconfirmed_restart_pause: Duration,
    ) -> Self {
        let path = cache_dir.join("ratelimit_deadlines.json");
        let (persister, loaded) = DeadlinePersister::load(path, unconfirmed_restart_pause);
        let LoadedLimiterState {
            deadlines: restored,
            route_policies,
            bucket_rules,
        } = loaded;
        let registry = Arc::new(Registry::default());
        *registry.route_policy.lock().unwrap() = route_policies
            .into_iter()
            .map(|(route, policy)| (route, (policy, 1u64)))
            .collect();
        let now = Instant::now();
        let now_ms = now_unix_ms();
        for (key, rules) in &bucket_rules {
            let bucket = registry.bucket_by_key(key);
            let mut st = bucket.state.lock().unwrap();
            st.rules = rules.iter().map(|r| r.restore(now, now_ms)).collect();
            if let Some(policy) = key.strip_prefix(POLICY_KEY_PREFIX) {
                st.policy = Some(policy.to_string());
            }
        }
        // Restore the API-wide pause first so every bucket created below (or later) inherits it.
        for (persisted_key, rem) in &restored {
            if bucket_name_from_persisted_key(persisted_key) == GLOBAL_BUCKET {
                let until = now + *rem;
                let mut global = registry.global_blocked_until.lock().unwrap();
                if global.is_none_or(|prev| prev < until) {
                    *global = Some(until);
                }
            }
        }
        for (persisted_key, rem) in restored {
            let bucket_name = bucket_name_from_persisted_key(&persisted_key);
            if bucket_name == GLOBAL_BUCKET {
                continue;
            }
            let bucket = registry.bucket_by_key(bucket_name);
            let until = now + rem;
            let mut st = bucket.state.lock().unwrap();
            st.blocked_until = Some(match st.blocked_until {
                Some(prev) if prev > until => prev,
                _ => until,
            });
            st.recovering_from_backoff = true;
        }
        Self {
            registry,
            persister: Some(Arc::new(persister)),
        }
    }

    pub async fn acquire(&self, bucket_name: &str) -> RateLimitPermit {
        self.acquire_cancellable(bucket_name, &RequestCancel::never())
            .await
            .expect("never-cancelling acquire cannot cancel")
    }

    /// Acquire a permit already marked dispatched using this limiter's default HTTP timeout.
    /// Returns `Ok(None)` if `cancel` triggered, or `Err` if persisting the crash-recovery
    /// reservation to disk failed (in which case no HTTP request may be sent).
    pub async fn acquire_dispatch(
        &self,
        bucket_name: &str,
        cancel: &RequestCancel,
    ) -> anyhow::Result<Option<RateLimitPermit>> {
        self.acquire_dispatch_with_timeout(bucket_name, self.registry.http_timeout(), cancel)
            .await
    }

    /// Acquire a permit already marked dispatched, pinning `http_timeout` (the exact timeout of the
    /// `reqwest::Client` that will send this request) onto the permit so a concurrent config reload
    /// cannot shorten its persisted crash-recovery deadline.
    pub async fn acquire_dispatch_with_timeout(
        &self,
        bucket_name: &str,
        http_timeout: Duration,
        cancel: &RequestCancel,
    ) -> anyhow::Result<Option<RateLimitPermit>> {
        // Retry any previously failed post-response write (e.g. transient ENOSPC on a 429)
        // before attempting a new dispatch.
        let _ = self.flush_dirty();
        let clamped_timeout = http_timeout.min(Duration::from_secs(MAX_SERVER_DURATION_SECS));
        loop {
            let Some(mut permit) = self
                .acquire_cancellable_with_timeout(bucket_name, clamped_timeout, cancel)
                .await
            else {
                return Ok(None);
            };
            match permit.mark_dispatched_cancellable(cancel) {
                DispatchStatus::Ready => return Ok(Some(permit)),
                DispatchStatus::Cancelled => return Ok(None),
                DispatchStatus::Retry => {
                    debug!(bucket = bucket_name, "API paused before dispatch; waiting again");
                }
                DispatchStatus::PersistFailed(e) => {
                    return Err(anyhow::Error::new(e).context(format!(
                        "failed to persist rate-limit reservation for {bucket_name}; refusing to send GGG request"
                    )));
                }
            }
        }
    }

    /// Wait until this bucket allows another request, or return `None` immediately if `cancel` triggers.
    pub async fn acquire_cancellable(
        &self,
        bucket_name: &str,
        cancel: &RequestCancel,
    ) -> Option<RateLimitPermit> {
        self.acquire_cancellable_with_timeout(bucket_name, self.registry.http_timeout(), cancel)
            .await
    }

    pub async fn acquire_cancellable_with_timeout(
        &self,
        bucket_name: &str,
        http_timeout: Duration,
        cancel: &RequestCancel,
    ) -> Option<RateLimitPermit> {
        if cancel.is_cancelled() {
            return None;
        }
        'resolve: loop {
            let key = self.registry.key_for_route(bucket_name);
            let bucket = self.registry.bucket_by_key(&key);
            let _gate_guard = tokio::select! {
                biased;
                _ = cancel.cancelled() => return None,
                guard = bucket.gate.lock() => guard,
            };

            loop {
                if cancel.is_cancelled() || self.registry.shutting_down.load(Ordering::SeqCst) {
                    return None;
                }
                let mut reserved_probe = false;
                let (delay, notified) = {
                    let mut st = bucket.state.lock().unwrap();
                    // Re-resolve under this bucket's state lock (the lock `alias_route` holds while
                    // aliasing): a waiter whose route was just aliased moves to the shared policy
                    // bucket instead of reserving from the stale route bucket.
                    if self.registry.key_for_route(bucket_name) != key {
                        drop(st);
                        continue 'resolve;
                    }
                    // The API-wide pause is re-read on every reservation (under this bucket's
                    // lock; it is published before any disk write or bucket visit), so no route
                    // can slip a request through after a `Retry-After` was received.
                    let now = Instant::now();
                    // Any request on a route not yet aliased to a confirmed policy is an exclusive
                    // probe: limits received WITHOUT `X-Rate-Limit-Policy` still leave the shared
                    // quota unknown.
                    let probe = !key.starts_with(POLICY_KEY_PREFIX);
                    let probe_wait = (!probe
                        && self.registry.probe_active.load(Ordering::SeqCst))
                    .then_some(PROBE_POLL);
                    let delay = compute_delay(&st)
                        .max(self.registry.global_delay(now))
                        .max(probe_wait)
                        .filter(|d| !d.is_zero())
                        .or_else(|| {
                            probe
                                .then(|| self.registry.try_begin_probe(&key, st.in_flight).err())
                                .flatten()
                        });
                    match delay {
                        Some(d) => (Some(d), Some(bucket.released.notified())),
                        None => {
                            st.in_flight = st.in_flight.saturating_add(1);
                            st.last_acquired = Some(Instant::now());
                            reserved_probe = probe;
                            (None, None)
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
                        let notified = notified.expect("notified created when delayed");
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => return None,
                            _ = notified => {}
                            _ = tokio::time::sleep(d) => {}
                        }
                    }
                    None => {
                        let id = self
                            .registry
                            .next_permit_id
                            .fetch_add(1, Ordering::SeqCst);
                        return Some(RateLimitPermit {
                            id,
                            route: bucket_name.to_string(),
                            http_timeout: http_timeout
                                .min(Duration::from_secs(MAX_SERVER_DURATION_SECS)),
                            dispatch_policy_gen: 0,
                            dispatch_state_gen: 0,
                            live: Arc::new(Mutex::new(LiveBucketTarget::new(
                                key,
                                bucket.clone(),
                            ))),
                            persister: self.persister.clone(),
                            registry: self.registry.clone(),
                            dispatched: false,
                            settled: false,
                            probe: reserved_probe,
                        });
                    }
                }
            }
        }
    }

    /// Stop issuing permits (pending and future acquires return `None`) ahead of shutdown.
    pub fn begin_shutdown(&self) {
        self.registry.shutting_down.store(true, Ordering::SeqCst);
        let buckets: Vec<Arc<Bucket>> =
            self.registry.buckets.lock().unwrap().values().cloned().collect();
        for b in buckets {
            b.released.notify_waiters();
        }
    }

    /// Wait up to `timeout` for every reserved request to settle, so `Retry-After`/quota headers
    /// of requests GGG already counted are applied and persisted before the process exits.
    /// Returns whether all requests settled in time.
    pub async fn drain_in_flight(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        loop {
            let busy = {
                let buckets: Vec<Arc<Bucket>> =
                    self.registry.buckets.lock().unwrap().values().cloned().collect();
                buckets.iter().any(|b| b.state.lock().unwrap().in_flight > 0)
            };
            if !busy {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    /// For requests still unanswered when shutdown cannot wait any longer: persist an API-wide
    /// pause as long as the longest known window (at least `min`), since GGG may already have
    /// counted them or sent a `Retry-After` that will never be read.
    pub fn persist_unanswered_pause(&self, min: Duration) {
        let longest_window = {
            let buckets: Vec<Arc<Bucket>> =
                self.registry.buckets.lock().unwrap().values().cloned().collect();
            buckets
                .iter()
                .flat_map(|b| {
                    let st = b.state.lock().unwrap();
                    st.rules
                        .iter()
                        .map(|t| Duration::from_secs(t.rule.period_secs))
                        .collect::<Vec<_>>()
                })
                .max()
                .unwrap_or_default()
        };
        let pause = longest_window.max(min);
        if let Some(p) = self.persister.as_ref() {
            p.record_deadline(GLOBAL_BUCKET, "shutdown_unanswered", pause);
        }
    }

    /// Retry persisting rate-limit state if an earlier post-response write failed (e.g. transient
    /// ENOSPC during a 429). Also invoked automatically before `seal_persistence()`.
    pub fn flush_dirty(&self) -> std::io::Result<()> {
        if let Some(p) = self.persister.as_ref() {
            p.flush_if_dirty()
        } else {
            Ok(())
        }
    }

    /// Permanently prevent any further writes to `ratelimit_deadlines.json` (flushing any dirty
    /// unsaved response state first and synchronizing with any currently running disk write).
    /// Called on daemon shutdown before releasing `daemon.lock` so no lingering task can overwrite
    /// a successor daemon's persisted quotas or `Retry-After`.
    pub fn seal_persistence(&self) {
        if let Some(p) = self.persister.as_ref() {
            p.seal();
        }
    }

    pub fn update_from_headers(&self, bucket_name: &str, headers: &HeaderMap, status_code: u16) {
        let global_backoff = response_backoff(headers, status_code);
        publish_global_backoff(&self.registry, global_backoff);
        let key = self.registry.key_for_route(bucket_name);
        let resp_policy = header_policy(headers);
        let already_applied = if let Some(ref policy) = resp_policy {
            let target_key = format!("{POLICY_KEY_PREFIX}{policy}");
            if key != target_key {
                if key == bucket_name {
                    Some(self.registry.alias_route_and_apply(
                        bucket_name,
                        policy,
                        headers,
                        status_code,
                        false,
                        None,
                        global_backoff,
                        self.persister.as_deref(),
                    ))
                } else {
                    self.registry.rebind_and_apply_policy(
                        bucket_name,
                        &key,
                        policy,
                        headers,
                        status_code,
                        false,
                        global_backoff,
                        self.persister.as_deref(),
                    )
                }
            } else {
                None
            }
        } else {
            None
        };

        if already_applied.is_none() {
            let bucket = self.registry.bucket_by_key(&key);
            let mut st = bucket.state.lock().unwrap();
            let server_deadlines = apply_headers_to_state(
                &self.registry,
                &mut st,
                headers,
                status_code,
                false,
                None,
            );
            if let Some(persister) = self.persister.as_ref() {
                let now = Instant::now();
                let inflight = compute_inflight_deadlines(&st, now);
                let cold = st.cold_inflight_pause();
                let _ = persister.commit_bucket_snapshot(
                    &key,
                    &st,
                    &server_deadlines,
                    &inflight,
                    cold,
                    global_backoff,
                    None,
                );
            }
            drop(st);
            bucket.released.notify_waiters();
        }
        propagate_response(
            &self.registry,
            self.persister.as_deref(),
            &key,
            already_applied.as_deref(),
            headers,
            status_code,
            global_backoff,
            None,
        );
    }

    pub fn status(&self, bucket_name: &str) -> RateLimitStatus {
        let key = self.registry.key_for_route(bucket_name);
        let bucket = {
            let guard = self.registry.buckets.lock().unwrap();
            guard.get(&key).cloned()
        };
        let global_wait = self.registry.global_delay(Instant::now());
        let Some(bucket) = bucket else {
            let global_wait = global_wait.unwrap_or_default();
            let wait_secs = global_wait.as_secs() + u64::from(global_wait.subsec_nanos() > 0);
            return RateLimitStatus {
                wait_secs,
                summary: if wait_secs > 0 { "api paused".into() } else { "ready".into() },
                throttled: wait_secs > 0,
            };
        };

        let st = bucket.state.lock().unwrap();
        let delay = compute_delay(&st).max(global_wait).unwrap_or_default();
        let wait_secs = delay.as_secs() + u64::from(delay.subsec_nanos() > 0);
        let now = Instant::now();
        let summary = st
            .rules
            .iter()
            .max_by(|a, b| {
                let hits_a = effective_hits_for_rule(a, st.in_flight, now);
                let hits_b = effective_hits_for_rule(b, st.in_flight, now);
                let ra = (hits_a as f64) / (a.rule.max_hits.max(1) as f64);
                let rb = (hits_b as f64) / (b.rule.max_hits.max(1) as f64);
                ra.total_cmp(&rb)
            })
            .map(|t| {
                format!(
                    "{}/{} ({}s)",
                    effective_hits_for_rule(t, st.in_flight, now),
                    t.rule.max_hits,
                    t.rule.period_secs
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

/// Apply server rate-limit headers to bucket state and return all server-confirmed deadlines
/// (`Retry-After`, HTTP 429, active GGG penalties, and exhausted per-scope windows where
/// `current_hits >= max_hits`) that must survive daemon restarts.
fn apply_headers_to_state(
    registry: &Registry,
    state: &mut BucketState,
    headers: &HeaderMap,
    status_code: u16,
    was_dispatched: bool,
    dispatch_state_gen: Option<u64>,
) -> Vec<(String, Duration)> {
    let now = Instant::now();
    let mut persisted_deadlines: Vec<(String, Duration)> = Vec::new();
    if let Some(policy) = header_policy(headers) {
        state.policy = Some(policy);
    }

    if let Some(retry_dur) = retry_after_from_headers(headers) {
        let until = now + retry_dur;
        state.blocked_until = Some(match state.blocked_until {
            Some(prev) if prev > until => prev,
            _ => until,
        });
        state.recovering_from_backoff = true;
        state.backoff_gen = registry.bump_state_gen();
        persisted_deadlines.push(("retry_after".to_string(), retry_dur));
        warn!(
            retry_secs = retry_dur.as_secs(),
            status_code,
            "received Retry-After"
        );
    } else if status_code == 429 {
        let dur = Duration::from_secs(10);
        let until = now + dur;
        state.blocked_until = Some(match state.blocked_until {
            Some(prev) if prev > until => prev,
            _ => until,
        });
        state.recovering_from_backoff = true;
        state.backoff_gen = registry.bump_state_gen();
        persisted_deadlines.push(("retry_after".to_string(), dur));
        warn!("received 429 without valid Retry-After; backing off 10s");
    } else if status_code < 400
        && dispatch_state_gen.is_none_or(|g| g >= state.backoff_gen)
    {
        state.recovering_from_backoff = false;
    }

    let mut parsed_rules = Vec::new();
    let mut limit_only_defs: HashMap<(RateLimitScope, u64), (u32, u64)> = HashMap::new();
    for (scope, prefix) in [
        (RateLimitScope::Ip, "x-rate-limit-ip"),
        (RateLimitScope::Account, "x-rate-limit-account"),
    ] {
        let state_key = format!("{prefix}-state");
        let limit_hdr = joined_header_values(headers, prefix);
        let state_hdr = joined_header_values(headers, &state_key);
        if let Some(ref lh) = limit_hdr {
            for (period, max_hits, penalty_secs) in parse_limit_definitions(lh) {
                limit_only_defs
                    .entry((scope, period))
                    .and_modify(|(prev_max, prev_pen)| {
                        // If multiple fields define the same (scope, period), keep the strictest
                        // hit cap and longest penalty.
                        *prev_max = (*prev_max).min(max_hits);
                        *prev_pen = (*prev_pen).max(penalty_secs);
                    })
                    .or_insert((max_hits, penalty_secs));
            }
        }
        if let Some(state_hdr) = state_hdr {
            parsed_rules.extend(parse_scope_rules_with_known(
                scope,
                limit_hdr.as_deref(),
                &state_hdr,
                &state.rules,
            ));
        }
    }
    for (scope_label, dur) in state_header_penalties(headers) {
        let until = now + dur;
        if state.blocked_until.is_none_or(|prev| prev < until) {
            state.blocked_until = Some(until);
        }
        state.recovering_from_backoff = true;
        state.backoff_gen = registry.bump_state_gen();
        persisted_deadlines.push((format!("{scope_label}_penalty"), dur));
    }

    let mut next_rules = Vec::new();

    // Merge incoming rules monotonically within their (scope, period_secs), preserving active
    // observations and unconfirmed hits even when the server tightens or relaxes `max_hits`.
    // A late out-of-order response dispatched before the latest definition update (`g < prev.def_gen`)
    // may tighten `max_hits` or lengthen `penalty_secs`, but must NEVER relax a stricter active limit.
    for incoming in parsed_rules {
        let scope_label = match incoming.scope {
            RateLimitScope::Ip => "ip",
            RateLimitScope::Account => "account",
        };
        if incoming.active_penalty_secs > 0 {
            let dur = Duration::from_secs(incoming.active_penalty_secs);
            let until = now + dur;
            state.blocked_until = Some(match state.blocked_until {
                Some(prev) if prev > until => prev,
                _ => until,
            });
            state.recovering_from_backoff = true;
            state.backoff_gen = registry.bump_state_gen();
            persisted_deadlines.push((format!("{scope_label}_penalty"), dur));
        }

        let prev_match = state.rules.iter().find(|t| {
            t.rule.scope == incoming.scope && t.rule.period_secs == incoming.period_secs
        });

        let (eff_max_hits, eff_penalty_secs, def_gen) = match prev_match {
            Some(prev) => {
                let (m, pen) = if dispatch_state_gen.is_some_and(|g| g < prev.def_gen) {
                    (
                        prev.rule.max_hits.min(incoming.max_hits),
                        prev.rule.penalty_secs.max(incoming.penalty_secs),
                    )
                } else {
                    (incoming.max_hits, incoming.penalty_secs)
                };
                if m != prev.rule.max_hits || pen != prev.rule.penalty_secs {
                    (m, pen, registry.bump_state_gen())
                } else {
                    (m, pen, prev.def_gen)
                }
            }
            None => (
                incoming.max_hits,
                incoming.penalty_secs,
                registry.bump_state_gen(),
            ),
        };

        let period = Duration::from_secs(incoming.period_secs);
        let mut observations: Vec<ServerObservation> = prev_match
            .map(|p| {
                p.observations
                    .iter()
                    .filter(|o| now.duration_since(o.observed_at) < period)
                    // Any older observation with hits <= incoming.current_hits is strictly dominated
                    // by the fresher observation at `now`.
                    .filter(|o| o.hits > incoming.current_hits)
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        observations.push(ServerObservation {
            hits: incoming.current_hits,
            observed_at: now,
        });

        // Without server-side request correlation, we cannot tell whether a subsequent response's
        // higher hit count already includes an earlier timed-out/headerless request or only the
        // responding request itself. Retain each unconfirmed slot until its own window expires.
        let active_unconfirmed: Vec<Instant> = prev_match
            .map(|p| {
                p.unconfirmed_expiries
                    .iter()
                    .copied()
                    .filter(|&exp| exp > now)
                    .collect()
            })
            .unwrap_or_default();

        let high_hits = observations.iter().map(|o| o.hits).max().unwrap_or(incoming.current_hits);
        let tracked = TrackedRule {
            rule: RateLimitRule {
                max_hits: eff_max_hits,
                penalty_secs: eff_penalty_secs,
                current_hits: high_hits,
                ..incoming
            },
            observations,
            unconfirmed_expiries: active_unconfirmed,
            def_gen,
        };
        if let Some((scope_key, rem)) = exhausted_rule_deadline(&tracked, now) {
            persisted_deadlines.push((scope_key, rem));
        }
        next_rules.push(tracked);
    }

    // Apply any `X-Rate-Limit-*` window definition whose matching `*-State` entry was omitted
    // from this response: enforce the new (possibly stricter) limit immediately while keeping all
    // prior active observations/unconfirmed hits AND counting this dispatched request conservatively
    // (never treating a missing State entry as zero usage).
    for ((scope, period_secs), (max_hits, penalty_secs)) in limit_only_defs {
        if next_rules
            .iter()
            .any(|t| t.rule.scope == scope && t.rule.period_secs == period_secs)
        {
            continue;
        }
        let period = Duration::from_secs(period_secs);
        let prev_match = state
            .rules
            .iter()
            .find(|t| t.rule.scope == scope && t.rule.period_secs == period_secs);
        let (eff_max_hits, eff_penalty_secs, def_gen) = match prev_match {
            Some(prev) => {
                let (m, pen) = if dispatch_state_gen.is_some_and(|g| g < prev.def_gen) {
                    (
                        prev.rule.max_hits.min(max_hits),
                        prev.rule.penalty_secs.max(penalty_secs),
                    )
                } else {
                    (max_hits, penalty_secs)
                };
                if m != prev.rule.max_hits || pen != prev.rule.penalty_secs {
                    (m, pen, registry.bump_state_gen())
                } else {
                    (m, pen, prev.def_gen)
                }
            }
            None => (max_hits, penalty_secs, registry.bump_state_gen()),
        };
        let observations: Vec<ServerObservation> = prev_match
            .map(|p| {
                p.observations
                    .iter()
                    .filter(|o| now.duration_since(o.observed_at) < period)
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        let mut unconfirmed_expiries: Vec<Instant> = prev_match
            .map(|p| {
                p.unconfirmed_expiries
                    .iter()
                    .copied()
                    .filter(|&exp| exp > now)
                    .collect()
            })
            .unwrap_or_default();
        if was_dispatched {
            unconfirmed_expiries.push(now + period);
        }
        let current_hits = observations.iter().map(|o| o.hits).max().unwrap_or(0);
        let tracked = TrackedRule {
            rule: RateLimitRule {
                scope,
                max_hits: eff_max_hits,
                period_secs,
                penalty_secs: eff_penalty_secs,
                current_hits,
                active_penalty_secs: 0,
            },
            observations,
            unconfirmed_expiries,
            def_gen,
        };
        if let Some((scope_key, rem)) = exhausted_rule_deadline(&tracked, now) {
            persisted_deadlines.push((scope_key, rem));
        }
        next_rules.push(tracked);
    }

    // Preserve every previously known rule this response did not report (omitted scope, 503
    // without X-Rate-Limit-*, or a partial header listing only some windows of a scope), adding
    // an unconfirmed hit with its own expiry, even when its window is currently idle: this request
    // may be the first hit of a new long window. A known window is replaced only when the server
    // explicitly reports the same (scope, period) again, i.e. a stated policy change.
    for prev in &state.rules {
        let reported_window = next_rules.iter().any(|t| {
            t.rule.scope == prev.rule.scope && t.rule.period_secs == prev.rule.period_secs
        });
        if reported_window {
            continue;
        }
        let mut kept = prev.clone();
        kept.unconfirmed_expiries.retain(|&exp| exp > now);
        if was_dispatched {
            let exp = now + Duration::from_secs(kept.rule.period_secs);
            kept.unconfirmed_expiries.push(exp);
        }
        if let Some((scope_key, rem)) = exhausted_rule_deadline(&kept, now) {
            persisted_deadlines.push((scope_key, rem));
        }
        next_rules.push(kept);
    }

    if !next_rules.is_empty() {
        state.rules = next_rules;
    } else if was_dispatched && status_code >= 500 {
        // Cold bucket received 5xx without any rate-limit headers: pace briefly before retrying.
        let until = now + Duration::from_secs(2);
        state.blocked_until = Some(match state.blocked_until {
            Some(prev) if prev > until => prev,
            _ => until,
        });
        state.recovering_from_backoff = true;
        state.backoff_gen = registry.bump_state_gen();
    }
    persisted_deadlines
}

/// Parse RFC 9110 `Retry-After`: either integer delay-seconds or HTTP-date (IMF-fixdate / RFC 850 / asctime).
pub fn parse_retry_after(header_val: &str, now: SystemTime) -> Option<Duration> {
    let trimmed = header_val.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(secs) = trimmed.parse::<u64>() {
        return Some(Duration::from_secs(secs.min(MAX_SERVER_DURATION_SECS)));
    }
    let target = parse_http_date(trimmed)?;
    Some(
        target
            .duration_since(now)
            .unwrap_or(Duration::ZERO)
            .min(Duration::from_secs(MAX_SERVER_DURATION_SECS)),
    )
}

fn parse_http_date(s: &str) -> Option<SystemTime> {
    // IMF-fixdate: "Fri, 04 Dec 2026 22:05:30 GMT"
    // RFC 850:     "Friday, 04-Dec-26 22:05:30 GMT"
    // asctime:     "Fri Dec  4 22:05:30 2026"
    let tokens: Vec<&str> = s.split_whitespace().collect();
    let (day, month, year, hms) = if tokens.len() == 6 && tokens[5].eq_ignore_ascii_case("GMT") {
        // IMF-fixdate
        let day: u32 = tokens[1].parse().ok()?;
        let month = parse_month(tokens[2])?;
        let year: i32 = tokens[3].parse().ok()?;
        (day, month, year, tokens[4])
    } else if tokens.len() == 4 && tokens[3].eq_ignore_ascii_case("GMT") {
        // RFC 850: dd-Mon-yy
        let dmy: Vec<&str> = tokens[1].split('-').collect();
        if dmy.len() != 3 {
            return None;
        }
        let day: u32 = dmy[0].parse().ok()?;
        let month = parse_month(dmy[1])?;
        let yy: i32 = dmy[2].parse().ok()?;
        let year = if yy >= 70 { 1900 + yy } else { 2000 + yy };
        (day, month, year, tokens[2])
    } else if tokens.len() == 5 {
        // asctime: "Fri Dec  4 22:05:30 2026"
        let month = parse_month(tokens[1])?;
        let day: u32 = tokens[2].parse().ok()?;
        let year: i32 = tokens[4].parse().ok()?;
        (day, month, year, tokens[3])
    } else {
        return None;
    };

    let hms_parts: Vec<&str> = hms.split(':').collect();
    if hms_parts.len() != 3 {
        return None;
    }
    let hour: u32 = hms_parts[0].parse().ok()?;
    let min: u32 = hms_parts[1].parse().ok()?;
    let sec: u32 = hms_parts[2].parse().ok()?;
    if !(1..=31).contains(&day) || hour > 23 || min > 59 || sec > 60 {
        return None;
    }

    let days = days_from_civil(year, month, day)?;
    let total_secs = days
        .checked_mul(86_400)?
        .checked_add((hour as i64) * 3600 + (min as i64) * 60 + (sec as i64))?;
    if total_secs < 0 {
        return None;
    }
    Some(UNIX_EPOCH + Duration::from_secs(total_secs as u64))
}

fn parse_month(m: &str) -> Option<u32> {
    match m.to_ascii_lowercase().as_str() {
        "jan" => Some(1),
        "feb" => Some(2),
        "mar" => Some(3),
        "apr" => Some(4),
        "may" => Some(5),
        "jun" => Some(6),
        "jul" => Some(7),
        "aug" => Some(8),
        "sep" => Some(9),
        "oct" => Some(10),
        "nov" => Some(11),
        "dec" => Some(12),
        _ => None,
    }
}

/// Howard Hinnant's civil-from-epoch algorithm: days since 1970-01-01.
fn days_from_civil(year: i32, month: u32, day: u32) -> Option<i64> {
    let y = (year as i64) - i64::from(month <= 2);
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m = month as u64;
    let d = day as u64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    Some(era * 146_097 + (doe as i64) - 719_468)
}

fn effective_hits_for_rule(tracked: &TrackedRule, in_flight: u32, now: Instant) -> u32 {
    let period = Duration::from_secs(tracked.rule.period_secs);
    let server_hits = tracked
        .observations
        .iter()
        .filter(|o| now.duration_since(o.observed_at) < period)
        .map(|o| o.hits)
        .max()
        .unwrap_or(0);
    let unconfirmed = tracked
        .unconfirmed_expiries
        .iter()
        .filter(|&&exp| exp > now)
        .count() as u32;
    server_hits
        .saturating_add(unconfirmed)
        .saturating_add(in_flight)
}

fn compute_delay(state: &BucketState) -> Option<Duration> {
    let now = Instant::now();
    if let Some(until) = state.blocked_until
        && until > now
    {
        return Some(until.duration_since(now));
    }

    // Before GGG has returned any rules for this bucket (or while recovering from a 429/Retry-After),
    // allow at most 1 in-flight request so concurrent cold callers cannot burst past unknown limits.
    if (state.rules.is_empty() || state.recovering_from_backoff) && state.in_flight > 0 {
        return Some(Duration::from_millis(120));
    }

    let mut max_wait = Duration::ZERO;
    for tracked in &state.rules {
        let period = Duration::from_secs(tracked.rule.period_secs);
        let effective_hits = effective_hits_for_rule(tracked, state.in_flight, now);

        if tracked.rule.max_hits > 0 && effective_hits >= tracked.rule.max_hits {
            // Find the earliest active observation/unconfirmed expiry so we re-check as soon
            // as any blocking hit ages out.
            let earliest_obs_rem = tracked
                .observations
                .iter()
                .filter_map(|o| period.checked_sub(now.duration_since(o.observed_at)))
                .filter(|d| !d.is_zero())
                .min();
            let earliest_unconf_rem = tracked
                .unconfirmed_expiries
                .iter()
                .filter(|&&exp| exp > now)
                .min()
                .map(|exp| exp.duration_since(now));

            let wait = match (earliest_obs_rem, earliest_unconf_rem) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (Some(a), None) => Some(a),
                (None, Some(b)) => Some(b),
                // Quota is saturated solely by currently in-flight permit(s): never allow
                // another permit through just because `last_acquired` aged past `period`.
                // Wait for a permit release notification (with a safety poll fallback).
                (None, None) => Some(Duration::from_millis(120)),
            };
            if let Some(rem) = wait {
                max_wait = max_wait.max(rem);
            }
        } else if tracked.rule.max_hits >= 3
            && effective_hits + 1 >= tracked.rule.max_hits
            && let Some(last_acq) = state.last_acquired
            && let Some(rem) =
                Duration::from_millis(1200).checked_sub(now.duration_since(last_acq))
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

pub fn parse_ggg_rate_limit(limit_hdr: &str, state_hdr: &str) -> Vec<RateLimitRule> {
    parse_ggg_rate_limit_scoped(RateLimitScope::Ip, limit_hdr, state_hdr)
}

/// Parse `(period_secs, max_hits, penalty_secs)` triples from an `X-Rate-Limit-{Ip,Account}`
/// definition header independently of `*-State`, so tighter limits take effect even when the
/// matching `*-State` entry is absent.
fn parse_limit_definitions(limit_hdr: &str) -> Vec<(u64, u32, u64)> {
    limit_hdr
        .split(',')
        .filter_map(|entry| {
            let parts: Vec<&str> = entry.trim().split(':').collect();
            if parts.len() != 3 {
                return None;
            }
            let max_hits = parts[0].parse::<u32>().ok()?;
            let period_secs = parts[1].parse::<u64>().ok()?.min(MAX_SERVER_DURATION_SECS);
            let penalty_secs = parts[2].parse::<u64>().ok()?.min(MAX_SERVER_DURATION_SECS);
            Some((period_secs, max_hits, penalty_secs))
        })
        .collect()
}

/// Parse all `(scope, period)` entries from `state_hdr`, matching against `limit_hdr` when
/// provided and falling back per-(scope, period) to `known` rules whenever `limit_hdr` is absent
/// OR partial (omits an already-known window whose confirmed state IS present in `state_hdr`).
fn parse_scope_rules_with_known(
    scope: RateLimitScope,
    limit_hdr: Option<&str>,
    state_hdr: &str,
    known: &[TrackedRule],
) -> Vec<RateLimitRule> {
    let mut out = match limit_hdr {
        Some(lh) => parse_ggg_rate_limit_scoped(scope, lh, state_hdr),
        None => Vec::new(),
    };

    // Group remaining state entries by period (taking most conservative max hits/penalty per period)
    // and match each omitted period against previously known rules for `(scope, period)`.
    let mut state_by_period: HashMap<u64, (u32, u64)> = HashMap::new();
    for entry in state_hdr.split(',') {
        let parts: Vec<&str> = entry.trim().split(':').collect();
        if parts.len() != 3 {
            continue;
        }
        let (Ok(hits), Ok(period), Ok(active_penalty)) = (
            parts[0].parse::<u32>(),
            parts[1].parse::<u64>(),
            parts[2].parse::<u64>(),
        ) else {
            continue;
        };
        let period = period.min(MAX_SERVER_DURATION_SECS);
        let active_penalty = active_penalty.min(MAX_SERVER_DURATION_SECS);
        let slot = state_by_period.entry(period).or_insert((0, 0));
        slot.0 = slot.0.max(hits);
        slot.1 = slot.1.max(active_penalty);
    }

    for (period, (hits, active_penalty)) in state_by_period {
        if out.iter().any(|r| r.scope == scope && r.period_secs == period) {
            continue;
        }
        if let Some(prev) = known
            .iter()
            .find(|t| t.rule.scope == scope && t.rule.period_secs == period)
        {
            out.push(RateLimitRule {
                current_hits: hits,
                active_penalty_secs: active_penalty,
                ..prev.rule.clone()
            });
        }
    }

    out
}

pub fn parse_ggg_rate_limit_scoped(
    scope: RateLimitScope,
    limit_hdr: &str,
    state_hdr: &str,
) -> Vec<RateLimitRule> {
    let limits: Vec<&str> = limit_hdr.split(',').map(str::trim).collect();
    let states: Vec<Vec<&str>> = state_hdr
        .split(',')
        .map(|st| st.trim().split(':').collect())
        .collect();
    let mut out: Vec<RateLimitRule> = Vec::new();

    // Pair each limit with the most conservative (highest hits / highest active penalty) state
    // entry for the SAME window length rather than by position, so partial, reordered, or repeated
    // header fields never attach hits to the wrong window or drop a stricter counter/penalty.
    for lim in &limits {
        let l: Vec<&str> = lim.split(':').collect();
        let Some(period) = l.get(1) else {
            continue;
        };
        let matching_states: Vec<(u32, u64)> = states
            .iter()
            .filter(|s| s.len() == 3 && s[1] == *period)
            .filter_map(|s| Some((s[0].parse::<u32>().ok()?, s[2].parse::<u64>().ok()?)))
            .collect();
        if matching_states.is_empty() {
            continue;
        }
        let current_hits = matching_states.iter().map(|&(h, _)| h).max().unwrap_or(0);
        let active_penalty_secs = matching_states.iter().map(|&(_, p)| p).max().unwrap_or(0);
        if l.len() == 3
            && let (Ok(max_hits), Ok(period_secs), Ok(penalty_secs)) = (
                l[0].parse::<u32>(),
                l[1].parse::<u64>(),
                l[2].parse::<u64>(),
            )
        {
            let period_secs = period_secs.min(MAX_SERVER_DURATION_SECS);
            let penalty_secs = penalty_secs.min(MAX_SERVER_DURATION_SECS);
            let active_penalty_secs = active_penalty_secs.min(MAX_SERVER_DURATION_SECS);
            // Deduplicate repeated definitions for the same `(scope, period_secs)` immediately,
            // keeping the strictest `max_hits` and longest penalty so later headerless responses
            // never drop the stricter rule.
            if let Some(existing) = out
                .iter_mut()
                .find(|r| r.scope == scope && r.period_secs == period_secs)
            {
                existing.max_hits = existing.max_hits.min(max_hits);
                existing.penalty_secs = existing.penalty_secs.max(penalty_secs);
                existing.current_hits = existing.current_hits.max(current_hits);
                existing.active_penalty_secs =
                    existing.active_penalty_secs.max(active_penalty_secs);
            } else {
                out.push(RateLimitRule {
                    scope,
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
    fn retry_after_supports_http_date_longer_than_10s() {
        // 2026-12-04T22:00:00Z + 45s = 2026-12-04T22:00:45Z
        let base = parse_http_date("Fri, 04 Dec 2026 22:00:00 GMT").unwrap();
        let dur = parse_retry_after("Fri, 04 Dec 2026 22:00:45 GMT", base).unwrap();
        assert_eq!(dur, Duration::from_secs(45));

        // Live header test with future HTTP-date (> 10s from now).
        let rl = RateLimiter::new();
        let mut hdrs = HeaderMap::new();
        hdrs.insert(
            HeaderName::from_static("retry-after"),
            HeaderValue::from_static("Wed, 04 Dec 2030 22:00:45 GMT"),
        );
        rl.update_from_headers("trade2_date", &hdrs, 503);
        let st = rl.status("trade2_date");
        assert!(st.throttled);
        assert!(st.wait_secs > 10, "expected wait > 10s, got {}", st.wait_secs);
    }

    #[test]
    fn ip_and_account_rules_with_identical_limits_do_not_mix() {
        let rl = RateLimiter::new();
        let make_hdrs = |ip_state: &'static str, acc_state: &'static str| {
            let mut h = HeaderMap::new();
            h.insert(
                HeaderName::from_static("x-rate-limit-ip"),
                HeaderValue::from_static("5:10:60"),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip-state"),
                HeaderValue::from_static(ip_state),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-account"),
                HeaderValue::from_static("5:10:60"),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-account-state"),
                HeaderValue::from_static(acc_state),
            );
            h
        };

        // IP is 1/5, Account is exhausted at 5/5.
        rl.update_from_headers("trade2_scopes", &make_hdrs("1:10:0", "5:10:0"), 200);
        assert!(rl.status("trade2_scopes").throttled);

        // Delayed response reports IP 1/5 and older Account 4/5 -> Account MUST remain 5/5 (throttled)!
        rl.update_from_headers("trade2_scopes", &make_hdrs("1:10:0", "4:10:0"), 200);
        let st = rl.status("trade2_scopes");
        assert!(
            st.throttled,
            "account exhaustion was erroneously cleared by IP rule comparison"
        );
        assert_eq!(st.summary, "5/5 (10s)");
    }

    #[test]
    fn out_of_order_response_does_not_reopen_exhausted_window() {
        let rl = RateLimiter::new();
        let make_hdrs = |hits: &'static str| {
            let mut h = HeaderMap::new();
            h.insert(
                HeaderName::from_static("x-rate-limit-ip"),
                HeaderValue::from_static("2:10:60"),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip-state"),
                HeaderValue::from_static(hits),
            );
            h
        };

        rl.update_from_headers("trade2_ooo", &make_hdrs("2:10:0"), 200);
        assert!(rl.status("trade2_ooo").throttled);

        rl.update_from_headers("trade2_ooo", &make_hdrs("1:10:0"), 200);
        let st = rl.status("trade2_ooo");
        assert!(st.throttled);
        assert_eq!(st.summary, "2/2 (10s)");
    }

    #[tokio::test]
    async fn cold_bucket_allows_only_one_request_until_rules_received() {
        let rl = Arc::new(RateLimiter::new());
        let rl1 = rl.clone();
        let rl2 = rl.clone();
        let start = Instant::now();

        let (t1, t2) = tokio::join!(
            async move {
                let p = rl1.acquire("trade2_cold").await;
                let got_at = start.elapsed();
                tokio::time::sleep(Duration::from_millis(240)).await;
                let mut h = HeaderMap::new();
                h.insert(
                    HeaderName::from_static("x-rate-limit-ip"),
                    HeaderValue::from_static("5:10:60"),
                );
                h.insert(
                    HeaderName::from_static("x-rate-limit-ip-state"),
                    HeaderValue::from_static("1:10:0"),
                );
                p.finish_with_headers(&h, 200);
                got_at
            },
            async move {
                tokio::time::sleep(Duration::from_millis(20)).await;
                let _p = rl2.acquire("trade2_cold").await;
                start.elapsed()
            }
        );

        assert!(t1 < Duration::from_millis(100));
        assert!(
            t2 >= Duration::from_millis(220),
            "second caller slipped through cold bucket before first finished: t2={t2:?}"
        );
    }

    #[tokio::test]
    async fn concurrent_waiters_cannot_both_claim_last_slot() {
        let rl = Arc::new(RateLimiter::new());
        let mut hdrs = HeaderMap::new();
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
                let mut p = rl1.acquire("trade2_test").await;
                p.mark_dispatched();
                let elapsed = start.elapsed();
                tokio::time::sleep(Duration::from_millis(120)).await;
                elapsed
            },
            async move {
                tokio::time::sleep(Duration::from_millis(20)).await;
                let _p = rl2.acquire("trade2_test").await;
                start.elapsed()
            }
        );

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

    #[tokio::test]
    async fn cancelled_waiter_aborts_immediately_during_backoff() {
        let rl = Arc::new(RateLimiter::new());
        let mut hdrs = HeaderMap::new();
        hdrs.insert(
            HeaderName::from_static("retry-after"),
            HeaderValue::from_static("30"),
        );
        rl.update_from_headers("trade2_cancel", &hdrs, 429);

        let (tx, rx) = watch::channel(1u64);
        let cancel = RequestCancel::new(1, rx);

        let start = Instant::now();
        let rl_clone = rl.clone();
        let handle = tokio::spawn(async move {
            rl_clone.acquire_cancellable("trade2_cancel", &cancel).await
        });

        tokio::time::sleep(Duration::from_millis(50)).await;
        let _ = tx.send(2);
        let res = handle.await.unwrap();
        assert!(res.is_none());
        assert!(start.elapsed() < Duration::from_millis(500));
    }

    #[tokio::test]
    async fn dropped_dispatched_permit_conservatively_consumes_slot() {
        let rl = RateLimiter::new();
        let mut hdrs = HeaderMap::new();
        hdrs.insert(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("2:10:60"),
        );
        hdrs.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("1:10:0"),
        );
        rl.update_from_headers("trade2_timeout", &hdrs, 200);
        assert!(!rl.status("trade2_timeout").throttled);

        // Simulate request sent to GGG that timed out before headers returned.
        {
            let mut permit = rl.acquire("trade2_timeout").await;
            permit.mark_dispatched();
            // dropped without finish_with_headers
        }

        let st = rl.status("trade2_timeout");
        assert!(
            st.throttled,
            "timed-out dispatched request must conservatively consume the last slot"
        );
        assert_eq!(st.summary, "2/2 (10s)");
    }

    #[tokio::test]
    async fn headerless_503_and_partial_scope_headers_preserve_quota_accounting() {
        let rl = RateLimiter::new();
        let mut hdrs = HeaderMap::new();
        hdrs.insert(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("5:10:60"),
        );
        hdrs.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("1:10:0"),
        );
        hdrs.insert(
            HeaderName::from_static("x-rate-limit-account"),
            HeaderValue::from_static("2:10:60"),
        );
        hdrs.insert(
            HeaderName::from_static("x-rate-limit-account-state"),
            HeaderValue::from_static("1:10:0"),
        );
        rl.update_from_headers("trade2_partial", &hdrs, 200);

        // Dispatched request receives 503 with ONLY IP headers (Account omitted):
        // Account rule must be preserved and conservatively incremented from 1/2 -> 2/2 (throttled).
        let mut ip_only = HeaderMap::new();
        ip_only.insert(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("5:10:60"),
        );
        ip_only.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("2:10:0"),
        );
        let mut permit = rl.acquire("trade2_partial").await;
        permit.mark_dispatched();
        permit.finish_with_headers(&ip_only, 503);

        let st = rl.status("trade2_partial");
        assert!(
            st.throttled,
            "omitted account scope must be preserved and incremented conservatively"
        );
        assert_eq!(st.summary, "2/2 (10s)");

        // Separate limiter/bucket receiving 503 with zero rate-limit headers also consumes last slot.
        let rl2 = RateLimiter::new();
        let mut two_limit = HeaderMap::new();
        two_limit.insert(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("2:10:60"),
        );
        two_limit.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("1:10:0"),
        );
        rl2.update_from_headers("trade2_503", &two_limit, 200);
        let mut p2 = rl2.acquire("trade2_503").await;
        p2.mark_dispatched();
        p2.finish_with_headers(&HeaderMap::new(), 503);
        assert!(rl2.status("trade2_503").throttled);
        assert_eq!(rl2.status("trade2_503").summary, "2/2 (10s)");
    }

    #[tokio::test]
    async fn timeout_near_window_boundary_retains_own_expiry_after_old_window_ends() {
        let rl = RateLimiter::new();
        let mut h = HeaderMap::new();
        h.insert(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("1:1:10"),
        );
        h.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("0:1:0"),
        );
        rl.update_from_headers("trade2_boundary", &h, 200);

        // Wait 700ms into the 1s window, then dispatch a request that times out (drops without headers).
        tokio::time::sleep(Duration::from_millis(700)).await;
        {
            let mut p = rl.acquire("trade2_boundary").await;
            p.mark_dispatched();
        }

        // Wait 450ms -> old `observed_at` (1.15s ago) has expired, but our timed-out request
        // was only 450ms ago so the 1s window from that request MUST STILL be throttled!
        tokio::time::sleep(Duration::from_millis(450)).await;
        let st = rl.status("trade2_boundary");
        assert!(
            st.throttled,
            "timed-out request near window boundary was forgotten too early"
        );
        assert_eq!(st.summary, "1/1 (1s)");
    }

    #[tokio::test]
    async fn lower_server_count_near_old_window_expiry_is_retained_after_old_window_ends() {
        let rl = RateLimiter::new();
        let make_hdrs = |hits: &'static str| {
            let mut h = HeaderMap::new();
            h.insert(
                HeaderName::from_static("x-rate-limit-ip"),
                HeaderValue::from_static("5:1:60"),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip-state"),
                HeaderValue::from_static(hits),
            );
            h
        };

        // Observe 4/5 at t = 0.
        rl.update_from_headers("trade2_slide", &make_hdrs("4:1:0"), 200);
        assert_eq!(rl.status("trade2_slide").summary, "4/5 (1s)");

        // At t = 750ms, server window rolled over and fresh request reports 1/5.
        tokio::time::sleep(Duration::from_millis(750)).await;
        rl.update_from_headers("trade2_slide", &make_hdrs("1:1:0"), 200);
        // While old observation is still active, high-water stays 4/5.
        assert_eq!(rl.status("trade2_slide").summary, "4/5 (1s)");

        // At t = 1150ms, old 4/5 observation has expired, but fresh 1/5 at 750ms is STILL active!
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert_eq!(rl.status("trade2_slide").summary, "1/5 (1s)");
    }

    #[tokio::test]
    async fn subsequent_response_growth_does_not_release_timed_out_quota() {
        let rl = RateLimiter::new();
        let make_hdrs = |hits: &'static str| {
            let mut h = HeaderMap::new();
            h.insert(
                HeaderName::from_static("x-rate-limit-ip"),
                HeaderValue::from_static("3:10:60"),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip-state"),
                HeaderValue::from_static(hits),
            );
            h
        };

        // Initial state: 1/3 used.
        rl.update_from_headers("trade2_corr", &make_hdrs("1:10:0"), 200);
        assert_eq!(rl.status("trade2_corr").summary, "1/3 (10s)");

        // Request A is dispatched and times out without returning headers -> reserves 1 unconfirmed slot (2/3).
        {
            let mut permit_a = rl.acquire("trade2_corr").await;
            permit_a.mark_dispatched();
        }
        assert_eq!(rl.status("trade2_corr").summary, "2/3 (10s)");

        // Request B completes and server reports 2/3 (which may only reflect the initial hit + B itself,
        // NOT timed-out A). Unconfirmed slot for A must NOT be released: effective count is 3/3 (throttled).
        let mut permit_b = rl.acquire("trade2_corr").await;
        permit_b.mark_dispatched();
        permit_b.finish_with_headers(&make_hdrs("2:10:0"), 200);

        let st = rl.status("trade2_corr");
        assert!(
            st.throttled,
            "growth explained by request B itself must not release timed-out request A's quota"
        );
        assert_eq!(st.summary, "3/3 (10s)");
    }

    #[tokio::test]
    async fn in_flight_permit_held_longer_than_window_still_blocks_second_acquire() {
        let rl = Arc::new(RateLimiter::new());
        let mut h = HeaderMap::new();
        h.insert(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("1:1:10"),
        );
        h.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("0:1:0"),
        );
        rl.update_from_headers("trade2_inflight", &h, 200);

        // Hold the sole permit longer than the 1s rule window.
        let p1 = rl.acquire("trade2_inflight").await;
        tokio::time::sleep(Duration::from_millis(1150)).await;

        assert!(
            rl.status("trade2_inflight").throttled,
            "held in-flight permit must remain throttled past window duration"
        );

        let rl_clone = rl.clone();
        let second = tokio::spawn(async move { rl_clone.acquire("trade2_inflight").await });

        // Give the waiter plenty of time to make sure it does NOT slip through while p1 is held.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            !second.is_finished(),
            "second acquire must wait until in-flight permit is released"
        );

        // Releasing p1 (not dispatched) wakes the waiter immediately.
        drop(p1);
        let p2 = tokio::time::timeout(Duration::from_millis(300), second)
            .await
            .expect("second acquire should succeed immediately after p1 releases")
            .unwrap();
        drop(p2);
    }

    #[tokio::test]
    async fn persisted_retry_after_survives_new_rate_limiter_instance() {
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-rl-persist-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        {
            let rl1 = RateLimiter::load(dir.clone());
            let mut h = HeaderMap::new();
            h.insert(
                HeaderName::from_static("retry-after"),
                HeaderValue::from_static("1"),
            );
            rl1.update_from_headers("trade2_search", &h, 429);
            assert!(rl1.status("trade2_search").throttled);
        }

        // Simulate daemon restart: brand-new RateLimiter loaded from the same cache dir.
        let rl2 = RateLimiter::load(dir.clone());
        assert!(
            rl2.status("trade2_search").throttled,
            "new RateLimiter must restore active Retry-After deadline before first HTTP request"
        );
        let start = Instant::now();
        let _permit = rl2.acquire("trade2_search").await;
        assert!(
            start.elapsed() >= Duration::from_millis(800),
            "restarted RateLimiter bypassed persisted Retry-After: {:?}",
            start.elapsed()
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn persisted_exhausted_http_200_window_survives_restart() {
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-rl-exhaust-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        {
            let rl1 = RateLimiter::load(dir.clone());
            let mut h = HeaderMap::new();
            h.insert(
                HeaderName::from_static("x-rate-limit-ip"),
                HeaderValue::from_static("2:1:60"),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip-state"),
                HeaderValue::from_static("2:1:0"),
            );
            // Normal HTTP 200 with NO Retry-After, but last quota slot is exhausted (2/2 for 1s).
            rl1.update_from_headers("trade2_search", &h, 200);
            assert!(rl1.status("trade2_search").throttled);
        }

        // Brand-new limiter after restart must still respect the exhausted 1s window.
        let rl2 = RateLimiter::load(dir.clone());
        assert!(
            rl2.status("trade2_search").throttled,
            "exhausted HTTP 200 quota window must persist across restart"
        );
        let start = Instant::now();
        let _permit = rl2.acquire("trade2_search").await;
        assert!(
            start.elapsed() >= Duration::from_millis(800),
            "restarted RateLimiter bypassed exhausted HTTP 200 window: {:?}",
            start.elapsed()
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn persisted_timeout_exhausted_quota_survives_restart() {
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-rl-timeout-persist-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        {
            let rl1 = RateLimiter::load(dir.clone());
            let mut h = HeaderMap::new();
            h.insert(
                HeaderName::from_static("x-rate-limit-ip"),
                HeaderValue::from_static("2:1:60"),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip-state"),
                HeaderValue::from_static("1:1:0"),
            );
            rl1.update_from_headers("trade2_search", &h, 200);
            assert!(!rl1.status("trade2_search").throttled);

            // Second request is dispatched and times out (drops without headers) -> saturates 2/2.
            let mut p = rl1.acquire("trade2_search").await;
            p.mark_dispatched();
            drop(p);
            assert!(rl1.status("trade2_search").throttled);
        }

        // New limiter created after daemon restart must restore the timeout-exhausted window.
        let rl2 = RateLimiter::load(dir.clone());
        assert!(
            rl2.status("trade2_search").throttled,
            "timeout-exhausted quota must persist across daemon restart"
        );
        let start = Instant::now();
        let _permit = rl2.acquire("trade2_search").await;
        assert!(
            start.elapsed() >= Duration::from_millis(800),
            "restarted RateLimiter bypassed timeout-exhausted window: {:?}",
            start.elapsed()
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn retry_after_on_one_route_pauses_every_route_and_survives_restart() {
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-rl-global-pause-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let mut h = HeaderMap::new();
        h.insert(
            HeaderName::from_static("retry-after"),
            HeaderValue::from_static("60"),
        );
        {
            let rl = RateLimiter::load(dir.clone());
            let mut p = rl.acquire("trade2_data").await;
            p.mark_dispatched();
            p.finish_with_headers(&h, 429);
            // `trade2_search` was never used before the 429 on `/data/stats`.
            let status = rl.status("trade2_search");
            assert!(status.throttled && status.wait_secs > 50, "{status:?}");
            let blocked = tokio::time::timeout(
                Duration::from_millis(150),
                rl.acquire("trade2_search"),
            )
            .await;
            assert!(blocked.is_err(), "a route first used during the pause must wait");
        }

        let restarted = RateLimiter::load(dir.clone());
        let delay = restarted
            .registry
            .global_delay(Instant::now())
            .unwrap_or_default();
        assert!(delay > Duration::from_secs(50), "global pause lost on restart: {delay:?}");
        assert!(restarted.status("trade2_fetch").throttled);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn multi_day_retry_after_is_honored_not_clamped_to_a_day() {
        let two_days = parse_retry_after("172800", SystemTime::now()).unwrap();
        assert_eq!(two_days, Duration::from_secs(172_800));

        let rl = RateLimiter::new();
        let mut h = HeaderMap::new();
        h.insert(
            HeaderName::from_static("retry-after"),
            HeaderValue::from_static("172800"),
        );
        rl.update_from_headers("trade2_long", &h, 429);
        assert!(rl.status("trade2_long").wait_secs > 86_400);
    }

    #[tokio::test]
    async fn routes_sharing_a_policy_reserve_slots_from_one_bucket() {
        let rl = RateLimiter::new();
        let policy_headers = |state: &'static str| {
            let mut h = HeaderMap::new();
            h.insert(
                HeaderName::from_static("x-rate-limit-policy"),
                HeaderValue::from_static("trade-shared-policy"),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip"),
                HeaderValue::from_static("3:60:60"),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip-state"),
                HeaderValue::from_static(state),
            );
            h
        };
        rl.update_from_headers("route_search", &policy_headers("1:60:0"), 200);
        rl.update_from_headers("route_fetch", &policy_headers("1:60:0"), 200);

        // 1/3 used: one slot each per route would be 2 reservations; the shared bucket must allow
        // exactly 2 in total before any response arrives.
        let a = rl.acquire("route_search").await;
        let b = rl.acquire("route_fetch").await;
        let third = tokio::time::timeout(Duration::from_millis(200), rl.acquire("route_search")).await;
        assert!(third.is_err(), "a third in-flight reservation would exceed the shared 3/60 quota");
        drop((a, b));
    }

    #[tokio::test]
    async fn waiter_parked_before_first_alias_moves_to_policy_bucket() {
        let rl = Arc::new(RateLimiter::new());
        let limit = |policy: bool, state: &'static str| {
            let mut h = HeaderMap::new();
            if policy {
                h.insert(
                    HeaderName::from_static("x-rate-limit-policy"),
                    HeaderValue::from_static("trade-shared-policy"),
                );
            }
            h.insert(
                HeaderName::from_static("x-rate-limit-ip"),
                HeaderValue::from_static("2:60:60"),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip-state"),
                HeaderValue::from_static(state),
            );
            h
        };
        // route_b is already aliased to the policy; route_a has never answered.
        rl.update_from_headers("route_b", &limit(true, "0:60:0"), 200);

        let probe = rl.acquire("route_a").await;
        let waiter = {
            let rl = rl.clone();
            tokio::spawn(async move { rl.acquire("route_a").await })
        };
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!waiter.is_finished(), "a second request on an unaliased route waits for the probe");

        // The probe's response confirms the shared policy and aliases route_a.
        probe.finish_with_headers(&limit(true, "1:60:0"), 200);
        let moved = tokio::time::timeout(Duration::from_millis(500), waiter)
            .await
            .expect("waiter proceeds after the probe settled")
            .unwrap();
        assert_eq!(
            moved.current_key(), "policy:trade-shared-policy",
            "the parked waiter must reserve from the shared policy bucket"
        );

        // 1 observed + the moved waiter in flight = 2/2: route_b must now wait.
        let b = tokio::time::timeout(Duration::from_millis(150), rl.acquire("route_b")).await;
        assert!(b.is_err(), "route_b must see the slot taken via route_a");
        drop(moved);
    }

    #[tokio::test]
    async fn route_with_limits_but_no_policy_header_stays_exclusive() {
        let rl = Arc::new(RateLimiter::new());
        let mut shared = HeaderMap::new();
        shared.insert(
            HeaderName::from_static("x-rate-limit-policy"),
            HeaderValue::from_static("trade-shared-policy"),
        );
        shared.insert(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("2:60:60"),
        );
        shared.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("1:60:0"),
        );
        rl.update_from_headers("route_search", &shared, 200);

        let mut no_policy = shared.clone();
        no_policy.remove("x-rate-limit-policy");
        rl.update_from_headers("route_fetch", &no_policy, 200);

        // route_fetch has rules but no confirmed policy: its request is still an exclusive probe.
        let fetch = rl.acquire("route_fetch").await;
        let search = tokio::time::timeout(Duration::from_millis(150), rl.acquire("route_search")).await;
        assert!(
            search.is_err(),
            "search and fetch must not both take the last slot of a possibly shared quota"
        );
        drop(fetch);
    }

    #[tokio::test]
    async fn headerless_hit_recorded_before_alias_is_carried_into_policy_bucket() {
        let rl = RateLimiter::new();
        let mut plain = HeaderMap::new();
        plain.insert(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("2:60:60"),
        );
        plain.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("1:60:0"),
        );
        rl.update_from_headers("route_x", &plain, 200);
        {
            // Times out without headers: an unconfirmed hit lands in the route bucket.
            let mut p = rl.acquire("route_x").await;
            p.mark_dispatched();
        }
        let mut with_policy = plain.clone();
        with_policy.insert(
            HeaderName::from_static("x-rate-limit-policy"),
            HeaderValue::from_static("trade-shared-policy"),
        );
        with_policy.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("0:60:0"),
        );
        rl.update_from_headers("route_x", &with_policy, 200);
        assert_eq!(
            rl.registry.key_for_route("route_x"),
            "policy:trade-shared-policy"
        );
        let status = rl.status("route_x");
        assert!(
            status.throttled,
            "the earlier 1/2 observation plus the headerless hit must exhaust the policy bucket: {status:?}"
        );
    }

    #[tokio::test]
    async fn pause_published_after_permit_issue_blocks_dispatch() {
        let rl = Arc::new(RateLimiter::new());
        let mut permit = rl.acquire("trade2_search").await;

        let mut h = HeaderMap::new();
        h.insert(
            HeaderName::from_static("retry-after"),
            HeaderValue::from_static("60"),
        );
        rl.update_from_headers("trade2_data", &h, 429);

        assert!(
            !permit.mark_dispatched(),
            "a 429 received between permit issue and send must stop the send"
        );
        drop(permit);
        let blocked = tokio::time::timeout(
            Duration::from_millis(150),
            rl.acquire_dispatch("trade2_search", &RequestCancel::never()),
        )
        .await;
        assert!(blocked.is_err(), "acquire_dispatch must wait out the pause");
    }

    #[tokio::test]
    async fn unknown_policy_probe_is_exclusive_with_known_policy_requests() {
        let rl = Arc::new(RateLimiter::new());
        let mut h = HeaderMap::new();
        h.insert(
            HeaderName::from_static("x-rate-limit-policy"),
            HeaderValue::from_static("trade-shared-policy"),
        );
        h.insert(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("2:60:60"),
        );
        h.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("1:60:0"),
        );
        rl.update_from_headers("route_known", &h, 200);

        // The new route's first request takes the exclusive probe slot.
        let probe = rl.acquire("route_new").await;
        let known = {
            let rl = rl.clone();
            tokio::spawn(async move { rl.acquire("route_known").await })
        };
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(
            !known.is_finished(),
            "the known route must not take the last shared slot while the probe is in flight"
        );

        // Probe answers for a DIFFERENT policy: the known route may proceed afterwards.
        let mut other = h.clone();
        other.insert(
            HeaderName::from_static("x-rate-limit-policy"),
            HeaderValue::from_static("other-policy"),
        );
        other.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("1:60:0"),
        );
        probe.finish_with_headers(&other, 200);
        tokio::time::timeout(Duration::from_millis(500), known)
            .await
            .expect("known route proceeds once the probe settled")
            .unwrap();
    }

    #[tokio::test]
    async fn shutdown_blocks_new_permits_and_drains_dispatched_requests() {
        let rl = Arc::new(RateLimiter::new());
        let mut permit = rl.acquire("trade2_search").await;
        assert!(permit.mark_dispatched());
        rl.begin_shutdown();
        assert!(
            rl.acquire_cancellable("trade2_fetch", &RequestCancel::never())
                .await
                .is_none()
        );
        assert!(!rl.drain_in_flight(Duration::from_millis(50)).await);

        let drainer = {
            let rl = rl.clone();
            tokio::spawn(async move { rl.drain_in_flight(Duration::from_secs(2)).await })
        };
        tokio::time::sleep(Duration::from_millis(30)).await;
        permit.finish_with_headers(&HeaderMap::new(), 200);
        assert!(drainer.await.unwrap());
    }

    #[tokio::test]
    async fn unanswered_requests_at_forced_shutdown_persist_a_pause() {
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-rl-shutdown-pause-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        {
            let rl = RateLimiter::load(dir.clone());
            rl.update_from_headers("trade2_search", &ip_limit_headers("1:1:0"), 200);
            rl.persist_unanswered_pause(Duration::from_secs(60));
        }
        let restarted = RateLimiter::load(dir.clone());
        let status = restarted.status("trade2_search");
        assert!(status.throttled && status.wait_secs > 50, "{status:?}");
        let _ = fs::remove_dir_all(&dir);
    }

    fn shared_policy_headers(limit: &'static str, state: &'static str) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert(
            HeaderName::from_static("x-rate-limit-policy"),
            HeaderValue::from_static("trade-shared-policy"),
        );
        h.insert(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static(limit),
        );
        h.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static(state),
        );
        h
    }

    #[tokio::test]
    async fn probe_response_omitting_a_known_policy_window_still_counts_there() {
        let rl = RateLimiter::new();
        rl.update_from_headers(
            "route_known",
            &shared_policy_headers("2:60:60,10:300:60", "1:60:0,0:300:0"),
            200,
        );

        let mut probe = rl.acquire("route_new").await;
        assert!(probe.mark_dispatched());
        // Same policy, but the 60s window's counters are missing from this response.
        probe.finish_with_headers(&shared_policy_headers("10:300:60", "1:300:0"), 200);

        let next = tokio::time::timeout(Duration::from_millis(150), rl.acquire("route_known")).await;
        assert!(
            next.is_err(),
            "1/2 observed + the probe's unconfirmed hit in the omitted window must exhaust it"
        );
    }

    #[tokio::test]
    async fn crash_during_probe_keeps_known_policy_exhausted_after_restart() {
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-rl-probe-crash-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        {
            let rl = RateLimiter::load(dir.clone());
            rl.update_from_headers("route_known", &shared_policy_headers("2:60:60", "1:60:0"), 200);
            let mut probe = rl.acquire("route_new").await;
            assert!(probe.mark_dispatched());
            // Crash before the probe's response.
            std::mem::forget(probe);
        }
        let restarted = RateLimiter::load(dir.clone());
        let status = restarted.status("route_known");
        assert!(
            status.throttled && status.wait_secs > 50,
            "the probe may have taken the last shared slot: {status:?}"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn partially_used_quota_survives_restart() {
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-rl-partial-quota-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        {
            let rl = RateLimiter::load(dir.clone());
            rl.update_from_headers("route_known", &shared_policy_headers("5:60:60", "4:60:0"), 200);
        }

        let rl = RateLimiter::load(dir.clone());
        assert!(!rl.status("route_known").throttled, "4/5 still has one slot");
        {
            // The last slot is used and the request times out without headers.
            let mut p = rl.acquire("route_known").await;
            assert!(p.mark_dispatched());
        }
        let status = rl.status("route_known");
        assert!(
            status.throttled && status.wait_secs > 50,
            "restored 4/5 + the headerless hit must exhaust the 60s window, not a 2s cold pause: {status:?}"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn timed_out_probe_is_charged_to_every_known_policy() {
        let rl = RateLimiter::new();
        let mut h = HeaderMap::new();
        h.insert(
            HeaderName::from_static("x-rate-limit-policy"),
            HeaderValue::from_static("trade-shared-policy"),
        );
        h.insert(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("2:60:60"),
        );
        h.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("1:60:0"),
        );
        rl.update_from_headers("route_known", &h, 200);

        {
            let mut probe = rl.acquire("route_new").await;
            assert!(probe.mark_dispatched());
            // Dropped without headers: a timeout after GGG may have counted it.
        }

        let next = tokio::time::timeout(Duration::from_millis(150), rl.acquire("route_known")).await;
        assert!(
            next.is_err(),
            "1/2 used + the unattributed probe hit must exhaust the shared quota"
        );
    }

    #[tokio::test]
    async fn first_request_of_unknown_policy_route_waits_for_exhausted_policy() {
        let rl = RateLimiter::new();
        let mut h = HeaderMap::new();
        h.insert(
            HeaderName::from_static("x-rate-limit-policy"),
            HeaderValue::from_static("trade-shared-policy"),
        );
        h.insert(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("2:60:60"),
        );
        h.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("2:60:0"),
        );
        rl.update_from_headers("route_known", &h, 200);

        let first = tokio::time::timeout(Duration::from_millis(150), rl.acquire("route_new")).await;
        assert!(
            first.is_err(),
            "a route of still-unknown policy must not bypass an exhausted known policy"
        );
    }

    #[test]
    fn longer_state_penalty_wins_over_shorter_retry_after_on_other_routes() {
        let rl = RateLimiter::new();
        let mut h = HeaderMap::new();
        h.insert(
            HeaderName::from_static("retry-after"),
            HeaderValue::from_static("10"),
        );
        h.insert(
            HeaderName::from_static("x-rate-limit-account-state"),
            HeaderValue::from_static("5:10:60"),
        );
        rl.update_from_headers("trade2_search", &h, 429);
        let other = rl.status("trade2_fetch");
        assert!(
            other.throttled && other.wait_secs > 50,
            "another route must stay paused for the 60s penalty, not the 10s Retry-After: {other:?}"
        );
    }

    #[test]
    fn state_header_without_limit_header_updates_known_window_counters() {
        let rl = RateLimiter::new();
        rl.update_from_headers("trade2_state_only", &ip_limit_headers("2:1:0"), 200);
        let mut h = HeaderMap::new();
        h.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("5:1:0"),
        );
        rl.update_from_headers("trade2_state_only", &h, 200);
        let status = rl.status("trade2_state_only");
        assert!(
            status.throttled,
            "confirmed 5/5 from a state-only header must exhaust the known window: {status:?}"
        );
    }

    #[test]
    fn active_penalty_in_state_header_applies_without_limit_header() {
        let rl = RateLimiter::new();
        let mut h = HeaderMap::new();
        h.insert(
            HeaderName::from_static("x-rate-limit-account-state"),
            HeaderValue::from_static("5:10:60"),
        );
        rl.update_from_headers("trade2_penalty", &h, 429);
        let status = rl.status("trade2_penalty");
        assert!(
            status.throttled && status.wait_secs > 50,
            "a 60s active penalty must not shrink to the bare-429 10s pause: {status:?}"
        );
        assert!(rl.status("trade2_other_route").wait_secs > 50);
    }

    #[tokio::test]
    async fn route_policy_alias_survives_restart() {
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-rl-policy-alias-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let mut h = HeaderMap::new();
        h.insert(
            HeaderName::from_static("x-rate-limit-policy"),
            HeaderValue::from_static("trade-shared-policy"),
        );
        h.insert(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("2:60:60"),
        );
        h.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("0:60:0"),
        );
        {
            let rl = RateLimiter::load(dir.clone());
            rl.update_from_headers("route_search", &h, 200);
            rl.update_from_headers("route_fetch", &h, 200);
            h.insert(
                HeaderName::from_static("x-rate-limit-ip-state"),
                HeaderValue::from_static("2:60:0"),
            );
            rl.update_from_headers("route_search", &h, 200);
        }
        let restarted = RateLimiter::load(dir.clone());
        let status = restarted.status("route_fetch");
        assert!(
            status.throttled && status.wait_secs > 50,
            "sibling route must resolve to the restored exhausted policy bucket: {status:?}"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn routes_sharing_a_policy_share_quota() {
        let rl = RateLimiter::new();
        let policy_headers = |state: &'static str| {
            let mut h = HeaderMap::new();
            h.insert(
                HeaderName::from_static("x-rate-limit-policy"),
                HeaderValue::from_static("trade-shared-policy"),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip"),
                HeaderValue::from_static("3:60:60"),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip-state"),
                HeaderValue::from_static(state),
            );
            h
        };
        rl.update_from_headers("route_a", &policy_headers("1:60:0"), 200);
        rl.update_from_headers("route_b", &policy_headers("2:60:0"), 200);
        assert!(!rl.status("route_b").throttled);

        rl.update_from_headers("route_a", &policy_headers("3:60:0"), 200);
        let status = rl.status("route_b");
        assert!(
            status.throttled && status.wait_secs > 50,
            "exhausting the shared policy via route_a must block route_b: {status:?}"
        );

        rl.update_from_headers("route_c", &HeaderMap::new(), 200);
        assert!(!rl.status("route_c").throttled);
    }

    #[test]
    fn absurd_retry_after_and_window_lengths_are_clamped_without_panicking() {
        assert_eq!(
            parse_retry_after("18446744073709551615", SystemTime::now()),
            Some(Duration::from_secs(MAX_SERVER_DURATION_SECS))
        );

        let rl = RateLimiter::new();
        let mut h = HeaderMap::new();
        h.insert(
            HeaderName::from_static("retry-after"),
            HeaderValue::from_static("18446744073709551615"),
        );
        h.insert(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("1:18446744073709551615:18446744073709551615"),
        );
        h.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("1:18446744073709551615:18446744073709551615"),
        );
        rl.update_from_headers("trade2_huge", &h, 429);
        let status = rl.status("trade2_huge");
        assert!(status.throttled);
        assert!(status.wait_secs <= MAX_SERVER_DURATION_SECS);
    }

    #[test]
    fn limit_and_state_pairs_match_by_window_length_not_position() {
        let rules = parse_ggg_rate_limit("5:10:60,15:60:300", "7:60:0,4:10:0");
        assert_eq!(rules.len(), 2);
        let short = rules.iter().find(|r| r.period_secs == 10).unwrap();
        let long = rules.iter().find(|r| r.period_secs == 60).unwrap();
        assert_eq!((short.max_hits, short.current_hits), (5, 4));
        assert_eq!((long.max_hits, long.current_hits), (15, 7));

        let partial = parse_ggg_rate_limit("5:10:60,15:60:300", "4:10:0");
        assert_eq!(partial.len(), 1);
        assert_eq!(partial[0].period_secs, 10);
    }

    #[test]
    fn partial_header_with_only_short_window_keeps_exhausted_long_window() {
        let rl = RateLimiter::new();
        let mut full = HeaderMap::new();
        full.insert(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("5:10:60,15:60:300"),
        );
        full.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("1:10:0,15:60:0"),
        );
        rl.update_from_headers("trade2_partial", &full, 200);
        assert!(rl.status("trade2_partial").throttled);

        let mut partial = HeaderMap::new();
        partial.insert(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("5:10:60"),
        );
        partial.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("1:10:0"),
        );
        rl.update_from_headers("trade2_partial", &partial, 200);
        let status = rl.status("trade2_partial");
        assert!(
            status.throttled && status.wait_secs > 50,
            "10s-only header must not reset the exhausted 60s window: {status:?}"
        );
    }

    #[tokio::test]
    async fn settled_permit_keeps_crash_protection_for_other_in_flight_request() {
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-rl-two-inflight-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let limit_2 = |state: &'static str| {
            let mut h = HeaderMap::new();
            h.insert(
                HeaderName::from_static("x-rate-limit-policy"),
                HeaderValue::from_static("trade-ab-policy"),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip"),
                HeaderValue::from_static("2:60:60"),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip-state"),
                HeaderValue::from_static(state),
            );
            h
        };

        {
            let rl1 = RateLimiter::load(dir.clone());
            rl1.update_from_headers("trade2_ab", &limit_2("0:60:0"), 200);
            let mut a = rl1.acquire("trade2_ab").await;
            a.mark_dispatched();
            let mut b = rl1.acquire("trade2_ab").await;
            b.mark_dispatched();
            // B answers first with 1/2; A is still in flight and may be counted by GGG.
            b.finish_with_headers(&limit_2("1:60:0"), 200);
            // Simulated crash before A's response.
            std::mem::forget(a);
        }

        let rl2 = RateLimiter::load(dir.clone());
        let status = rl2.status("trade2_ab");
        assert!(
            status.throttled && status.wait_secs > 50,
            "B settling must not erase the deadline still required by in-flight A: {status:?}"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn partial_header_after_idle_keeps_long_window_and_counts_new_hits() {
        let rl = RateLimiter::new();
        let mut full = HeaderMap::new();
        full.insert(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("5:1:60,2:2:60"),
        );
        full.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("1:1:0,1:2:0"),
        );
        rl.update_from_headers("trade2_idle", &full, 200);

        // Let both windows go idle.
        tokio::time::sleep(Duration::from_millis(2100)).await;

        let mut short_only = HeaderMap::new();
        short_only.insert(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("5:1:60"),
        );
        short_only.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("1:1:0"),
        );
        for _ in 0..2 {
            let mut p = rl.acquire("trade2_idle").await;
            p.mark_dispatched();
            p.finish_with_headers(&short_only, 200);
        }
        let status = rl.status("trade2_idle");
        assert!(
            status.throttled,
            "two dispatched hits must exhaust the idle-but-known 2/2s window: {status:?}"
        );
    }

    fn ip_limit_headers(state: &'static str) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("5:1:60"),
        );
        h.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static(state),
        );
        h
    }

    #[tokio::test]
    async fn crash_after_dispatching_window_filling_request_keeps_window_exhausted_on_restart() {
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-rl-crash-inflight-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        {
            let rl1 = RateLimiter::load(dir.clone());
            rl1.update_from_headers("trade2_crash", &ip_limit_headers("4:1:0"), 200);
            let mut p = rl1.acquire("trade2_crash").await;
            p.mark_dispatched();
            // Simulated crash: neither headers nor Drop ever run for the 5th request.
            std::mem::forget(p);
        }

        // Use zero unconfirmed-restart pause here to isolate and verify the per-window 5/5
        // in-flight expiry recovery without sleeping 60s; the 60s unconfirmed-restart guard
        // itself is verified in `failed_response_write_retries_on_flush_and_unconfirmed_snapshot_pauses_restart`.
        let rl2 = RateLimiter::load_with_unconfirmed_pause(dir.clone(), Duration::ZERO);
        assert!(
            rl2.status("trade2_crash").throttled,
            "crash with the window-filling request in flight must keep 5/5 exhausted after restart"
        );
        let start = Instant::now();
        let _permit = rl2.acquire("trade2_crash").await;
        assert!(
            start.elapsed() >= Duration::from_millis(800),
            "restarted limiter bypassed in-flight 5/5 window: {:?}",
            start.elapsed()
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn settled_permit_clears_provisional_pre_dispatch_deadline() {
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-rl-provisional-clear-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        {
            let rl1 = RateLimiter::load(dir.clone());
            rl1.update_from_headers("trade2_settle", &ip_limit_headers("4:1:0"), 200);
            let mut p = rl1.acquire("trade2_settle").await;
            p.mark_dispatched();
            // Server reports the window is not exhausted after all.
            p.finish_with_headers(&ip_limit_headers("3:1:0"), 200);
        }

        let rl2 = RateLimiter::load(dir.clone());
        assert!(
            !rl2.status("trade2_settle").throttled,
            "settled permit must remove its provisional deadline"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn persisted_exhausted_deadline_waits_past_earlier_unconfirmed_when_fresh_hits_still_exhaust_quota() {
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-rl-two-expiries-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let make_hdrs = |hits: &'static str| {
            let mut h = HeaderMap::new();
            h.insert(
                HeaderName::from_static("x-rate-limit-ip"),
                HeaderValue::from_static("2:1:60"),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip-state"),
                HeaderValue::from_static(hits),
            );
            h
        };

        {
            let rl1 = RateLimiter::load(dir.clone());
            // t = 0: 1/2 used, then dispatched request times out -> unconfirmed expires at t = 1.0s.
            rl1.update_from_headers("trade2_two", &make_hdrs("1:1:0"), 200);
            {
                let mut p = rl1.acquire("trade2_two").await;
                p.mark_dispatched();
            }

            // t = 650ms: fresh server response arrives with 2/2 (expires at t = 1.65s).
            // Even after the earlier unconfirmed expires at 1.0s, the fresh 2/2 keeps the quota
            // exhausted until 1.65s!
            tokio::time::sleep(Duration::from_millis(650)).await;
            rl1.update_from_headers("trade2_two", &make_hdrs("2:1:0"), 200);
        }

        // Wait until t = 1.15s: past the first unconfirmed expiry (1.0s), BEFORE fresh 2/2 expiry (1.65s).
        tokio::time::sleep(Duration::from_millis(500)).await;

        let rl2 = RateLimiter::load(dir.clone());
        assert!(
            rl2.status("trade2_two").throttled,
            "restart between earlier unconfirmed expiry and fresher 2/2 expiry must remain throttled"
        );
        let start = Instant::now();
        let _permit = rl2.acquire("trade2_two").await;
        assert!(
            start.elapsed() >= Duration::from_millis(300),
            "restarted limiter released quota too early: {:?}",
            start.elapsed()
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn probe_waits_for_exhausted_unaliased_route_without_policy() {
        let rl = RateLimiter::new();
        let mut h = HeaderMap::new();
        h.insert(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("1:1:60"),
        );
        h.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("1:1:0"),
        );
        // No X-Rate-Limit-Policy header -> quota stays on route bucket `trade2_search`.
        rl.update_from_headers("trade2_search", &h, 200);

        let start = Instant::now();
        let _p = rl.acquire("trade2_fetch").await;
        assert!(
            start.elapsed() >= Duration::from_millis(800),
            "unaliased probe bypassed exhausted unaliased route bucket: {:?}",
            start.elapsed()
        );
    }

    #[tokio::test]
    async fn crash_after_fourth_dispatched_request_of_five_leaves_only_one_slot() {
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-rl-crash-4of5-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        // Case 1: Known policy bucket at 3/5; probe dispatches 4th request and process crashes (no Drop).
        {
            let rl1 = RateLimiter::load(dir.clone());
            rl1.update_from_headers(
                "trade2_search",
                &shared_policy_headers("5:60:60", "3:60:0"),
                200,
            );
            let mut probe = rl1.acquire("trade2_fetch").await;
            assert!(probe.mark_dispatched());
            // Simulate hard crash (SIGKILL): permit is never dropped or settled.
            std::mem::forget(probe);
        }

        // Isolate per-window 4/5 usage preservation across restart (the separate 60s global
        // conservative pause on unconfirmed snapshots is tested in
        // `failed_response_write_retries_on_flush_and_unconfirmed_snapshot_pauses_restart`).
        let rl2 = RateLimiter::load_with_unconfirmed_pause(dir.clone(), Duration::ZERO);
        let st_before = rl2.status("trade2_search");
        assert!(
            !st_before.throttled,
            "4/5 should still leave 1 slot free: {st_before:?}"
        );
        assert_eq!(
            st_before.summary, "4/5 (60s)",
            "restarted limiter must account for the dispatched 4th request"
        );

        // Sending the 5th request now consumes the sole remaining slot.
        let mut p5 = rl2.acquire("trade2_search").await;
        assert!(p5.mark_dispatched());
        assert!(
            rl2.status("trade2_search").throttled,
            "after 5th request, window must be exhausted (not still having a 6th slot)"
        );
        std::mem::forget(p5);

        // Restarting again after 5th request crashed must restore full exhaustion (5/5).
        let rl3 = RateLimiter::load_with_unconfirmed_pause(dir.clone(), Duration::ZERO);
        assert!(
            rl3.status("trade2_search").throttled,
            "after 5th dispatched request crashed, restarted limiter must stay throttled"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn mark_dispatched_rechecks_bucket_quota_after_concurrent_response_exhausts_window() {
        let rl = RateLimiter::new();
        let make_hdrs = |hits: &'static str| {
            let mut h = HeaderMap::new();
            h.insert(
                HeaderName::from_static("x-rate-limit-policy"),
                HeaderValue::from_static("trade-search-request-limit"),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip"),
                HeaderValue::from_static("2:1:60"),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip-state"),
                HeaderValue::from_static(hits),
            );
            h
        };

        // Prime bucket with 0/2 used so two concurrent permits can be issued.
        rl.update_from_headers("trade2_search", &make_hdrs("0:1:0"), 200);
        let p1 = rl.acquire("trade2_search").await;
        let mut p2 = rl.acquire("trade2_search").await;

        // Before p2 calls mark_dispatched(), p1 finishes with HTTP 200 reporting 2/2 (e.g. browser
        // used the other slot on the same IP) with NO Retry-After and NO penalty.
        p1.finish_with_headers(&make_hdrs("2:1:0"), 200);

        // p2 must be refused before handing off to HTTP rather than exceeding GGG's 2/2 quota!
        assert!(
            !p2.mark_dispatched(),
            "mark_dispatched must re-check live bucket rules and refuse when quota is exhausted"
        );
        drop(p2);
        assert!(rl.status("trade2_search").throttled);
    }

    #[tokio::test]
    async fn crash_during_first_cold_request_without_rules_restores_conservative_pause() {
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-rl-cold-crash-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        {
            // Completely cold limiter: zero known rules yet.
            let rl1 = RateLimiter::load(dir.clone());
            let mut p1 = rl1.acquire("trade2_cold_first").await;
            assert!(p1.mark_dispatched());
            // Hard crash (SIGKILL): Drop never runs.
            std::mem::forget(p1);
        }

        // Brand-new limiter after restart must restore the conservative pause from the cold marker!
        let rl2 = RateLimiter::load(dir.clone());
        assert!(
            rl2.status("trade2_cold_first").throttled,
            "cold first request in flight across SIGKILL must restore a conservative pause"
        );

        // Once a real response with rules arrives, the cold marker is cleared atomically alongside
        // the received rules (verified by loading a 3rd limiter with a non-exhausted 1/5 window).
        let mut h = HeaderMap::new();
        h.insert(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("5:60:60"),
        );
        h.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("1:60:0"),
        );
        let rl3_dir = std::env::temp_dir().join(format!(
            "poe-overlay-rl-cold-clear-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&rl3_dir);
        fs::create_dir_all(&rl3_dir).unwrap();
        {
            let rl_a = RateLimiter::load(rl3_dir.clone());
            let mut p = rl_a.acquire("trade2_cold_clear").await;
            assert!(p.mark_dispatched());
            p.finish_with_headers(&h, 200);
        }
        let rl_b = RateLimiter::load(rl3_dir.clone());
        assert!(
            !rl_b.status("trade2_cold_clear").throttled,
            "cold_inflight marker must be cleared atomically when first response rules are saved"
        );

        let _ = fs::remove_dir_all(&dir);
        let _ = fs::remove_dir_all(&rl3_dir);
    }

    #[tokio::test]
    async fn policy_switch_rebinds_route_and_shares_last_slot_atomically() {
        let rl = Arc::new(RateLimiter::new());
        let policy_hdrs = |policy: &'static str, limit: &'static str, state: &'static str| {
            let mut h = HeaderMap::new();
            h.insert(
                HeaderName::from_static("x-rate-limit-policy"),
                HeaderValue::from_static(policy),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip"),
                HeaderValue::from_static(limit),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip-state"),
                HeaderValue::from_static(state),
            );
            h
        };

        // Route A starts on policy P, Route B starts on policy Q (2:1:60 with 1/2 used).
        rl.update_from_headers("route_a", &policy_hdrs("policy-p", "5:60:60", "1:60:0"), 200);
        rl.update_from_headers("route_b", &policy_hdrs("policy-q", "2:1:60", "1:1:0"), 200);

        // Route A receives a response switching its policy from P to Q (still 1/2 used on Q).
        let mut pa = rl.acquire("route_a").await;
        assert!(pa.mark_dispatched());
        pa.finish_with_headers(&policy_hdrs("policy-q", "2:1:60", "1:1:0"), 200);

        // Now BOTH route_a and route_b compete for Q's single remaining slot (1/2 -> 2/2).
        // Because route_a rebound to `policy:policy-q`, only ONE may claim the slot while the other waits.
        let rl1 = rl.clone();
        let rl2 = rl.clone();
        let start = Instant::now();
        let (t1, t2) = tokio::join!(
            async move {
                let mut p = rl1.acquire("route_a").await;
                assert!(p.mark_dispatched());
                let elapsed = start.elapsed();
                tokio::time::sleep(Duration::from_millis(120)).await;
                drop(p);
                elapsed
            },
            async move {
                tokio::time::sleep(Duration::from_millis(20)).await;
                let p = rl2.acquire("route_b").await;
                let elapsed = start.elapsed();
                drop(p);
                elapsed
            }
        );

        assert!(t1 < Duration::from_millis(200), "first route elapsed: {t1:?}");
        assert!(
            t2 >= Duration::from_millis(850),
            "route_a and route_b both claimed Q's last slot after policy switch: t2={t2:?}"
        );
    }

    #[tokio::test]
    async fn undispatched_permit_is_reissued_when_route_switches_to_exhausted_policy() {
        let rl = RateLimiter::new();
        let policy_hdrs = |policy: &'static str, limit: &'static str, state: &'static str| {
            let mut h = HeaderMap::new();
            h.insert(
                HeaderName::from_static("x-rate-limit-policy"),
                HeaderValue::from_static(policy),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip"),
                HeaderValue::from_static(limit),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip-state"),
                HeaderValue::from_static(state),
            );
            h
        };

        // Prime route_a on policy-p with plenty of quota (0/5), and policy-q as unexhausted (0/1).
        rl.update_from_headers("route_a", &policy_hdrs("policy-p", "5:60:60", "0:60:0"), 200);
        rl.update_from_headers("route_b", &policy_hdrs("policy-q", "1:10:60", "0:10:0"), 200);

        // Two permits are acquired on route_a while it is still mapped to policy-p.
        let mut p1 = rl.acquire("route_a").await;
        let mut p2 = rl.acquire("route_a").await;
        assert!(p1.mark_dispatched());

        // p1 finishes and GGG switches route_a from policy-p to policy-q with exhausted 1/1 quota.
        p1.finish_with_headers(&policy_hdrs("policy-q", "1:10:60", "1:10:0"), 200);

        // p2 (acquired on stale policy-p) must be refused by mark_dispatched so acquire_dispatch
        // re-acquires against policy-q's live exhausted quota instead of firing into GGG.
        assert!(
            !p2.mark_dispatched(),
            "mark_dispatched must reject undispatched permits whose route switched policy"
        );
        drop(p2);

        // route_a must immediately observe policy-q's exhausted state.
        assert!(
            rl.status("route_a").throttled,
            "route_a must see exhausted policy-q immediately upon policy switch"
        );
    }

    #[tokio::test]
    async fn global_retry_after_is_persisted_atomically_in_origin_snapshot() {
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-rl-atomic-global-429-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let policy_hdrs = |policy: &'static str, limit: &'static str, state: &'static str| {
            let mut h = HeaderMap::new();
            h.insert(
                HeaderName::from_static("x-rate-limit-policy"),
                HeaderValue::from_static(policy),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip"),
                HeaderValue::from_static(limit),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip-state"),
                HeaderValue::from_static(state),
            );
            h
        };

        {
            let rl = RateLimiter::load(dir.clone());
            // Prime two independent routes on two distinct policies.
            rl.update_from_headers("route_a", &policy_hdrs("policy-a", "5:60:60", "1:60:0"), 200);
            rl.update_from_headers("route_b", &policy_hdrs("policy-b", "5:60:60", "1:60:0"), 200);

            // route_a receives HTTP 429 with Retry-After: 15.
            let mut h429 = policy_hdrs("policy-a", "5:60:60", "5:60:0");
            h429.insert(HeaderName::from_static("retry-after"), HeaderValue::from_static("15"));
            let mut p = rl.acquire("route_a").await;
            assert!(p.mark_dispatched());
            p.finish_with_headers(&h429, 429);
        }

        // Verify the persisted file contains `global::retry_after` AND a restarted limiter blocks
        // unrelated `route_b` (with its already-known `policy-b`) immediately after reload.
        let raw = fs::read_to_string(dir.join("ratelimit_deadlines.json")).unwrap();
        let parsed: PersistedDeadlinesFile = serde_json::from_str(&raw).unwrap();
        assert!(
            parsed.deadlines_unix_ms.contains_key("global::retry_after"),
            "global::retry_after must be persisted atomically in the deadlines file"
        );

        let rl_restarted = RateLimiter::load(dir.clone());
        assert!(
            rl_restarted.status("route_b").throttled,
            "unrelated route_b must stay paused across restart after 429 Retry-After on route_a"
        );
        assert!(
            rl_restarted.status("route_b").wait_secs >= 10,
            "expected >=10s global Retry-After wait on route_b, got {}s",
            rl_restarted.status("route_b").wait_secs
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn multiple_rate_limit_header_fields_enforce_stricter_second_window_and_penalty() {
        let rl = RateLimiter::new();
        let mut h = HeaderMap::new();
        // First field has a relaxed window with no penalty; second field has a stricter exhausted
        // window AND an active 60s penalty on HTTP 429 without Retry-After.
        h.append(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("10:10:10"),
        );
        h.append(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("2:60:60"),
        );
        h.append(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("1:10:0"),
        );
        h.append(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("2:60:60"),
        );

        rl.update_from_headers("trade2_search", &h, 429);

        let st = rl.status("trade2_search");
        assert!(st.throttled);
        assert!(
            st.wait_secs >= 55,
            "second X-Rate-Limit-Ip-State 60s penalty must not be ignored in favor of 10s bare 429: got {}s",
            st.wait_secs
        );
        // API-wide global pause must also reflect the 60s penalty from the second header field.
        let other = rl.status("trade2_fetch");
        assert!(
            other.wait_secs >= 55,
            "global backoff must enforce second field's 60s penalty: got {}s",
            other.wait_secs
        );
    }

    #[test]
    fn http_date_retry_after_uses_server_date_header_against_fast_local_clock() {
        let rl = RateLimiter::new();
        let mut h = HeaderMap::new();
        // Server clock is years behind local SystemTime::now(), simulating a fast local clock;
        // Retry-After is 30 seconds after server Date.
        h.insert(
            HeaderName::from_static("date"),
            HeaderValue::from_static("Wed, 01 Jan 2020 00:00:00 GMT"),
        );
        h.insert(
            HeaderName::from_static("retry-after"),
            HeaderValue::from_static("Wed, 01 Jan 2020 00:00:30 GMT"),
        );

        rl.update_from_headers("trade2_search", &h, 429);

        let local = rl.status("trade2_search");
        let other = rl.status("trade2_fetch");
        assert!(
            local.wait_secs >= 28 && local.wait_secs <= 31,
            "local backoff must honor server Date + 30s Retry-After despite fast local clock: got {}s",
            local.wait_secs
        );
        assert!(
            other.wait_secs >= 28 && other.wait_secs <= 31,
            "global backoff must use identical server Date + 30s calculation: got {}s",
            other.wait_secs
        );
    }

    #[tokio::test]
    async fn cold_inflight_crash_protection_survives_past_two_seconds_until_http_timeout() {
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-rl-cold-timeout-window-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        {
            let rl1 = RateLimiter::load(dir.clone());
            // Default HTTP timeout is 10s (+2s safety margin = 12s).
            let mut p1 = rl1.acquire("trade2_cold_long").await;
            assert!(p1.mark_dispatched());
            std::mem::forget(p1);
        }

        // Wait past the old 2-second cold marker while still well inside the 10s HTTP timeout.
        tokio::time::sleep(Duration::from_millis(2200)).await;

        let rl2 = RateLimiter::load(dir.clone());
        let st = rl2.status("trade2_cold_long");
        assert!(
            st.throttled && st.wait_secs >= 7,
            "cold_inflight crash protection must remain active past 2s until HTTP timeout elapses: got {:?}",
            st
        );

        // Custom longer HTTP timeout must extend the persisted cold marker proportionally.
        let dir2 = std::env::temp_dir().join(format!(
            "poe-overlay-rl-cold-custom-timeout-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir2);
        fs::create_dir_all(&dir2).unwrap();
        {
            let rl_custom = RateLimiter::load(dir2.clone());
            rl_custom.set_http_timeout(Duration::from_secs(20));
            let mut p = rl_custom.acquire("trade2_cold_custom").await;
            assert!(p.mark_dispatched());
            std::mem::forget(p);
        }
        let rl_custom_restarted = RateLimiter::load(dir2.clone());
        assert!(
            rl_custom_restarted.status("trade2_cold_custom").wait_secs >= 20,
            "custom 20s HTTP timeout must persist >=20s cold_inflight pause"
        );

        let _ = fs::remove_dir_all(&dir);
        let _ = fs::remove_dir_all(&dir2);
    }

    #[tokio::test]
    async fn policy_switch_with_undispatched_permit_does_not_consume_last_slot_on_new_policy() {
        let rl = RateLimiter::new();
        let policy_hdrs = |policy: &'static str, limit: &'static str, state: &'static str| {
            let mut h = HeaderMap::new();
            h.insert(
                HeaderName::from_static("x-rate-limit-policy"),
                HeaderValue::from_static(policy),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip"),
                HeaderValue::from_static(limit),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip-state"),
                HeaderValue::from_static(state),
            );
            h
        };

        // route_a starts on policy-p (0/5); policy-q has 1/2 used (1 free slot left for 10s).
        rl.update_from_headers("route_a", &policy_hdrs("policy-p", "5:60:60", "0:60:0"), 200);
        rl.update_from_headers("route_b", &policy_hdrs("policy-q", "2:10:60", "1:10:0"), 200);

        // Acquire p1 (dispatched) and p2 (NOT dispatched yet) on route_a while on policy-p.
        let mut p1 = rl.acquire("route_a").await;
        let mut p2 = rl.acquire("route_a").await;
        assert!(p1.mark_dispatched());

        // p1 finishes and switches route_a from policy-p to policy-q (still 1/2 used on Q).
        p1.finish_with_headers(&policy_hdrs("policy-q", "2:10:60", "1:10:0"), 200);

        // Undispatched p2 is rejected because route_a switched policy, and drops without hitting GGG.
        assert!(!p2.mark_dispatched());
        drop(p2);

        // The undispatched p2 must NOT have consumed policy-q's last free slot (1/2 -> 2/2):
        // re-acquiring on route_a must succeed immediately!
        let reacquired = tokio::time::timeout(
            Duration::from_millis(200),
            rl.acquire_dispatch("route_a", &RequestCancel::never()),
        )
        .await
        .expect("undispatched permit from old policy must not falsely block last free slot on new policy")
        .expect("persistence ok")
        .expect("not cancelled");
        drop(reacquired);
    }

    #[tokio::test]
    async fn crashed_inflight_request_on_known_window_survives_past_local_period_after_restart() {
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-rl-known-inflight-timeout-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let mut h = HeaderMap::new();
        h.insert(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("1:1:60"),
        );
        h.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("0:1:0"),
        );

        {
            let rl1 = RateLimiter::load(dir.clone());
            rl1.set_http_timeout(Duration::from_secs(4));
            rl1.update_from_headers("trade2_known_short", &h, 200);

            // Dispatch a request that fills the 1-second window and crash before any response.
            let mut p = rl1.acquire("trade2_known_short").await;
            assert!(p.mark_dispatched());
            std::mem::forget(p);
        }

        // Wait PAST the local 1-second window (`period_secs = 1`), while still well within the
        // `http_timeout (4s) + period (1s)` conservative server-side window.
        tokio::time::sleep(Duration::from_millis(1300)).await;

        let rl2 = RateLimiter::load(dir.clone());
        let st = rl2.status("trade2_known_short");
        assert!(
            st.throttled && st.wait_secs >= 2,
            "persisted in-flight request must remain active past local 1s period until http_timeout + period elapses: got {:?}",
            st
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn partial_limit_header_still_applies_confirmed_state_for_known_omitted_window() {
        let rl = RateLimiter::new();
        let mut init = HeaderMap::new();
        init.insert(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("5:10:60,15:60:300"),
        );
        init.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("1:10:0,1:60:0"),
        );
        rl.update_from_headers("trade2_search", &init, 200);

        // Server omits the 60s limit definition from X-Rate-Limit-Ip, but X-Rate-Limit-Ip-State
        // confirms 15/15 on the already-known 60s window!
        let mut partial = HeaderMap::new();
        partial.insert(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("5:10:60"),
        );
        partial.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("2:10:0,15:60:0"),
        );
        rl.update_from_headers("trade2_search", &partial, 200);

        let st = rl.status("trade2_search");
        assert!(
            st.throttled && st.wait_secs >= 55,
            "confirmed 15/15 state for omitted 60s window must throttle immediately: got {:?}",
            st
        );
    }

    #[tokio::test]
    async fn tighter_limit_without_state_applies_immediately_and_preserves_usage() {
        let rl = RateLimiter::new();
        let mut init = HeaderMap::new();
        init.insert(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("5:10:60,15:60:300"),
        );
        init.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("1:10:0,1:60:0"),
        );
        rl.update_from_headers("trade2_search", &init, 200);

        // Next dispatched request receives a tightened 10s limit (5 -> 2) in X-Rate-Limit-Ip,
        // while X-Rate-Limit-Ip-State omits the 10s window (only reporting the 60s window).
        // Prior 1 hit + this dispatched request (1 unconfirmed hit) = 2/2 -> must throttle now!
        let mut p = rl.acquire("trade2_search").await;
        assert!(p.mark_dispatched());
        let mut tightened = HeaderMap::new();
        tightened.insert(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("2:10:60,15:60:300"),
        );
        tightened.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("2:60:0"),
        );
        p.finish_with_headers(&tightened, 200);

        let st = rl.status("trade2_search");
        assert!(
            st.throttled && st.wait_secs >= 8,
            "tightened 2:10 limit without 10s State must apply immediately with preserved + dispatched hits: got {:?}",
            st
        );
    }

    #[tokio::test]
    async fn migrated_in_flight_permit_holds_new_policy_slot_past_window_and_on_timeout_and_crash() {
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-rl-migrate-inflight-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let policy_hdrs = |policy: &'static str, limit: &'static str, state: &'static str| {
            let mut h = HeaderMap::new();
            h.insert(
                HeaderName::from_static("x-rate-limit-policy"),
                HeaderValue::from_static(policy),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip"),
                HeaderValue::from_static(limit),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip-state"),
                HeaderValue::from_static(state),
            );
            h
        };

        let rl = RateLimiter::load(dir.clone());
        rl.set_http_timeout(Duration::from_secs(4));
        // Prime route_a on policy-p (0/5).
        rl.update_from_headers("route_a", &policy_hdrs("policy-p", "5:60:60", "0:60:0"), 200);

        // Two requests on route_a are both dispatched against policy-p.
        let mut p1 = rl.acquire("route_a").await;
        let mut p2 = rl.acquire("route_a").await;
        assert!(p1.mark_dispatched());
        assert!(p2.mark_dispatched());

        // p1 finishes and switches route_a from policy-p to policy-q (1:1:60, 0/1 server hits).
        // Because p2 is STILL in flight on the wire, p2's reservation must migrate to policy-q!
        p1.finish_with_headers(&policy_hdrs("policy-q", "1:1:60", "0:1:0"), 200);

        // Even after sleeping LONGER than policy-q's 1-second window while p2 is still in flight,
        // policy-q must stay throttled AND a restarted limiter must also restore the in-flight pause!
        tokio::time::sleep(Duration::from_millis(1200)).await;
        assert!(
            rl.status("route_a").throttled,
            "migrated in-flight permit p2 must still hold policy-q's slot past the 1s window"
        );
        let rl_restarted = RateLimiter::load(dir.clone());
        assert!(
            rl_restarted.status("route_a").throttled,
            "persisted migrated in-flight permit must keep policy-q throttled across restart"
        );

        // Now p2 times out (Drop without headers): timeout hit must be recorded against policy-q
        // (NOT old policy-p), keeping route_a throttled for another window!
        drop(p2);
        assert!(
            rl.status("route_a").throttled,
            "timeout Drop of migrated permit must charge policy-q"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn first_policy_response_without_state_is_counted_once() {
        let rl = RateLimiter::new();
        let mut p = rl.acquire("route_first_policy").await;
        assert!(p.mark_dispatched());

        // First response reveals a new policy with limit 2:60:60, omitting X-Rate-Limit-Ip-State.
        let mut h = HeaderMap::new();
        h.insert(
            HeaderName::from_static("x-rate-limit-policy"),
            HeaderValue::from_static("policy-first-nostate"),
        );
        h.insert(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("2:60:60"),
        );
        p.finish_with_headers(&h, 200);

        // Must be 1/2 (NOT double-counted as 2/2): a second permit must still be available now!
        let st = rl.status("route_first_policy");
        assert!(
            !st.throttled,
            "first policy response without State must count once (1/2), not twice (2/2): got {:?}",
            st
        );
        let p2 = tokio::time::timeout(
            Duration::from_millis(200),
            rl.acquire("route_first_policy"),
        )
        .await
        .expect("second slot of 2:60 limit should be immediately available");
        drop(p2);
    }

    #[tokio::test]
    async fn acquire_dispatch_refuses_request_when_quota_persistence_fails() {
        // Point `RateLimiter::load` at a path where the parent is a regular file so atomic
        // snapshot creation fails deterministically (simulating ENOSPC / read-only filesystem).
        let blocking_file = std::env::temp_dir().join(format!(
            "poe-overlay-rl-persist-fail-file-{}",
            std::process::id()
        ));
        let _ = fs::remove_file(&blocking_file);
        fs::write(&blocking_file, b"not a directory").unwrap();

        let rl = RateLimiter::load_with_unconfirmed_pause(blocking_file.clone(), Duration::ZERO);
        let res = rl
            .acquire_dispatch("trade2_search", &RequestCancel::never())
            .await;
        assert!(
            res.is_err(),
            "acquire_dispatch must return Err and refuse dispatch when ratelimit_deadlines.json cannot be saved"
        );
        // The rejected reservation must NOT leak in_flight / dispatched_in_flight.
        assert!(!rl.status("trade2_search").throttled);

        let _ = fs::remove_file(&blocking_file);
    }

    #[tokio::test]
    async fn per_permit_http_timeout_is_not_shortened_by_shared_limiter_reload() {
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-rl-per-permit-timeout-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let mut h = HeaderMap::new();
        h.insert(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("1:1:60"),
        );
        h.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("0:1:0"),
        );

        {
            let rl = RateLimiter::load(dir.clone());
            rl.update_from_headers("trade2_search", &h, 200);
            // Simulate a reload shortening the default timeout to 1s while an older PricingEngine
            // still dispatches with its own 15s HTTP client timeout.
            rl.set_http_timeout(Duration::from_secs(1));
            let p = rl
                .acquire_dispatch_with_timeout(
                    "trade2_search",
                    Duration::from_secs(15),
                    &RequestCancel::never(),
                )
                .await
                .unwrap()
                .unwrap();
            std::mem::forget(p);
        }

        let rl_restarted = RateLimiter::load(dir.clone());
        let st = rl_restarted.status("trade2_search");
        assert!(
            st.throttled && st.wait_secs >= 14,
            "persisted deadline must honor the old client's 15s timeout despite 1s default: got {:?}",
            st
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn duplicate_period_limit_fields_merge_to_strictest_across_headerless_response() {
        let rl = RateLimiter::new();
        let mut h = HeaderMap::new();
        // Repeated X-Rate-Limit-Ip fields define 5:60:60 AND stricter 2:60:60 for the same 60s
        // window with shared State 1:60:0.
        h.append(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("5:60:60"),
        );
        h.append(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("2:60:60"),
        );
        h.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("1:60:0"),
        );
        rl.update_from_headers("trade2_search", &h, 200);

        // Next dispatched request receives a headerless HTTP 503: the stricter 2:60 limit must
        // survive and become exhausted (1 + 1 = 2/2), blocking a third request!
        let mut p = rl.acquire("trade2_search").await;
        assert!(p.mark_dispatched());
        p.finish_with_headers(&HeaderMap::new(), 503);

        let st = rl.status("trade2_search");
        assert!(
            st.throttled && st.wait_secs >= 55,
            "headerless response must keep strictest merged 2:60 limit (2/2 exhausted), not revert to 5:60: got {:?}",
            st
        );
    }

    #[tokio::test]
    async fn stale_out_of_order_response_cannot_revert_policy_switch() {
        let rl = RateLimiter::new();
        let policy_hdrs = |policy: &'static str, limit: &'static str, state: &'static str| {
            let mut h = HeaderMap::new();
            h.insert(
                HeaderName::from_static("x-rate-limit-policy"),
                HeaderValue::from_static(policy),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip"),
                HeaderValue::from_static(limit),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip-state"),
                HeaderValue::from_static(state),
            );
            h
        };

        // Prime route_a on policy-p (0/5).
        rl.update_from_headers("route_a", &policy_hdrs("policy-p", "5:60:60", "0:60:0"), 200);

        // Both p1 and p2 are dispatched while route_a is bound to policy-p (gen 1).
        let mut p1 = rl.acquire("route_a").await;
        let mut p2 = rl.acquire("route_a").await;
        assert!(p1.mark_dispatched());
        assert!(p2.mark_dispatched());

        // p1 finishes first and switches route_a -> policy-q with exhausted 1/1 (10s).
        p1.finish_with_headers(&policy_hdrs("policy-q", "1:10:60", "1:10:0"), 200);
        assert!(rl.status("route_a").throttled);

        // p2's stale, out-of-order response arrives later still reporting policy-p (2/5).
        // It must NOT revert route_a back to policy-p or unblock policy-q!
        p2.finish_with_headers(&policy_hdrs("policy-p", "5:60:60", "2:60:0"), 200);

        assert_eq!(rl.registry.key_for_route("route_a"), "policy:policy-q");
        let st = rl.status("route_a");
        assert!(
            st.throttled && st.wait_secs >= 8,
            "stale response with old policy-p must not revert route_a away from exhausted policy-q: got {:?}",
            st
        );
    }

    #[tokio::test]
    async fn stale_out_of_order_response_cannot_relax_stricter_window_limit() {
        let rl = RateLimiter::new();
        let hdrs = |limit: &'static str, state: &'static str| {
            let mut h = HeaderMap::new();
            h.insert(
                HeaderName::from_static("x-rate-limit-policy"),
                HeaderValue::from_static("trade-search"),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip"),
                HeaderValue::from_static(limit),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip-state"),
                HeaderValue::from_static(state),
            );
            h
        };

        // Prime trade2_search at 5:60:60 with 0/5 used.
        rl.update_from_headers("trade2_search", &hdrs("5:60:60", "0:60:0"), 200);

        // Dispatch p1 and p2 concurrently while the limit is still 5:60:60.
        let mut p1 = rl.acquire("trade2_search").await;
        let mut p2 = rl.acquire("trade2_search").await;
        assert!(p1.mark_dispatched());
        assert!(p2.mark_dispatched());

        // p1 finishes first: GGG tightened the 60s window from 5 -> 2 and it is now exhausted (2/2).
        p1.finish_with_headers(&hdrs("2:60:60", "2:60:0"), 200);
        let st1 = rl.status("trade2_search");
        assert!(
            st1.throttled && st1.wait_secs >= 55,
            "tightened 2/2 window must throttle immediately: got {:?}",
            st1
        );

        // p2's stale, out-of-order response arrives later still carrying the older 5:60:60 limit.
        // It must NOT relax max_hits back to 5 or unblock the bucket!
        p2.finish_with_headers(&hdrs("5:60:60", "1:60:0"), 200);
        let st2 = rl.status("trade2_search");
        assert!(
            st2.throttled && st2.wait_secs >= 55,
            "stale response carrying old 5:60:60 must not relax active 2:60:60 limit: got {:?}",
            st2
        );

        // Conversely, a brand-new response dispatched AFTER the tightening (on a non-exhausted
        // bucket) CAN legitimately relax a limit.
        let mut h_fetch = hdrs("5:60:60", "0:60:0");
        h_fetch.insert(
            HeaderName::from_static("x-rate-limit-policy"),
            HeaderValue::from_static("trade-fetch"),
        );
        rl.update_from_headers("trade2_fetch", &h_fetch, 200);
        let mut p3 = rl.acquire("trade2_fetch").await;
        assert!(p3.mark_dispatched());
        let mut h_tight = hdrs("3:60:60", "1:60:0");
        h_tight.insert(
            HeaderName::from_static("x-rate-limit-policy"),
            HeaderValue::from_static("trade-fetch"),
        );
        p3.finish_with_headers(&h_tight, 200);
        let mut p4 = rl.acquire("trade2_fetch").await;
        assert!(p4.mark_dispatched());
        let mut h_relax = hdrs("6:60:60", "2:60:0");
        h_relax.insert(
            HeaderName::from_static("x-rate-limit-policy"),
            HeaderValue::from_static("trade-fetch"),
        );
        p4.finish_with_headers(&h_relax, 200);
        assert_eq!(rl.status("trade2_fetch").summary, "2/6 (60s)");
    }

    #[tokio::test]
    async fn uncommitted_dispatch_preserves_custom_timeout_and_is_not_migrated() {
        let rl = RateLimiter::new();
        let policy_hdrs = |policy: &'static str, limit: &'static str, state: &'static str| {
            let mut h = HeaderMap::new();
            h.insert(
                HeaderName::from_static("x-rate-limit-policy"),
                HeaderValue::from_static(policy),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip"),
                HeaderValue::from_static(limit),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip-state"),
                HeaderValue::from_static(state),
            );
            h
        };
        rl.update_from_headers("route_a", &policy_hdrs("policy-p", "5:60:60", "0:60:0"), 200);

        let p = rl
            .acquire_cancellable_with_timeout(
                "route_a",
                Duration::from_secs(30),
                &RequestCancel::never(),
            )
            .await
            .unwrap();
        let (key, bucket) = p.current_bucket();
        {
            let mut st = bucket.state.lock().unwrap();
            st.dispatched_in_flight += 1;
            st.active_dispatched.insert(
                p.id,
                ActiveDispatched {
                    route: p.route.clone(),
                    http_timeout: p.http_timeout,
                    live: p.live.clone(),
                    committed: false,
                },
            );
            // Concurrent snapshot between lock 1 and lock 2 sees the real 30s timeout, never 10s.
            assert_eq!(
                st.pending_dispatched_timeouts(None),
                vec![Duration::from_secs(30)]
            );
        }

        // A policy switch while `p` is uncommitted must NOT add `policy-q` to `p`.
        rl.update_from_headers("route_a", &policy_hdrs("policy-q", "5:60:60", "1:60:0"), 200);
        assert_eq!(p.current_keys(), vec![key]);
        {
            let mut st = bucket.state.lock().unwrap();
            assert!(st.active_dispatched.contains_key(&p.id));
            // Clean up simulated uncommitted state before dropping `p`.
            st.dispatched_in_flight = st.dispatched_in_flight.saturating_sub(1);
            st.active_dispatched.remove(&p.id);
        }
    }

    #[tokio::test]
    async fn policy_switch_keeps_in_flight_permit_accounted_on_both_old_and_new_policy() {
        let rl = RateLimiter::new();
        let policy_hdrs = |policy: &'static str, limit: &'static str, state: &'static str| {
            let mut h = HeaderMap::new();
            h.insert(
                HeaderName::from_static("x-rate-limit-policy"),
                HeaderValue::from_static(policy),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip"),
                HeaderValue::from_static(limit),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip-state"),
                HeaderValue::from_static(state),
            );
            h
        };

        // route_a and route_b both start on policy-p with 1/3 used so two permits can dispatch.
        rl.update_from_headers("route_a", &policy_hdrs("policy-p", "3:60:60", "1:60:0"), 200);
        rl.update_from_headers("route_b", &policy_hdrs("policy-p", "3:60:60", "1:60:0"), 200);

        let mut p1 = rl.acquire("route_a").await;
        let mut p2 = rl.acquire("route_a").await;
        assert!(p1.mark_dispatched());
        assert!(p2.mark_dispatched());

        // Suppose GGG also reports 2/3 on policy-p (e.g. from route_b or earlier hit), and p1
        // switches route_a -> policy-q (2:60:60, 1/2).
        rl.update_from_headers("route_b", &policy_hdrs("policy-p", "3:60:60", "2:60:0"), 200);
        p1.finish_with_headers(&policy_hdrs("policy-q", "2:60:60", "1:60:0"), 200);

        // While p2 is still in flight, it MUST be accounted in BOTH policy-p (2 + 1 = 3/3) AND
        // policy-q (1 + 1 = 2/2) so neither route_b nor route_a can exceed quota!
        assert!(
            rl.status("route_b").throttled,
            "route_b on policy-p must stay blocked while p2 (dispatched on policy-p) is in flight: {:?}",
            rl.status("route_b")
        );
        assert!(
            rl.status("route_a").throttled,
            "route_a on policy-q must stay blocked while p2 may land on policy-q: {:?}",
            rl.status("route_a")
        );

        // p2 arrives late reporting policy-p (3/3): policy-p stays throttled, while policy-q
        // releases p2's speculative slot (drops from 2/2 to 1/2) and unblocks!
        p2.finish_with_headers(&policy_hdrs("policy-p", "3:60:60", "3:60:0"), 200);
        assert!(rl.status("route_b").throttled);
        assert!(
            !rl.status("route_a").throttled,
            "once p2 settles on policy-p, policy-q (1/2) should unblock: {:?}",
            rl.status("route_a")
        );
    }

    #[tokio::test]
    async fn policy_switch_timeout_drop_persists_unconfirmed_hit_on_both_policies() {
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-rl-dual-drop-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let policy_hdrs = |policy: &'static str, limit: &'static str, state: &'static str| {
            let mut h = HeaderMap::new();
            h.insert(
                HeaderName::from_static("x-rate-limit-policy"),
                HeaderValue::from_static(policy),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip"),
                HeaderValue::from_static(limit),
            );
            h.insert(
                HeaderName::from_static("x-rate-limit-ip-state"),
                HeaderValue::from_static(state),
            );
            h
        };

        {
            let rl = RateLimiter::load(dir.clone());
            rl.update_from_headers("route_a", &policy_hdrs("policy-p", "3:60:60", "1:60:0"), 200);
            rl.update_from_headers("route_b", &policy_hdrs("policy-p", "3:60:60", "1:60:0"), 200);

            let mut p1 = rl.acquire("route_a").await;
            let mut p2 = rl.acquire("route_a").await;
            assert!(p1.mark_dispatched());
            assert!(p2.mark_dispatched());

            // route_b sees 2/3 on policy-p; p1 switches route_a -> policy-q (2:60:60, 1/2).
            rl.update_from_headers("route_b", &policy_hdrs("policy-p", "3:60:60", "2:60:0"), 200);
            p1.finish_with_headers(&policy_hdrs("policy-q", "2:60:60", "1:60:0"), 200);

            // p2 times out without headers: Drop MUST charge an unconfirmed hit on BOTH policy-p
            // (2 + 1 = 3/3) AND policy-q (1 + 1 = 2/2) and persist both atomically to disk.
            drop(p2);

            assert!(rl.status("route_b").throttled);
            assert!(rl.status("route_a").throttled);
        }

        // Reload after restart: BOTH policy-p and policy-q must remain throttled from disk!
        let reloaded = RateLimiter::load(dir.clone());
        let st_p = reloaded.status("route_b");
        let st_q = reloaded.status("route_a");
        assert!(
            st_p.throttled && st_p.wait_secs >= 55,
            "policy-p must persist unconfirmed timeout hit across restart: got {:?}",
            st_p
        );
        assert!(
            st_q.throttled && st_q.wait_secs >= 55,
            "policy-q must persist unconfirmed timeout hit across restart: got {:?}",
            st_q
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn sealed_rate_limiter_refuses_further_disk_writes_after_shutdown_pause() {
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-rl-seal-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let rl_old = RateLimiter::load(dir.clone());
        let mut permit = rl_old.acquire("trade2_search").await;
        assert!(permit.mark_dispatched());

        // Shutdown drain gave up: persist shutdown pause, then seal persistence BEFORE releasing lock.
        rl_old.begin_shutdown();
        rl_old.persist_unanswered_pause(Duration::from_secs(60));
        rl_old.seal_persistence();

        // Successor daemon starts and records a longer 120s Retry-After on disk.
        let rl_new = RateLimiter::load(dir.clone());
        let mut h_120 = HeaderMap::new();
        h_120.insert(
            HeaderName::from_static("retry-after"),
            HeaderValue::from_static("120"),
        );
        rl_new.update_from_headers("trade2_search", &h_120, 429);

        // Lingering old task finishes with an old HTTP 200: must NOT overwrite the successor's 120s file!
        let mut h_200 = HeaderMap::new();
        h_200.insert(
            HeaderName::from_static("x-rate-limit-policy"),
            HeaderValue::from_static("trade-search"),
        );
        h_200.insert(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("5:60:60"),
        );
        h_200.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("1:60:0"),
        );
        permit.finish_with_headers(&h_200, 200);

        // Reloading from disk must still preserve the successor's 120s Retry-After!
        let reloaded = RateLimiter::load(dir.clone());
        let st = reloaded.status("trade2_search");
        assert!(
            st.throttled && st.wait_secs >= 115,
            "sealed old limiter must not overwrite successor's 120s Retry-After: got {:?}",
            st
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn failed_response_write_retries_on_flush_and_unconfirmed_snapshot_pauses_restart() {
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-rl-dirty-retry-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let rl = RateLimiter::load(dir.clone());
        let mut p = rl.acquire("trade2_search").await;
        assert!(p.mark_dispatched());

        // Make cache_dir read-only between dispatch and 429 response (simulating disk full/EACCES).
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o500)).unwrap();
        let mut h429 = HeaderMap::new();
        h429.insert(
            HeaderName::from_static("retry-after"),
            HeaderValue::from_static("120"),
        );
        p.finish_with_headers(&h429, 429);

        // Even BEFORE disk recovers, the on-disk snapshot still carries `unconfirmed_inflight_since_unix_ms`,
        // so a restarted daemon enforces a conservative >= 55s pause instead of resuming early!
        let restarted_before_flush = RateLimiter::load(dir.clone());
        let st_unconfirmed = restarted_before_flush.status("trade2_search");
        assert!(
            st_unconfirmed.throttled && st_unconfirmed.wait_secs >= 55,
            "unconfirmed pre-dispatch snapshot after failed 429 write must enforce conservative restart pause: got {:?}",
            st_unconfirmed
        );

        // Once disk becomes writable again, `flush_dirty()` / `seal_persistence()` retries the
        // failed 429 write and persists the full 120s Retry-After!
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
        rl.flush_dirty().expect("dirty retry should succeed once dir is writable");
        let restarted_after_flush = RateLimiter::load(dir.clone());
        let st_flushed = restarted_after_flush.status("trade2_search");
        assert!(
            st_flushed.throttled && st_flushed.wait_secs >= 115,
            "retried 429 snapshot must persist full 120s Retry-After: got {:?}",
            st_flushed
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn alias_route_by_partial_response_preserves_stricter_route_limit() {
        let rl = RateLimiter::new();
        // Prime shared policy bucket with an older, looser 5:60:60 limit (0/5).
        let mut h_policy = HeaderMap::new();
        h_policy.insert(
            HeaderName::from_static("x-rate-limit-policy"),
            HeaderValue::from_static("shared-policy"),
        );
        h_policy.insert(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("5:60:60"),
        );
        h_policy.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("0:60:0"),
        );
        rl.update_from_headers("route_b", &h_policy, 200);

        // Unaliased `route_a` learns a stricter 2:60:60 limit (1/2) WITHOUT a policy header yet.
        let mut h_route = HeaderMap::new();
        h_route.insert(
            HeaderName::from_static("x-rate-limit-ip"),
            HeaderValue::from_static("2:60:60"),
        );
        h_route.insert(
            HeaderName::from_static("x-rate-limit-ip-state"),
            HeaderValue::from_static("1:60:0"),
        );
        rl.update_from_headers("route_a", &h_route, 200);

        // Next dispatched probe on `route_a` returns a partial response carrying ONLY
        // `X-Rate-Limit-Policy: shared-policy` (omitting `X-Rate-Limit-Ip` / State).
        let mut p = rl.acquire("route_a").await;
        assert!(p.mark_dispatched());
        let mut h_partial = HeaderMap::new();
        h_partial.insert(
            HeaderName::from_static("x-rate-limit-policy"),
            HeaderValue::from_static("shared-policy"),
        );
        p.finish_with_headers(&h_partial, 200);

        // `route_a` is now aliased to `shared-policy` AND the stricter 2:60 limit must be
        // preserved (1 observed + 1 unconfirmed from the partial response = 2/2 exhausted!).
        assert_eq!(rl.registry.key_for_route("route_a"), "policy:shared-policy");
        let st = rl.status("route_a");
        assert!(
            st.throttled && st.wait_secs >= 55,
            "aliasing by partial response must preserve stricter 2:60 route limit (2/2 exhausted): got {:?}",
            st
        );
    }

    #[tokio::test]
    async fn mark_dispatched_cancellable_rolls_back_when_cancelled() {
        let rl = RateLimiter::new();
        let (tx, rx) = watch::channel(1u64);
        let cancel = RequestCancel::new(1, rx);
        let mut permit = rl.acquire_cancellable("trade2_search", &cancel).await.unwrap();

        // Trigger cancellation (e.g. `ipc reload` changed/removed POESESSID) before commit.
        tx.send(2).unwrap();
        assert!(matches!(
            permit.mark_dispatched_cancellable(&cancel),
            DispatchStatus::Cancelled
        ));
        // Dropping an undispatched cancelled permit must not consume quota or pause the bucket.
        drop(permit);
        assert!(!rl.status("trade2_search").throttled);
    }

    #[test]
    fn corrupt_or_unreadable_ratelimits_file_enforces_conservative_startup_pause() {
        let dir = std::env::temp_dir().join(format!(
            "poe-overlay-corrupt-rl-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        // 1. Clean first start (no file yet): starts unthrottled.
        let clean = RateLimiter::load(dir.clone());
        assert!(
            !clean.status("trade2_search").throttled,
            "missing deadlines file on first run must not throttle"
        );

        // 2. Corrupt/truncated JSON on disk (e.g. power loss): must enforce conservative pause.
        let file_path = dir.join("ratelimit_deadlines.json");
        fs::write(&file_path, "{corrupt json").unwrap();
        let after_corrupt = RateLimiter::load(dir.clone());
        let st = after_corrupt.status("trade2_search");
        assert!(
            st.throttled && st.wait_secs >= 55,
            "corrupt ratelimit_deadlines.json must enforce conservative startup pause: got {:?}",
            st
        );

        // 3. Unreadable existing path (e.g. directory / I/O error): must also pause conservatively.
        fs::remove_file(&file_path).unwrap();
        fs::create_dir(&file_path).unwrap();
        let after_unreadable = RateLimiter::load(dir.clone());
        let st2 = after_unreadable.status("trade2_search");
        assert!(
            st2.throttled && st2.wait_secs >= 55,
            "unreadable ratelimit_deadlines.json must enforce conservative startup pause: got {:?}",
            st2
        );

        let _ = fs::remove_dir_all(&dir);
    }
}
