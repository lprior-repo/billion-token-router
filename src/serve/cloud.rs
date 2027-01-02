use super::{Hub, Shell, Upstream};
use ai_deals_core::{
    core::pacing::{Decision, Pacing, Signal},
    domain::{Millis, RequestId, Venue},
};
use axum::{
    Json,
    extract::State,
    http::{StatusCode, header},
    response::Response,
};
use backon::{BackoffBuilder, ExponentialBackoff, ExponentialBuilder};
use prometheus_client::{
    encoding::EncodeLabelSet,
    metrics::{
        counter::{ConstCounter, Counter},
        family::Family,
        gauge::{ConstGauge, Gauge},
    },
    registry::Registry,
};
use serde::Serialize;
use std::fmt::Write as _;
use std::sync::atomic::AtomicU64;
use std::time::Duration;
use tokio::{sync::Notify, time::Instant};

const MAX_STARTS_PER_SECOND: f64 = 1000.0;

pub(super) enum LimitKind {
    Requests,
    Tokens,
    Concurrency,
}

pub(super) fn limit_kind(detail: &[u8]) -> Option<LimitKind> {
    let value: serde_json::Value = serde_json::from_slice(detail).ok()?;
    let error = value.get("error")?;
    ["code", "type"]
        .into_iter()
        .find_map(|key| match error.get(key)?.as_str()? {
            "requests_per_minute_exceeded" | "request_rate_limit_exceeded" => {
                Some(LimitKind::Requests)
            }
            "tokens_per_minute_exceeded" | "token_rate_limit_exceeded" => Some(LimitKind::Tokens),
            "concurrency_limit_exceeded" | "too_many_concurrent_requests" => {
                Some(LimitKind::Concurrency)
            }
            _ => None,
        })
}

pub(super) struct Feedback {
    epoch: Instant,
    policy: Pacing,
    starts_per_second: f64,
    rate: f64,
    successes: u8,
    healthy: u8,
    limits: [u64; 3],
    burst: f64,
    tokens: f64,
    refilled: Instant,
    backoff: Option<ExponentialBackoff>,
}

impl Feedback {
    pub(super) fn new(limits: &super::Limits) -> Self {
        let epoch = Instant::now();
        let burst = f64::from(limits.pacing_burst);
        Self {
            epoch,
            policy: Pacing::default(),
            starts_per_second: limits.starts_per_second,
            rate: limits.starts_per_second,
            successes: 0,
            healthy: 0,
            limits: [0; 3],
            burst,
            tokens: burst,
            refilled: epoch,
            backoff: None,
        }
    }

    fn refill(&mut self) {
        let now = Instant::now();
        self.tokens =
            (self.tokens + (now - self.refilled).as_secs_f64() * self.rate).min(self.burst);
        self.refilled = now;
    }

    fn wait_for_tokens(&self, tokens: f64) -> Duration {
        let refill = Duration::from_secs_f64(((1.0 - tokens) / self.rate).max(0.0));
        self.wait().max(refill)
    }

    fn permit_wait(&mut self) -> Duration {
        self.refill();
        self.wait_for_tokens(self.tokens)
    }

    fn pacing_available(&self) -> bool {
        let now = Instant::now();
        let tokens =
            (self.tokens + (now - self.refilled).as_secs_f64() * self.rate).min(self.burst);
        self.wait_for_tokens(tokens).is_zero()
    }
}

fn ceil_ms(duration: Duration) -> u64 {
    duration
        .as_nanos()
        .div_ceil(1_000_000)
        .min(u128::from(u64::MAX)) as u64
}

#[derive(Clone, Copy, Serialize)]
pub(super) struct Metrics {
    pub starts_per_second: f64,
    pub responses_429: u64,
    pub request_limits: u64,
    pub token_limits: u64,
    pub concurrency_limits: u64,
    pub cooldown_ms: u64,
    pub recovering: bool,
    pub cooldowns: u64,
}

impl Feedback {
    fn at(&self) -> Millis {
        Millis::new(self.epoch.elapsed().as_millis().min(i64::MAX as u128) as i64)
    }

    pub(super) fn remaining(&self) -> Duration {
        Duration::from_millis(self.policy.cooldown_ms(self.at()))
    }

    fn wait(&self) -> Duration {
        Duration::from_millis(self.policy.wait_ms(self.at()))
    }

    pub(super) fn record_limit(&mut self, kind: LimitKind) {
        let count = &mut self.limits[kind as usize];
        *count = count.saturating_add(1);
    }

    pub(super) fn limited(&mut self, hint: Option<Duration>, status: u16) {
        let at = self.at();
        let backoff_ms = if self.policy.cooldown_ms(at) == 0 {
            let delays = self.backoff.get_or_insert_with(|| {
                ExponentialBuilder::default()
                    .with_max_delay(Duration::from_secs(15))
                    .without_max_times()
                    .with_jitter()
                    .build()
            });
            delays.next().map_or(15_000, ceil_ms)
        } else {
            0
        };
        let signal = Signal::Limited {
            status,
            retry_ms: hint.map(ceil_ms),
            backoff_ms,
        };
        let (policy, decision) = self.policy.transition(at, signal);
        self.policy = policy;
        if status == 429 || decision == Decision::SlowDown {
            self.successes = 0;
        }
        if decision == Decision::SlowDown {
            self.refill();
            let floor = if status == 429 {
                self.starts_per_second / 20.0
            } else {
                self.starts_per_second / 10.0
            };
            let factor = if self.healthy >= 60 { 0.8 } else { 0.5 };
            self.healthy = 0;
            self.rate = (self.rate * factor).max(floor).min(self.rate);
        }
    }

    pub(super) fn committed(&mut self, backlogged: bool) {
        if !self.remaining().is_zero() {
            return;
        }
        self.backoff = None;
        self.healthy = self.healthy.saturating_add(1);
        let nominal = self.starts_per_second;
        let expanding = self.rate >= nominal;
        if expanding && (!backlogged || self.burst > 1.0 || self.rate >= MAX_STARTS_PER_SECOND) {
            self.successes = 0;
            return;
        }
        let probing = self.rate < nominal / 10.0;
        let required = match (expanding, probing, backlogged) {
            (true, _, _) => 20,
            (_, true, false) => 60,
            (_, _, true) => 5,
            _ => 10,
        };
        self.successes += 1;
        if self.successes >= required {
            self.refill();
            let increment = if probing {
                nominal / 100.0
            } else {
                nominal / 10.0
            };
            let ceiling = if expanding {
                MAX_STARTS_PER_SECOND
            } else {
                nominal
            };
            self.rate = (self.rate + increment).min(ceiling);
            self.successes = 0;
        }
    }

    pub(super) fn metrics(&self) -> Metrics {
        let rate = self.rate;
        let cooldown_ms = self.policy.cooldown_ms(self.at());
        let (responses_429, cooldowns) = self.policy.counts();
        Metrics {
            starts_per_second: rate,
            responses_429,
            request_limits: self.limits[0],
            token_limits: self.limits[1],
            concurrency_limits: self.limits[2],
            cooldown_ms,
            recovering: cooldown_ms == 0 && rate < self.starts_per_second,
            cooldowns,
        }
    }
}

#[derive(Serialize)]
pub(super) struct Snapshot {
    #[serde(flatten)]
    pub(super) router: ai_deals_core::core::Status,
    pub(super) rate_limit: Metrics,
    pub(super) queue: ai_deals_core::core::pressure::Pressure,
    pub(super) dispatch_delay_ms: Option<[u64; 3]>,
    pub(super) incoming_per_second: f64,
    pub(super) completed_per_second: f64,
    venue_rate_limits: std::collections::BTreeMap<&'static str, Metrics>,
    venue_pacing_available: std::collections::BTreeMap<&'static str, bool>,
    #[serde(skip)]
    pub(super) queue_grant_gated: bool,
    #[serde(skip)]
    pub(super) cloud_at_capacity: bool,
    draining: bool,
}

/// Upper bound for one durable summary round trip on the status path.
const DURABLE_SUMMARY_TIMEOUT: Duration = Duration::from_millis(300);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub(super) struct DurableCounters {
    attempts: u64,
    completed: u64,
    failed: u64,
    /// Subset of `failed` whose outcome is unknown; observed usage, when present,
    /// still contributes to `cost_micro`.
    unknown: u64,
    /// Cost total for attempts with observed usage, including unknown outcomes;
    /// attempts without observed usage are not included.
    cost_micro: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case", tag = "state", content = "counters")]
pub(super) enum DurableStatus {
    /// No durable broker is configured for this worker.
    Standalone,
    /// The broker is configured but its summary could not be retrieved in time.
    Unavailable,
    Ready(DurableCounters),
}

impl DurableStatus {
    fn render(&self, out: &mut String) {
        match self {
            Self::Standalone => {
                let _ = writeln!(out, "Durable: standalone · no broker configured");
            }
            Self::Unavailable => {
                let _ = writeln!(
                    out,
                    "Durable: unavailable · summary not retrieved within {}ms",
                    DURABLE_SUMMARY_TIMEOUT.as_millis()
                );
            }
            Self::Ready(c) => {
                let _ = writeln!(
                    out,
                    "Durable: attempts {} · completed {} · failed {} (unknown {}) · observed-usage cost {}µ",
                    c.attempts, c.completed, c.failed, c.unknown, c.cost_micro
                );
            }
        }
    }
}

#[derive(Serialize)]
pub(super) struct StatusReport {
    #[serde(flatten)]
    snapshot: Snapshot,
    worker_pid: u32,
    policy_revision: u64,
    durable: DurableStatus,
}

async fn durable_summary(broker: &crate::durable::Client) -> DurableStatus {
    match tokio::time::timeout(DURABLE_SUMMARY_TIMEOUT, broker.summary()).await {
        Ok(Ok(summary)) => DurableStatus::Ready(DurableCounters {
            attempts: summary.attempts,
            completed: summary.completed,
            failed: summary.failed,
            unknown: summary.unknown,
            cost_micro: summary.cost_micro,
        }),
        Ok(Err(_)) | Err(_) => DurableStatus::Unavailable,
    }
}

async fn durable_status<U>(hub: &Hub<U>) -> DurableStatus {
    match hub.broker.as_ref() {
        None => DurableStatus::Standalone,
        Some(broker) => durable_summary(broker).await,
    }
}

pub(super) async fn register_metrics<U>(
    registry: &mut Registry,
    hub: &Hub<U>,
    snapshot: &Snapshot,
) {
    let durable = durable_status(hub).await;
    register_durable_metrics(registry, durable);
    register_venue_metrics(registry, snapshot);
}

fn register_durable_metrics(registry: &mut Registry, status: DurableStatus) {
    let configured = i64::from(!matches!(&status, DurableStatus::Standalone));
    let ready = i64::from(matches!(&status, DurableStatus::Ready(_)));
    registry.register(
        "durable_configured",
        "Whether a durable broker is configured",
        ConstGauge::new(configured),
    );
    registry.register(
        "durable_ready",
        "Whether the durable broker summary is ready",
        ConstGauge::new(ready),
    );
    let DurableStatus::Ready(counters) = status else {
        return;
    };
    for (name, help, value) in [
        (
            "durable_attempts",
            "Durable attempts started",
            counters.attempts,
        ),
        (
            "durable_completed",
            "Durable attempts completed",
            counters.completed,
        ),
        ("durable_failed", "Durable attempts failed", counters.failed),
        (
            "durable_unknown",
            "Failed durable attempts with unknown outcomes",
            counters.unknown,
        ),
        (
            "durable_observed_microdollars",
            "Observed durable usage in microdollars",
            counters.cost_micro,
        ),
    ] {
        registry.register(name, help, ConstCounter::new(value));
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct VenueLabels {
    venue: &'static str,
}

fn register_venue_metrics(registry: &mut Registry, snapshot: &Snapshot) {
    let cooldown = Family::<VenueLabels, Gauge<u64, AtomicU64>>::default();
    let starts = Family::<VenueLabels, Gauge<f64, AtomicU64>>::default();
    let available = Family::<VenueLabels, Gauge<u64, AtomicU64>>::default();
    let responses = Family::<VenueLabels, Counter>::default();
    let cooldowns = Family::<VenueLabels, Counter>::default();
    registry.register(
        "venue_cooldown_milliseconds",
        "Remaining venue cooldown",
        cooldown.clone(),
    );
    registry.register(
        "venue_starts_per_second",
        "Current venue start rate limit",
        starts.clone(),
    );
    registry.register(
        "venue_pacing_available",
        "Whether the venue may start now without waiting",
        available.clone(),
    );
    registry.register("venue_429", "Venue rate limit responses", responses.clone());
    registry.register("venue_cooldowns", "Venue cooldowns", cooldowns.clone());
    let kinds = ["request", "token", "concurrency"].map(|kind| {
        let counts = Family::<VenueLabels, Counter>::default();
        registry.register(
            format!("venue_{kind}_limits"),
            "Explicit upstream quota signals by venue",
            counts.clone(),
        );
        counts
    });
    for (venue, metrics) in &snapshot.venue_rate_limits {
        let labels = VenueLabels { venue };
        cooldown.get_or_create(&labels).set(metrics.cooldown_ms);
        starts.get_or_create(&labels).set(metrics.starts_per_second);
        available.get_or_create(&labels).set(u64::from(
            snapshot
                .venue_pacing_available
                .get(venue)
                .copied()
                .unwrap_or(false),
        ));
        responses
            .get_or_create(&labels)
            .inc_by(metrics.responses_429);
        cooldowns.get_or_create(&labels).inc_by(metrics.cooldowns);
        for (family, count) in kinds.iter().zip([
            metrics.request_limits,
            metrics.token_limits,
            metrics.concurrency_limits,
        ]) {
            family.get_or_create(&labels).inc_by(count);
        }
    }
}

/// Build the public status report. The synchronous hub snapshot is taken before
/// any await, so no hub lock is held while the durable broker is queried.
async fn report<U>(shell: &Shell<U>, at: Millis) -> StatusReport {
    let snapshot = shell.hub.snapshot(at);
    let durable = durable_status(&shell.hub).await;
    StatusReport {
        snapshot,
        worker_pid: std::process::id(),
        policy_revision: crate::policy::current().revision(),
        durable,
    }
}

impl<U> Hub<U> {
    pub(super) fn allow_start(&self, id: RequestId, venue: Venue) -> bool {
        let spacing = |rate: f64| {
            if self.limits.pacing_burst > 1 {
                0
            } else {
                (1000.0 / rate).ceil() as u64
            }
        };
        self.with(|l| {
            let feedback = &mut l.feedback[venue.index()];
            let spacing_ms = spacing(feedback.rate);
            let (policy, decision) = feedback
                .policy
                .transition(feedback.at(), Signal::Start { spacing_ms });
            if decision != Decision::Send || !l.core.start_cloud(self.at(), id) {
                return false;
            }
            feedback.refill();
            feedback.tokens -= 1.0;
            feedback.policy = policy;
            l.flush();
            true
        })
    }

    pub(super) fn service_unavailable(
        &self,
        attempt: &ai_deals_core::core::Attempt,
        seller: Option<&ai_deals_core::domain::SellerId>,
        hint: Option<Duration>,
        detail: &[u8],
    ) -> bool {
        let ai_deals_core::core::Attempt::Cloud(route) = attempt else {
            return false;
        };
        if !ai_deals_core::wire::supply_unavailable(detail) {
            return self.throttled(route.venue, StatusCode::SERVICE_UNAVAILABLE, hint);
        }
        let delay = hint.unwrap_or(Duration::from_secs(3));
        self.with(|l| {
            l.core
                .pause_supply(self.at(), route, seller, ceil_ms(delay), &mut l.effects);
            l.flush();
        });
        false
    }

    pub(super) fn throttled(
        &self,
        venue: Venue,
        status: StatusCode,
        hint: Option<Duration>,
    ) -> bool {
        if status == StatusCode::TOO_MANY_REQUESTS
            || (status == StatusCode::SERVICE_UNAVAILABLE
                && (hint.is_some() || venue == Venue::UnusedMarket))
        {
            self.with(|l| {
                let feedback = &mut l.feedback[venue.index()];
                let hint = hint.or_else(|| {
                    (status == StatusCode::SERVICE_UNAVAILABLE && venue == Venue::UnusedMarket)
                        .then_some(Duration::ZERO)
                });
                feedback.limited(hint, status.as_u16());
                let delay = feedback.remaining().as_millis().min(i64::MAX as u128) as i64;
                l.core.pause_venue(venue, self.at(), delay, &mut l.effects);
                l.flush();
            });
            return true;
        }
        false
    }

    pub(super) fn retry_hint(&self, venue: Venue, response: &mut Response) {
        let remaining = self.with(|l| l.feedback[venue.index()].remaining());
        if !remaining.is_zero() {
            let seconds = remaining
                .as_secs()
                .saturating_add(u64::from(remaining.subsec_nanos() != 0));
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, seconds.into());
        }
    }

    pub(super) fn snapshot(&self, at: ai_deals_core::domain::Millis) -> Snapshot {
        self.with(|l| {
            let rates = l.feedback.each_ref().map(Feedback::metrics);
            let available = l.feedback.each_ref().map(Feedback::pacing_available);
            let router = l.core.status(at);
            let ready = Venue::ALL
                .into_iter()
                .filter(|v| available[v.index()])
                .fold(0, |mask, v| mask | v.bit());
            let (incoming_per_second, completed_per_second) = l.flow.rates(at);
            Snapshot {
                queue: l.core.pressure(at, ready),
                dispatch_delay_ms: l.flow.percentiles(),
                incoming_per_second,
                completed_per_second,
                queue_grant_gated: l.core.needs_permit(),
                cloud_at_capacity: router.cloud_busy >= router.cloud_limit,
                venue_pacing_available: Venue::ALL
                    .into_iter()
                    .map(|venue| (venue.as_str(), available[venue.index()]))
                    .collect(),
                router,
                venue_rate_limits: Venue::ALL
                    .into_iter()
                    .map(|venue| (venue.as_str(), rates[venue.index()]))
                    .collect(),
                rate_limit: {
                    let mut metrics = rates[Venue::Surplus.index()];
                    let unused = rates[Venue::UnusedMarket.index()];
                    metrics.starts_per_second =
                        metrics.starts_per_second.min(unused.starts_per_second);
                    metrics.cooldowns = metrics.cooldowns.saturating_add(unused.cooldowns);
                    metrics.request_limits =
                        metrics.request_limits.saturating_add(unused.request_limits);
                    metrics.token_limits = metrics.token_limits.saturating_add(unused.token_limits);
                    metrics.concurrency_limits = metrics
                        .concurrency_limits
                        .saturating_add(unused.concurrency_limits);
                    metrics.responses_429 =
                        metrics.responses_429.saturating_add(unused.responses_429);
                    metrics.cooldown_ms = metrics.cooldown_ms.max(unused.cooldown_ms);
                    metrics.recovering |= unused.recovering;
                    metrics
                },
                draining: self.drain.is_draining(),
            }
        })
    }
}

pub(super) async fn status_json<U: Upstream>(State(shell): State<Shell<U>>) -> Json<StatusReport> {
    let at = shell.hub.at();
    Json(report(&shell, at).await)
}

pub(super) async fn status<U: Upstream>(State(shell): State<Shell<U>>) -> String {
    let at = shell.hub.at();
    let report = report(&shell, at).await;
    let snapshot = &report.snapshot;
    let mut out = crate::plan::render(&snapshot.router, at);
    if snapshot.draining {
        out.push_str("Draining: new chats receive HTTP 503 until restart\n");
    }
    let _ = writeln!(
        out,
        "Worker pid {} · policy revision {}",
        report.worker_pid, report.policy_revision
    );
    report.durable.render(&mut out);
    for (venue, m) in &snapshot.venue_rate_limits {
        let state = if m.cooldown_ms > 0 {
            "paused"
        } else if m.recovering {
            "recovering"
        } else {
            "normal"
        };
        let _ = writeln!(
            out,
            "Cloud pacing {venue} {state} · {:.2} starts/s · HTTP 429 {} · cooldowns {} · {}ms remaining",
            m.starts_per_second, m.responses_429, m.cooldowns, m.cooldown_ms
        );
    }
    out
}

pub(super) async fn run<U>(hub: &Hub<U>, demand: &Notify) {
    loop {
        demand.notified().await;
        while let Some(pause) = hub.with(|l| {
            if !l.core.needs_permit() {
                return None;
            }
            let mut ready = 0;
            let mut next: Option<Duration> = None;
            for venue in Venue::ALL {
                let wait = l.feedback[venue.index()].permit_wait();
                if wait.is_zero() {
                    ready |= venue.bit();
                } else {
                    next = Some(next.map_or(wait, |delay| delay.min(wait)));
                }
            }
            if ready != 0 && l.core.grant_cloud_ready(hub.at(), ready, &mut l.effects) {
                l.flush();
                return None;
            }
            next
        }) {
            tokio::select! {
                () = tokio::time::sleep(pause) => (),
                () = demand.notified() => (),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quota_signals_require_explicit_codes() {
        assert!(matches!(
            limit_kind(br#"{"error":{"type":"concurrency_limit_exceeded"}}"#),
            Some(LimitKind::Concurrency)
        ));
        assert!(matches!(
            limit_kind(br#"{"error":{"code":"tokens_per_minute_exceeded"}}"#),
            Some(LimitKind::Tokens)
        ));
        assert!(matches!(
            limit_kind(br#"{"error":{"code":"request_rate_limit_exceeded"}}"#),
            Some(LimitKind::Requests)
        ));
        assert!(limit_kind(br#"{"error":{"message":"concurrency_limit_exceeded"}}"#).is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn observing_pacing_availability_does_not_refill_tokens() {
        let mut feedback = Feedback::new(&crate::serve::Limits::default());
        feedback.tokens = 0.0;
        feedback.refilled = Instant::now();
        let refilled = feedback.refilled;
        assert!(!feedback.pacing_available());
        assert_eq!((feedback.tokens, feedback.refilled), (0.0, refilled));
        tokio::time::advance(Duration::from_millis(25)).await;
        assert!(!feedback.pacing_available());
        assert_eq!((feedback.tokens, feedback.refilled), (0.0, refilled));
        tokio::time::advance(Duration::from_millis(26)).await;
        assert!(feedback.pacing_available());
        assert_eq!((feedback.tokens, feedback.refilled), (0.0, refilled));
    }

    #[tokio::test(start_paused = true)]
    async fn idle_snapshot_has_bounded_available_pacing_and_no_queue_pressure() -> anyhow::Result<()>
    {
        let http = reqwest::Client::new();
        let hub = crate::serve::new_hub_limited(
            http.clone(),
            crate::serve::ReqwestUpstream(http),
            true,
            crate::serve::Limits::default(),
        )?;
        let snapshot = hub.snapshot(hub.at());
        assert!(!snapshot.queue_grant_gated);
        assert!(!snapshot.cloud_at_capacity);
        assert_eq!(snapshot.venue_pacing_available.len(), Venue::ALL.len());
        assert!(
            Venue::ALL
                .into_iter()
                .all(|venue| snapshot.venue_pacing_available[venue.as_str()])
        );
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn clustered_limits_extend_the_pause_once_then_successes_restore_capacity()
    -> anyhow::Result<()> {
        let mut f = Feedback::new(&crate::serve::Limits::default());
        f.limited(Some(Duration::from_secs(2)), 429);
        assert!(f.remaining() >= Duration::from_secs(2));
        for _ in 0..199 {
            f.limited(None, 429);
            f.committed(false);
        }
        f.limited(Some(Duration::from_secs(12)), 503);
        let metrics = f.metrics();
        assert_eq!(metrics.responses_429, 200);
        assert_eq!(metrics.cooldowns, 1);
        assert_eq!(metrics.starts_per_second, 10.0);
        assert_eq!(metrics.cooldown_ms, 12_000);
        tokio::time::advance(f.remaining()).await;
        assert!(f.metrics().recovering);
        for _ in 0..50 {
            f.committed(false);
        }
        let metrics = f.metrics();
        assert_eq!(metrics.starts_per_second, 20.0);
        assert!(!metrics.recovering);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn gentle_reduction_requires_sixty_commits_since_last_wave() {
        for (count, rate) in [(59, 10.0), (60, 16.0)] {
            let mut f = Feedback::new(&crate::serve::Limits::default());
            for _ in 0..count {
                f.committed(false);
            }
            f.limited(Some(Duration::from_secs(1)), 429);
            assert_eq!(f.rate, rate);
            tokio::time::advance(f.remaining()).await;
            f.limited(Some(Duration::from_secs(1)), 429);
            assert_eq!(f.rate, rate / 2.0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn repeated_429_waves_reach_scaled_floor_without_cluster_compounding() {
        for configured in [20.0, 0.5] {
            let limits = crate::serve::Limits {
                starts_per_second: configured,
                ..crate::serve::Limits::default()
            };
            let mut f = Feedback::new(&limits);
            let mut expected = configured;
            for _ in 0..5 {
                f.limited(Some(Duration::from_secs(1)), 429);
                expected = (expected / 2.0).max(configured / 20.0);
                assert_eq!(f.metrics().starts_per_second, expected);
                for _ in 0..20 {
                    f.limited(Some(Duration::ZERO), 429);
                }
                assert_eq!(f.metrics().starts_per_second, expected);
                tokio::time::advance(f.remaining()).await;
            }
            assert_eq!(f.metrics().starts_per_second, configured / 20.0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn deep_429_recovery_uses_sustained_small_probes() {
        let mut f = Feedback::new(&crate::serve::Limits::default());
        for _ in 0..5 {
            f.limited(Some(Duration::from_secs(1)), 429);
            tokio::time::advance(f.remaining()).await;
        }
        assert_eq!(f.metrics().starts_per_second, 1.0);
        for _ in 0..59 {
            f.committed(false);
        }
        assert_eq!(f.metrics().starts_per_second, 1.0);
        f.committed(false);
        assert!((f.metrics().starts_per_second - 1.2).abs() < f64::EPSILON);
        for _ in 0..10 {
            f.committed(false);
        }
        assert!((f.metrics().starts_per_second - 1.2).abs() < f64::EPSILON);
    }

    #[tokio::test(start_paused = true)]
    async fn backlog_probes_without_bypassing_cooldown_or_limits() {
        let mut f = Feedback::new(&crate::serve::Limits::default());
        for _ in 0..5 {
            f.limited(Some(Duration::from_secs(1)), 429);
            tokio::time::advance(f.remaining()).await;
        }
        for _ in 0..5 {
            f.committed(true);
        }
        assert_eq!(f.rate, 1.2);
        for _ in 0..11000 {
            f.committed(true);
        }
        assert_eq!(f.rate, 1000.0);
        f.limited(Some(Duration::from_secs(10)), 429);
        for _ in 0..100 {
            f.committed(true);
        }
        assert_eq!(f.rate, 800.0);
        assert!(f.remaining() >= Duration::from_secs(10));
        tokio::time::advance(f.remaining()).await;
        for _ in 0..100 {
            f.committed(false);
        }
        assert_eq!(f.rate, 800.0);
        f.limited(None, 429);
        tokio::time::advance(f.remaining()).await;
        f.limited(None, 429);
        assert_eq!(f.rate, 320.0);
    }

    #[tokio::test(start_paused = true)]
    async fn venue_429_reduction_and_recovery_are_independent() -> anyhow::Result<()> {
        let http = reqwest::Client::new();
        let hub = crate::serve::new_hub_limited(
            http.clone(),
            crate::serve::ReqwestUpstream(http),
            true,
            crate::serve::Limits::default(),
        )?;
        for _ in 0..5 {
            assert!(hub.throttled(
                Venue::UnusedMarket,
                StatusCode::TOO_MANY_REQUESTS,
                Some(Duration::from_secs(1)),
            ));
            let remaining = hub.with(|l| l.feedback[Venue::UnusedMarket.index()].remaining());
            tokio::time::advance(remaining).await;
        }
        let rates = || {
            hub.with(|l| {
                [
                    l.feedback[Venue::Surplus.index()]
                        .metrics()
                        .starts_per_second,
                    l.feedback[Venue::UnusedMarket.index()]
                        .metrics()
                        .starts_per_second,
                ]
            })
        };
        assert_eq!(rates(), [20.0, 1.0]);
        assert!(hub.throttled(
            Venue::Surplus,
            StatusCode::TOO_MANY_REQUESTS,
            Some(Duration::from_secs(1)),
        ));
        assert_eq!(rates(), [10.0, 1.0]);
        let remaining = hub.with(|l| l.feedback[Venue::Surplus.index()].remaining());
        tokio::time::advance(remaining).await;
        hub.with(|l| {
            for _ in 0..50 {
                l.feedback[Venue::Surplus.index()].committed(false);
            }
        });
        assert_eq!(rates(), [20.0, 1.0]);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn missing_hints_back_off_across_waves_and_zero_is_not_a_free_retry() -> anyhow::Result<()>
    {
        let mut f = Feedback::new(&crate::serve::Limits::default());
        for base in [1, 2, 4] {
            f.limited(None, 429);
            assert!(f.remaining() >= Duration::from_secs(base));
            assert!(f.remaining() <= Duration::from_secs(base * 2));
            tokio::time::advance(f.remaining()).await;
        }
        f.committed(false);
        f.limited(Some(Duration::ZERO), 429);
        assert!((Duration::from_secs(1)..=Duration::from_secs(2)).contains(&f.remaining()));
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn hintless_service_unavailable_backs_off_only_for_fallback() -> anyhow::Result<()> {
        let http = reqwest::Client::new();
        let hub = crate::serve::new_hub_limited(
            http.clone(),
            crate::serve::ReqwestUpstream(http),
            true,
            crate::serve::Limits::default(),
        )?;
        assert!(!hub.throttled(Venue::Surplus, StatusCode::SERVICE_UNAVAILABLE, None));
        assert!(
            hub.with(|l| l.feedback[Venue::Surplus.index()].remaining())
                .is_zero()
        );
        assert!(hub.throttled(Venue::UnusedMarket, StatusCode::SERVICE_UNAVAILABLE, None));
        let remaining = hub.with(|l| l.feedback[Venue::UnusedMarket.index()].remaining());
        assert!((Duration::from_secs(1)..=Duration::from_secs(2)).contains(&remaining));
        Ok(())
    }

    #[test]
    fn durable_status_serializes_states_and_observed_usage_cost() {
        assert_eq!(
            serde_json::to_value(DurableStatus::Standalone).unwrap(),
            serde_json::json!({"state": "standalone"})
        );
        assert_eq!(
            serde_json::to_value(DurableStatus::Unavailable).unwrap(),
            serde_json::json!({"state": "unavailable"})
        );
        let ready = DurableStatus::Ready(DurableCounters {
            attempts: 4,
            completed: 2,
            failed: 2,
            unknown: 1,
            cost_micro: 9,
        });
        assert_eq!(
            serde_json::to_value(ready).unwrap(),
            serde_json::json!({
                "state": "ready",
                "counters": {
                    "attempts": 4,
                    "completed": 2,
                    "failed": 2,
                    "unknown": 1,
                    "cost_micro": 9
                }
            })
        );
        let mut out = String::new();
        ready.render(&mut out);
        assert!(out.contains("failed 2 (unknown 1)"));
        assert!(out.contains("observed-usage cost 9µ"));
    }

    #[tokio::test(start_paused = true)]
    async fn durable_summary_timeout_is_bounded() -> anyhow::Result<()> {
        let path =
            std::env::temp_dir().join(format!("btr-cloud-status-{}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let listener = tokio::net::UnixListener::bind(&path)?;
        let broker = crate::durable::Client::new(path.clone());
        let holder = tokio::spawn(async move {
            let (_stream, _) = listener.accept().await?;
            tokio::time::sleep(Duration::from_secs(60)).await;
            Ok::<(), anyhow::Error>(())
        });
        let started = tokio::time::Instant::now();
        assert_eq!(durable_summary(&broker).await, DurableStatus::Unavailable);
        assert!(started.elapsed() <= DURABLE_SUMMARY_TIMEOUT);
        holder.abort();
        std::fs::remove_file(path)?;
        Ok(())
    }
}
