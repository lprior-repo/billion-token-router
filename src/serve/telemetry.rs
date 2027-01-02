use super::{
    Attempt, Body, Cause, Extension, Gpu, HeaderMap, Hub, RequestId, Response, Shell, State,
    Upstream, now,
};
use crate::elog;
use ai_deals_core::domain::{Millis, ModelId};
use axum::{
    Json,
    http::{StatusCode, header},
    response::IntoResponse,
};
use parking_lot::Mutex;
use prometheus_client::{
    encoding::{EncodeLabelSet, text::encode},
    metrics::{
        counter::{ConstCounter, Counter},
        family::Family,
        gauge::ConstGauge,
        histogram::Histogram,
    },
    registry::Registry,
};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, atomic::Ordering},
};
use tokio::time::Instant;

const HISTORY: usize = 512;
const HISTORY_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);
const HISTORY_LIMIT: usize = 32 * 1024;
const DROPPED_SERIES: &str = "ai_deals_diagnostics_dropped_total";
const VENUES: [&str; 3] = ["local", "surplus", "unused_market"];
const OUTCOMES: [&str; 5] = [
    "committed",
    "failed",
    "uncertain",
    "revoked",
    "durable_error",
];

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct DispatchLabels {
    venue: &'static str,
    outcome: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct VenueLabels {
    venue: &'static str,
}

type DispatchSeconds = Family<VenueLabels, Histogram, fn() -> Histogram>;

fn venue(attempt: &Attempt) -> &'static str {
    match attempt {
        Attempt::Cloud(route) => route.venue.as_str(),
        Attempt::Local(_) => "local",
    }
}

fn duration_histogram() -> Histogram {
    Histogram::new([
        0.00001, 0.000025, 0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.005, 0.01, 0.1, 0.5, 1., 5.,
        10., 30., 60., 120., 300., 600.,
    ])
}

#[derive(Serialize)]
struct Entry {
    at_ms: Millis,
    request_id: RequestId,
    #[serde(flatten)]
    event: Event,
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Direction {
    Upstream,
    Downstream,
    Deadline,
}

#[derive(Serialize)]
#[serde(tag = "event", rename_all = "snake_case")]
enum Event {
    AttemptFailed {
        venue: &'static str,
        model: Option<ModelId>,
        gpu: Option<Gpu>,
        cause: Cause,
        cooldown_ms: u64,
    },
    Response {
        status: u16,
        elapsed_ms: u64,
    },
    Cancelled,
    StreamFailed {
        direction: Direction,
    },
}

#[derive(Default)]
struct History {
    events: VecDeque<Entry>,
    response_errors: u64,
    cancelled: u64,
    stream_errors: u64,
    downstream_stalls: u64,
    upstream_errors: u64,
    deadlines: u64,
}

pub(super) struct Diagnostics {
    history: Mutex<History>,
    latency: Histogram,
    dispatches: Family<DispatchLabels, Counter>,
    dispatch_seconds: DispatchSeconds,
}

impl Default for Diagnostics {
    fn default() -> Self {
        let dispatches = Family::default();
        let dispatch_seconds =
            Family::new_with_constructor(duration_histogram as fn() -> Histogram);
        for venue in VENUES {
            drop(dispatch_seconds.get_or_create(&VenueLabels { venue }));
            for outcome in OUTCOMES {
                drop(dispatches.get_or_create(&DispatchLabels { venue, outcome }));
            }
        }
        Self {
            history: Mutex::default(),
            latency: duration_histogram(),
            dispatches,
            dispatch_seconds,
        }
    }
}

impl Diagnostics {
    fn record(&self, request_id: RequestId, event: Event) {
        let entry = Entry {
            at_ms: now(),
            request_id,
            event,
        };
        let line = match entry.event {
            Event::Response {
                status: 200..=299, ..
            } => None,
            _ => serde_json::to_string(&entry).ok(),
        };
        let mut history = self.history.lock();
        let counter = match entry.event {
            Event::Response { status: 400.., .. } => Some(&mut history.response_errors),
            Event::Cancelled => Some(&mut history.cancelled),
            Event::StreamFailed { direction } => {
                history.stream_errors = history.stream_errors.saturating_add(1);
                Some(match direction {
                    Direction::Upstream => &mut history.upstream_errors,
                    Direction::Downstream => &mut history.downstream_stalls,
                    Direction::Deadline => &mut history.deadlines,
                })
            }
            _ => None,
        };
        if let Some(n) = counter {
            *n = n.saturating_add(1);
        }
        if history.events.len() == HISTORY {
            history.events.pop_front();
        }
        history.events.push_back(entry);
        drop(history);
        if let Some(line) = line {
            elog!("{line}");
        }
    }

    pub(super) fn attempt(
        &self,
        attempt: &Attempt,
        outcome: &super::Outcome,
        elapsed: std::time::Duration,
    ) {
        let venue = venue(attempt);
        let outcome = match outcome {
            super::Outcome::Committed(_) => "committed",
            super::Outcome::Failed(..) => "failed",
            super::Outcome::Uncertain(..) => "uncertain",
            super::Outcome::Revoked => "revoked",
            super::Outcome::Durable(_) => "durable_error",
        };
        self.dispatches
            .get_or_create(&DispatchLabels { venue, outcome })
            .inc();
        self.dispatch_seconds
            .get_or_create(&VenueLabels { venue })
            .observe(elapsed.as_secs_f64());
    }

    pub(super) fn stream_failed(&self, id: RequestId, direction: Direction) {
        self.record(id, Event::StreamFailed { direction });
    }
}

impl<U> Hub<U> {
    pub(super) fn failed_attempt(&self, id: RequestId, attempt: &Attempt, cause: Cause) {
        let (model, gpu, cooldown_ms) = match attempt {
            Attempt::Cloud(r) => (
                Some(r.model.clone()),
                None,
                self.with(|l| l.feedback[r.venue.index()].remaining().as_millis() as u64),
            ),
            Attempt::Local(g) => (None, Some(*g), 0),
        };
        self.diagnostics.record(
            id,
            Event::AttemptFailed {
                venue: venue(attempt),
                model,
                gpu,
                cause,
                cooldown_ms,
            },
        );
    }
}

struct Pending<'a> {
    diagnostics: &'a Diagnostics,
    traces: &'a super::trace::Traces,
    id: RequestId,
    responded: bool,
}

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        if !self.responded {
            self.traces.cancelled(self.id);
            self.diagnostics.record(self.id, Event::Cancelled);
        }
    }
}

pub(super) async fn chat<U: Upstream>(
    State(shell): State<Shell<U>>,
    pin: Option<Extension<Gpu>>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let started = Instant::now();
    let id = RequestId::new(shell.hub.next.fetch_add(1, Ordering::Relaxed));
    let diagnostics = &shell.hub.diagnostics;
    let mut pending = Pending {
        diagnostics,
        traces: &shell.hub.traces,
        id,
        responded: false,
    };
    let mut response = super::chat(&shell, id, pin, headers, body).await;
    pending.responded = true;
    let elapsed = started.elapsed();
    shell
        .hub
        .traces
        .response(id, response.status().as_u16(), elapsed);
    diagnostics.latency.observe(elapsed.as_secs_f64());
    diagnostics.record(
        id,
        Event::Response {
            status: response.status().as_u16(),
            elapsed_ms: elapsed.as_millis().min(u128::from(u64::MAX)) as u64,
        },
    );
    let headers = response.headers_mut();
    headers.insert("x-ai-deals-request-id", id.get().into());
    headers.insert("x-ai-deals-worker-pid", std::process::id().into());
    response
}

pub(super) async fn logs<U: Upstream>(State(shell): State<Shell<U>>) -> Response {
    let history = shell.hub.diagnostics.history.lock();
    ([(header::CACHE_CONTROL, "no-store")], Json(&history.events)).into_response()
}

pub(super) async fn metrics<U: Upstream>(State(shell): State<Shell<U>>) -> Response {
    let Some(text) = encode_metrics(&shell.hub).await else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    (
        [(
            header::CONTENT_TYPE,
            "application/openmetrics-text; version=1.0.0; charset=utf-8",
        )],
        text,
    )
        .into_response()
}

async fn encode_metrics<U>(hub: &Hub<U>) -> Option<String> {
    let snapshot = hub.snapshot(hub.at());
    let mut registry = Registry::with_prefix("ai_deals");
    let diag = &hub.diagnostics;
    counters(&mut registry, &snapshot, diag);
    gauges(&mut registry, &snapshot, hub.drain.is_draining());
    registry.register(
        "response_headers_seconds",
        "Chat latency to response headers including queueing",
        diag.latency.clone(),
    );
    registry.register(
        "dispatches",
        "Dispatch attempts by venue and outcome",
        diag.dispatches.clone(),
    );
    registry.register(
        "dispatch_seconds",
        "Dispatch attempt duration by venue",
        diag.dispatch_seconds.clone(),
    );
    super::cloud::register_metrics(&mut registry, hub, &snapshot).await;
    register_dropped(
        &mut registry,
        hub.traces
            .history
            .as_ref()
            .map_or(0, |client| client.dropped()),
    );
    let mut text = String::new();
    encode(&mut text, &registry).ok()?;
    Some(text)
}

pub(super) fn start_history<U: Upstream>(hub: &Arc<Hub<U>>) {
    if hub.traces.history.is_none() {
        return;
    }
    let weak = Arc::downgrade(hub);
    tokio::spawn(async move {
        let mut every = tokio::time::interval(HISTORY_INTERVAL);
        every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            every.tick().await;
            let Some(hub) = weak.upgrade() else {
                break;
            };
            sample_history(&hub).await;
        }
    });
}

async fn sample_history<U>(hub: &Hub<U>) {
    let Some(text) = encode_metrics(hub).await else {
        return;
    };
    let Some(client) = hub.traces.history.as_ref() else {
        return;
    };
    let at_ms = hub.at().get().max(0) as u64;
    let data = history_data(at_ms, crate::policy::current().revision(), &text);
    client.submit(crate::observation::Record::Metrics { at_ms, data });
}

fn history_data(at_ms: u64, policy_revision: u64, text: &str) -> Value {
    let mut metrics = BTreeMap::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line = line.split_once(" #").map_or(line, |(sample, _)| sample);
        let Some((name, raw)) = line.rsplit_once(' ') else {
            continue;
        };
        let value = raw
            .parse::<u64>()
            .map(Value::from)
            .or_else(|_| raw.parse::<i64>().map(Value::from))
            .ok()
            .or_else(|| {
                raw.parse::<f64>()
                    .ok()
                    .and_then(serde_json::Number::from_f64)
                    .map(Value::Number)
            });
        if let Some(value) = value {
            metrics.insert(name.to_owned(), value);
        }
    }
    let mut data = history_value(at_ms, policy_revision, &metrics);
    if history_len(&data) >= HISTORY_LIMIT {
        metrics.retain(|name, _| !name.contains("_bucket{"));
        data = history_value(at_ms, policy_revision, &metrics);
    }
    if history_len(&data) >= HISTORY_LIMIT {
        metrics.retain(|name, _| name == DROPPED_SERIES);
        data = history_value(at_ms, policy_revision, &metrics);
    }
    data
}

fn history_value(at_ms: u64, policy_revision: u64, metrics: &BTreeMap<String, Value>) -> Value {
    json!({
        "at_ms": at_ms,
        "worker_pid": std::process::id(),
        "policy_revision": policy_revision,
        "metrics": metrics,
    })
}

fn history_len(data: &Value) -> usize {
    serde_json::to_vec(data).map_or(usize::MAX, |encoded| encoded.len())
}

fn register_dropped(registry: &mut Registry, dropped: u64) {
    registry.register(
        "diagnostics_dropped",
        "Diagnostic history records dropped by the synchronous client",
        ConstCounter::new(dropped),
    );
}

fn counters(registry: &mut Registry, snapshot: &super::cloud::Snapshot, diag: &Diagnostics) {
    let st = &snapshot.router;
    let rate = &snapshot.rate_limit;
    let h = diag.history.lock();
    let failures = (h.response_errors, h.cancelled, h.stream_errors);
    let (stalls, reads, deadlines) = (h.downstream_stalls, h.upstream_errors, h.deadlines);
    drop(h);
    for (name, help, value) in [
        (
            "requests",
            "Chat requests reaching the scheduler",
            st.ledger.arrived,
        ),
        (
            "cloud_attempts",
            "Cloud upstream attempts started",
            st.ledger.cloud,
        ),
        ("local_attempts", "Local attempts issued", st.ledger.local),
        (
            "failovers",
            "Failed attempts before commit",
            st.ledger.failovers,
        ),
        (
            "rejected",
            "Requests rejected by the scheduler",
            st.ledger.rejected,
        ),
        (
            "response_errors",
            "Chat responses with HTTP status 400 or above",
            failures.0,
        ),
        (
            "cancelled",
            "Chats cancelled before response headers",
            failures.1,
        ),
        (
            "stream_errors",
            "Committed stream failures in either direction",
            failures.2,
        ),
        (
            "downstream_stalls",
            "Committed streams stalled by the reader",
            stalls,
        ),
        (
            "upstream_stream_errors",
            "Incomplete or failed upstream streams",
            reads,
        ),
        (
            "stream_deadlines",
            "Committed streams exceeding the request deadline",
            deadlines,
        ),
        (
            "cloud_429",
            "Cloud rate limit responses",
            rate.responses_429,
        ),
        ("cooldowns", "Shared cloud cooldowns", rate.cooldowns),
        (
            "supply_cooldowns",
            "Model-specific supply cooldowns",
            st.ledger.supply_cooldowns,
        ),
        (
            "overcharges",
            "Cloud overcharges detected",
            st.ledger.overcharges,
        ),
        (
            "spend_microdollars",
            "Reported spend in microdollars",
            st.ledger.spend.get(),
        ),
    ] {
        registry.register(name, help, ConstCounter::new(value));
    }
}

fn gauges(registry: &mut Registry, snapshot: &super::cloud::Snapshot, draining: bool) {
    let st = &snapshot.router;
    let rate = &snapshot.rate_limit;
    let queue = &snapshot.queue;
    if let Some(delays) = snapshot.dispatch_delay_ms {
        for (p, value) in [50, 95, 99].into_iter().zip(delays) {
            registry.register(
                format!("dispatch_delay_p{p}_ms"),
                "First dispatch delay over the last 1024 starts",
                ConstGauge::new(value),
            );
        }
    }
    for reason in ai_deals_core::core::pressure::REASONS {
        registry.register(
            format!("waiting_{reason}"),
            "Requests by primary waiting reason",
            ConstGauge::new(queue.reasons.get(reason).copied().unwrap_or_default() as u64),
        );
    }
    for (name, value) in [
        ("waiting_age_p50_ms", queue.p50_ms),
        ("waiting_age_p95_ms", queue.p95_ms),
        ("waiting_age_p99_ms", queue.p99_ms),
        ("waiting_oldest_ms", queue.oldest_ms),
        ("waiting_oldest_ready_ms", queue.oldest_ready_ms),
    ] {
        registry.register(
            name,
            "Current queue age in milliseconds",
            ConstGauge::new(value),
        );
    }
    registry.register(
        "incoming_per_second",
        "Arrivals over ten complete seconds",
        ConstGauge::new(snapshot.incoming_per_second),
    );
    registry.register(
        "completed_per_second",
        "Successful replies over ten complete seconds",
        ConstGauge::new(snapshot.completed_per_second),
    );
    for (name, help, value) in [
        (
            "pending_grants",
            "Cloud slots reserved before dispatch",
            queue.pending_grants,
        ),
        (
            "eligible_idle_slots",
            "Free cloud slots with ready work",
            queue.eligible_idle_slots,
        ),
        ("waiting", "Requests in the fair queue", st.waiting),
        ("waiting_roots", "Roots in the fair queue", st.waiting_roots),
        ("inflight", "Active and queued requests", st.inflight),
        ("cloud_busy", "Active cloud slots", st.cloud_busy),
        (
            "cloud_limit",
            "Maximum concurrent cloud slots",
            st.cloud_limit,
        ),
        (
            "queue_grant_gated",
            "Waiting requests with a free cloud slot awaiting a grant",
            usize::from(snapshot.queue_grant_gated),
        ),
        (
            "cloud_at_capacity",
            "Whether active cloud slots are at the configured maximum",
            usize::from(snapshot.cloud_at_capacity),
        ),
        (
            "recovering",
            "Cloud rate below target after cooldown",
            usize::from(rate.recovering),
        ),
        (
            "draining",
            "Router refusing new chats for shutdown",
            usize::from(draining),
        ),
    ] {
        registry.register(name, help, ConstGauge::new(value));
    }
    registry.register(
        "cloud_starts_per_second",
        "Current cloud start rate limit",
        ConstGauge::new(rate.starts_per_second),
    );
    registry.register(
        "cooldown_milliseconds",
        "Remaining shared cloud cooldown",
        ConstGauge::new(rate.cooldown_ms),
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encode_families(diagnostics: &Diagnostics) -> String {
        let mut registry = Registry::with_prefix("ai_deals");
        registry.register(
            "dispatches",
            "Dispatch attempts by venue and outcome",
            diagnostics.dispatches.clone(),
        );
        registry.register(
            "dispatch_seconds",
            "Dispatch attempt duration by venue",
            diagnostics.dispatch_seconds.clone(),
        );
        let mut text = String::new();
        encode(&mut text, &registry).expect("dispatch metrics should encode");
        text
    }

    #[test]
    fn dispatch_families_keep_fixed_cardinality() {
        let text = encode_families(&Diagnostics::default());
        assert_eq!(text.matches("ai_deals_dispatches_total{").count(), 15);
        assert_eq!(text.matches("ai_deals_dispatch_seconds_count{").count(), 3);
        for venue in VENUES {
            for outcome in OUTCOMES {
                let labels = format!("venue=\"{venue}\",outcome=\"{outcome}\"");
                assert!(text.contains(&labels), "missing {labels}");
            }
        }
    }

    #[test]
    fn local_revoked_attempt_uses_preinitialized_series() {
        let diagnostics = Diagnostics::default();
        diagnostics.attempt(
            &Attempt::Local(Gpu::Rtx5090),
            &super::super::Outcome::Revoked,
            std::time::Duration::from_millis(1),
        );
        let text = encode_families(&diagnostics);
        assert_eq!(text.matches("ai_deals_dispatches_total{").count(), 15);
        assert_eq!(text.matches("ai_deals_dispatch_seconds_count{").count(), 3);
        assert!(text.contains("ai_deals_dispatches_total{venue=\"local\",outcome=\"revoked\"} 1"));
        assert!(text.contains("ai_deals_dispatch_seconds_count{venue=\"local\"} 1"));
    }

    #[tokio::test(start_paused = true)]
    async fn queue_pressure_metrics_have_fixed_cardinality() -> anyhow::Result<()> {
        use ai_deals_core::domain::Venue;

        let http = reqwest::Client::new();
        let hub = super::super::new_hub_limited(
            http.clone(),
            super::super::ReqwestUpstream(http),
            true,
            super::super::Limits::default(),
        )?;
        let mut snapshot = hub.snapshot(hub.at());
        snapshot.queue_grant_gated = true;
        snapshot.dispatch_delay_ms = Some([4, 9, 12]);
        snapshot.queue.reasons.insert("supply_probe".to_owned(), 19);
        snapshot.cloud_at_capacity = true;
        let mut registry = Registry::with_prefix("ai_deals");
        gauges(&mut registry, &snapshot, hub.drain.is_draining());
        super::super::cloud::register_metrics(&mut registry, &hub, &snapshot).await;
        let mut text = String::new();
        encode(&mut text, &registry).expect("queue pressure metrics should encode");
        assert!(text.contains("ai_deals_queue_grant_gated 1"));
        assert!(text.contains("ai_deals_waiting_supply_probe 19"));
        assert!(text.contains("ai_deals_dispatch_delay_p99_ms 12"));
        assert!(text.contains("ai_deals_waiting_venue_pacing 0"));
        assert!(text.contains("ai_deals_cloud_at_capacity 1"));
        assert_eq!(
            text.matches("# TYPE ai_deals_queue_grant_gated gauge")
                .count(),
            1
        );
        assert_eq!(
            text.matches("# TYPE ai_deals_cloud_at_capacity gauge")
                .count(),
            1
        );
        assert_eq!(
            text.matches("ai_deals_venue_pacing_available{").count(),
            Venue::ALL.len()
        );
        for venue in Venue::ALL {
            assert!(text.contains(&format!(
                "ai_deals_venue_pacing_available{{venue=\"{}\"}} 1",
                venue.as_str()
            )));
        }
        Ok(())
    }

    #[test]
    fn dropped_history_is_an_openmetrics_counter() {
        let mut registry = Registry::with_prefix("ai_deals");
        register_dropped(&mut registry, 4);
        let mut text = String::new();
        encode(&mut text, &registry).expect("dropped metric should encode");
        assert!(text.contains("# TYPE ai_deals_diagnostics_dropped counter"));
        assert!(text.contains("ai_deals_diagnostics_dropped_total 4"));
    }

    #[test]
    fn history_samples_exclude_comments_and_exemplars() {
        let text = concat!(
            "# HELP ai_deals_dispatches_total Dispatch attempts\n",
            "# TYPE ai_deals_dispatches_total counter\n",
            "ai_deals_dispatches_total{venue=\"local\",outcome=\"committed\"} 2\n",
            "ai_deals_response_headers_seconds_sum 0.25 # {trace_id=\"secret\"} 0.25\n",
            "ai_deals_durable_attempts_total 9\n",
            "ai_deals_diagnostics_dropped_total 4\n",
            "# EOF\n",
        );
        let data = history_data(7, 11, text);
        assert_eq!(data["at_ms"], json!(7));
        assert_eq!(data["worker_pid"], json!(std::process::id()));
        assert_eq!(data["policy_revision"], json!(11));
        assert_eq!(
            data["metrics"]["ai_deals_dispatches_total{venue=\"local\",outcome=\"committed\"}"],
            json!(2)
        );
        assert_eq!(
            data["metrics"]["ai_deals_response_headers_seconds_sum"],
            json!(0.25)
        );
        assert_eq!(data["metrics"]["ai_deals_durable_attempts_total"], json!(9));
        assert_eq!(data["metrics"][DROPPED_SERIES], json!(4));
        assert_eq!(data["metrics"].as_object().map_or(0, |m| m.len()), 4);
        assert!(!data.to_string().contains("secret"));
    }

    #[test]
    fn history_samples_stay_below_the_byte_limit() {
        let mut text = String::new();
        for i in 0..2048 {
            text.push_str(&format!(
                "ai_deals_test_series{{venue=\"local\",outcome=\"committed\",index=\"{i}\"}} {i}\n"
            ));
        }
        text.push_str("ai_deals_diagnostics_dropped_total 4\n");
        let data = history_data(7, 11, &text);
        assert!(history_len(&data) < HISTORY_LIMIT);
        assert_eq!(data["metrics"][DROPPED_SERIES], json!(4));
        assert!(
            data["metrics"]
                .as_object()
                .is_some_and(|metrics| metrics.values().all(Value::is_number))
        );
    }

    #[test]
    fn history_trimming_drops_buckets_before_aggregate_series() {
        let mut text = String::new();
        for i in 0..2048 {
            text.push_str(&format!(
                "ai_deals_response_headers_seconds_bucket{{le=\"{i}\"}} {i}\n"
            ));
        }
        text.push_str("ai_deals_response_headers_seconds_count 12\n");
        text.push_str("ai_deals_durable_attempts_total 9\n");
        text.push_str("ai_deals_diagnostics_dropped_total 4\n");
        let data = history_data(7, 11, &text);
        assert!(history_len(&data) < HISTORY_LIMIT);
        assert_eq!(
            data["metrics"]["ai_deals_response_headers_seconds_count"],
            json!(12)
        );
        assert_eq!(data["metrics"]["ai_deals_durable_attempts_total"], json!(9));
        assert_eq!(data["metrics"][DROPPED_SERIES], json!(4));
    }
}
