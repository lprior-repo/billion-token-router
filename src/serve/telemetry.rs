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
    encoding::text::encode,
    metrics::{counter::ConstCounter, gauge::ConstGauge, histogram::Histogram},
    registry::Registry,
};
use serde::Serialize;
use std::{collections::VecDeque, sync::atomic::Ordering};
use tokio::time::Instant;

const HISTORY: usize = 512;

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
}

impl Default for Diagnostics {
    fn default() -> Self {
        Self {
            history: Mutex::default(),
            latency: Histogram::new([
                0.00001, 0.000025, 0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.005, 0.01, 0.1, 0.5,
                1., 5., 10., 30., 60., 120., 300., 600.,
            ]),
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
    id: RequestId,
    responded: bool,
}

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        if !self.responded {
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
        id,
        responded: false,
    };
    let mut response = super::chat(&shell, id, pin, headers, body).await;
    pending.responded = true;
    let elapsed = started.elapsed();
    diagnostics.latency.observe(elapsed.as_secs_f64());
    diagnostics.record(
        id,
        Event::Response {
            status: response.status().as_u16(),
            elapsed_ms: elapsed.as_millis().min(u128::from(u64::MAX)) as u64,
        },
    );
    response
        .headers_mut()
        .insert("x-ai-deals-request-id", id.get().into());
    response
}

pub(super) async fn logs<U: Upstream>(State(shell): State<Shell<U>>) -> Response {
    let history = shell.hub.diagnostics.history.lock();
    ([(header::CACHE_CONTROL, "no-store")], Json(&history.events)).into_response()
}

pub(super) async fn metrics<U: Upstream>(State(shell): State<Shell<U>>) -> Response {
    let snapshot = shell.hub.snapshot(shell.hub.at());
    let mut registry = Registry::with_prefix("ai_deals");
    let diag = &shell.hub.diagnostics;
    counters(&mut registry, &snapshot, diag);
    gauges(&mut registry, &snapshot, shell.hub.drain.is_draining());
    registry.register(
        "response_headers_seconds",
        "Chat latency to response headers including queueing",
        diag.latency.clone(),
    );
    let mut text = String::new();
    if encode(&mut text, &registry).is_err() {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    (
        [(
            header::CONTENT_TYPE,
            "application/openmetrics-text; version=1.0.0; charset=utf-8",
        )],
        text,
    )
        .into_response()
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
    for (name, help, value) in [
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
