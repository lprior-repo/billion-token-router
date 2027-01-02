#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic)
)]

mod cloud;
#[path = "credentials.rs"]
mod credentials;
mod drain;
mod flow;
#[cfg(test)]
mod grants;
mod ingress;
mod recovery;
pub mod retry;
mod telemetry;
mod tiers;
mod trace;
use crate::benchmark::Benchmarks;
use crate::heartbeat::{self, SpeedCache, now};
use crate::plan::{self, Tuning};
use crate::{
    elog,
    scrub::{self, Redactor},
};
use ai_deals_core::{
    book::Heartbeat,
    core::{
        Attempt, Cause, Core, Dispatch, Effect, Input, Lane, MAX_TRIED, Refusal, Usage,
        recovery::RecoverySnapshot,
    },
    domain::{Gpu, Micro, Millis, RequestId, SellerId, Tokens, Venue},
    exchange::{Event, Exchange, Failure, Step},
    wire::{Body as Request, Tail},
};
use axum::{
    Extension, Router,
    body::Body,
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
};
use bytes::Bytes;
pub(crate) use credentials::artificial_analysis_key;
use drain::Drain;
use futures_util::{FutureExt, StreamExt, stream::BoxStream};
use parking_lot::Mutex;
use std::{
    collections::HashMap,
    future::Future,
    io,
    path::PathBuf,
    sync::{Arc, atomic::AtomicU64},
    time::Duration,
};
use tokio::sync::{Notify, mpsc, watch};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

pub const ADDR: &str = "127.0.0.1:11400";
const MAX_STEPS: usize = MAX_TRIED + 4;
pub(crate) const UPLOAD_BYTES: usize = 1024 * 1024 * 1024;
const REDACTED: &str = "x-ai-deals-redacted";
const RELAY_BUFFER: usize = 8;
const REQUEST_LIMIT: Duration = Duration::from_secs(19 * 60);

/// Runtime ceilings for the router. The default reproduces the production
/// constants; [`Limits::benchmark`] lifts them for isolated load runs.
#[derive(Clone, Copy, Debug)]
struct Limits {
    /// Maximum concurrent cloud dispatches (production: `MAX_CLOUD`).
    pub cloud_cap: usize,
    /// Cloud starts per second (production: 20).
    pub starts_per_second: f64,
    pub pacing_burst: u32,
    /// Concurrent request-body uploads (production: 32).
    pub max_uploads: usize,
    /// Bytes of upload body buffered across all requests (production: 1 GiB).
    pub upload_bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            cloud_cap: ai_deals_core::core::MAX_CLOUD,
            starts_per_second: 20.0,
            pacing_burst: 1,
            max_uploads: ingress::MAX_UPLOADS,
            upload_bytes: UPLOAD_BYTES,
        }
    }
}

impl Limits {
    /// Opt-in ceilings for isolated benchmark runs; production never uses
    /// these.
    pub fn benchmark() -> Self {
        Self {
            cloud_cap: ai_deals_core::core::MAX_CLOUD_CEILING,
            starts_per_second: 1_000.0,
            pacing_burst: ai_deals_core::core::MAX_CLOUD_CEILING as u32,
            max_uploads: ai_deals_core::core::MAX_CLOUD_CEILING,
            upload_bytes: (16_u64 << 30).min(tokio::sync::Semaphore::MAX_PERMITS as u64) as usize,
        }
    }
}

pub struct Reply {
    pub status: StatusCode,
    pub retry_after: Option<Duration>,
    pub content_type: Option<HeaderValue>,
    pub seller: Option<SellerId>,
    pub truncated: Option<HeaderValue>,
    pub request_id: Option<HeaderValue>,
    pub stream: BoxStream<'static, io::Result<Bytes>>,
}

pub fn upstream_ids(headers: &HeaderMap) -> (Option<HeaderValue>, Option<HeaderValue>) {
    (
        headers.get("x-si-truncated").cloned(),
        headers
            .get("x-request-id")
            .cloned()
            .or_else(|| headers.get("x-si-request-id").cloned()),
    )
}

pub trait Upstream: Clone + Send + Sync + 'static {
    fn send(
        &self,
        outbound: plan::Outbound<'_>,
    ) -> impl Future<Output = std::result::Result<Reply, Cause>> + Send;
}

#[derive(Clone)]
pub struct ReqwestUpstream(pub reqwest::Client);

fn price_header(price: Micro) -> String {
    let micros = price.get();
    format!("{}.{:06}", micros / 1_000_000, micros % 1_000_000)
}

impl Upstream for ReqwestUpstream {
    async fn send(&self, outbound: plan::Outbound<'_>) -> std::result::Result<Reply, Cause> {
        let mut request = self
            .0
            .post(outbound.url.as_ref())
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::ACCEPT_ENCODING, "identity")
            .body(match outbound.body {
                plan::SegmentedBody::Single(data) => reqwest::Body::from(data),
                split => reqwest::Body::wrap(split),
            });
        if let Some((input, output)) = outbound.unused_prices {
            request = request
                .header("x-max-input-price", price_header(input))
                .header("x-max-output-price", price_header(output))
                .header(header::USER_AGENT, "billion-token-router/2.0");
            if let Some(session) = outbound.unused_session {
                request = request.header("x-session-id", session);
            }
        }
        if let Some(key) = outbound.bearer {
            request = request.bearer_auth(key);
        }
        let response = request.send().await.map_err(|e| plan::cause(&e))?;
        let encoded = scrub::is_encoded(response.headers());
        if encoded && response.status().is_success() {
            return Err(Cause::Stream);
        }
        let (truncated, request_id) = upstream_ids(response.headers());
        Ok(Reply {
            status: response.status(),
            retry_after: retry::retry_after(response.headers()),
            content_type: response.headers().get(header::CONTENT_TYPE).cloned(),
            seller: plan::seller(response.headers()),
            truncated,
            request_id,
            stream: if encoded {
                futures_util::stream::once(std::future::ready(Ok(unreadable()))).boxed()
            } else {
                response
                    .bytes_stream()
                    .map(|chunk| chunk.map_err(|e| io::Error::other(e.to_string())))
                    .boxed()
            },
        })
    }
}

fn unreadable() -> Bytes {
    plan::error_json(
        "upstream_error",
        "billion-token-router: the seller's error was compressed and could not be read",
    )
    .to_string()
    .into()
}

struct Ledger {
    core: Core,
    flow: flow::Flow,
    feedback: [cloud::Feedback; Venue::ALL.len()],
    demand: Arc<Notify>,
    rearm: Arc<Notify>,
    // The core deadline the tick loop sleeps toward.
    armed: Option<Millis>,
    inbox: HashMap<RequestId, mpsc::Sender<Effect>>,
    effects: Vec<Effect>,
}

struct Hub<U> {
    limits: Limits,
    ledger: Mutex<Ledger>,
    diagnostics: telemetry::Diagnostics,
    traces: trace::Traces,
    upstream: U,
    http: reqwest::Client,
    next: AtomicU64,
    drain: Drain,
    // The first books poll completed; standalone Auto may fall back to local.
    ready: CancellationToken,
    // A usable books beat is required before supervised cloud-only traffic.
    supervisor_ready: CancellationToken,
    epoch: Millis,
    boot: Instant,
    broker: Option<crate::durable::Client>,
    checkpoint_lock: tokio::sync::Mutex<()>,
}

#[derive(Clone)]
struct Shell<U> {
    hub: Arc<Hub<U>>,
    tuning: Arc<Tuning>,
    uploads: ingress::Uploads,
    redactor: Redactor,
    main: Option<blake3::Hash>,
}

impl<U> Hub<U> {
    fn at(&self) -> Millis {
        self.epoch
            .after(self.boot.elapsed().as_millis().min(i64::MAX as u128) as i64)
    }

    fn apply(&self, input: Input) {
        if let Input::Books(beat) = input {
            let previous = self.with(|ledger| {
                let old = ledger
                    .core
                    .replace_books(self.at(), beat, &mut ledger.effects);
                ledger.flush();
                old
            });
            drop(previous);
        } else {
            self.with(|l| l.step(self.at(), input));
        }
    }

    fn with<T>(&self, f: impl FnOnce(&mut Ledger) -> T) -> T {
        f(&mut self.ledger.lock())
    }

    async fn checkpoint(&self) -> anyhow::Result<()> {
        let Some(broker) = &self.broker else {
            return Ok(());
        };
        let _serial = self.checkpoint_lock.lock().await;
        let saved = self.with(|ledger| recovery::snapshot(&ledger.core, self.at()));
        recovery::checkpoint(broker, saved).await
    }
}

impl Ledger {
    fn step(&mut self, at: Millis, input: Input) {
        if matches!(input, Input::Arrive(_)) {
            self.flow.record(at, false);
        }
        self.core.step(at, input, &mut self.effects);
        self.flush();
    }

    fn flush(&mut self) {
        if self.core.needs_permit() {
            self.demand.notify_one();
        }
        // A permit is kept while the timer is busy, so an earlier deadline is never lost.
        if let Some(next) = self.core.alarm()
            && self.armed.is_none_or(|armed| next < armed)
        {
            self.armed = Some(next);
            self.rearm.notify_one();
        }
        for effect in self.effects.drain(..) {
            match effect {
                Effect::Dispatch { id, .. } | Effect::Reject { id, .. } => {
                    if let Some(tx) = self.inbox.get(&id)
                        && let Err(e) = tx.try_send(effect)
                    {
                        elog!("billion-token-router: dropped effect for {}: {e}", id.get());
                    }
                }
                Effect::Overcharge {
                    model,
                    seller,
                    charged,
                    limit,
                } => elog!(
                    "billion-token-router: OVERCHARGE {model} via {seller:?}: charged {} > limit {} micro-dollars; keeping model",
                    charged.get(),
                    limit.get()
                ),
            }
        }
    }
}

struct Lease<U> {
    hub: Arc<Hub<U>>,
    id: RequestId,
    deadline: Instant,
    _active: tokio::sync::OwnedSemaphorePermit,
}

impl<U> Drop for Lease<U> {
    fn drop(&mut self) {
        let id = self.id;
        self.hub.with(|l| {
            l.inbox.remove(&id);
            l.step(self.hub.at(), Input::Cancelled { id });
        });
    }
}

struct Committed {
    status: StatusCode,
    content_type: Option<HeaderValue>,
    seller: Option<SellerId>,
    truncated: Option<HeaderValue>,
    request_id: Option<HeaderValue>,
    head: Bytes,
    exchange: Exchange,
    rest: BoxStream<'static, io::Result<Bytes>>,
    permit: Option<crate::durable::Permit>,
}

type Bill = (Option<SellerId>, Usage);

struct FailureDetail {
    status: StatusCode,
    body: Bytes,
    throttled: Option<Venue>,
}

enum Outcome {
    Revoked,
    Committed(Box<Committed>),
    Uncertain(Cause, Option<Bill>),
    Failed(Cause, Option<FailureDetail>, Option<Bill>, Option<SellerId>),
    Durable(anyhow::Error),
}

fn attributed(attempt: &Attempt, seller: Option<SellerId>) -> Option<SellerId> {
    seller.or_else(|| match attempt {
        Attempt::Cloud(route) if route.sellers.len() == 1 => route.ids().next().cloned(),
        Attempt::Cloud(_) => None,
        Attempt::Local(_) => None,
    })
}

// A paid attempt whose outcome is unknown is never replayed.
fn failure_outcome(
    step: Step,
    paid: bool,
    throttled: Option<Venue>,
    seller: Option<SellerId>,
) -> Outcome {
    // Only a failure can end an uncommitted exchange.
    let Step::Fail(failure) = step else {
        return Outcome::Failed(Cause::Stream, None, None, seller);
    };
    // A local reply cut off before its verdict owes nothing.
    let bill = failure
        .bill
        .filter(|_| paid || failure.detail.is_some())
        .map(|usage| (seller.clone(), usage));
    if paid && failure.unknown {
        return Outcome::Uncertain(failure.cause, bill);
    }
    let detail = failure.detail.and_then(|(status, body)| {
        Some(FailureDetail {
            status: StatusCode::from_u16(status).ok()?,
            body: body.into(),
            throttled,
        })
    });
    Outcome::Failed(failure.cause, detail, bill, seller)
}

// Bills what a scanned reply showed if the request is dropped before its verdict.
struct Scanning<'a, U> {
    exchange: &'a mut Exchange,
    lease: Option<&'a Lease<U>>,
    seller: &'a Option<SellerId>,
}

impl<U> Drop for Scanning<'_, U> {
    fn drop(&mut self) {
        if let Some(lease) = self.lease
            && let Some(usage) = self.exchange.unsettled()
        {
            lease.hub.apply(Input::Billed {
                id: lease.id,
                seller: self.seller.clone(),
                usage,
            });
        }
    }
}

// Feed the reply until the exchange decides, keeping the chunk that settled it.
async fn read_verdict(
    stream: &mut BoxStream<'static, io::Result<Bytes>>,
    exchange: &mut Exchange,
) -> (Step, Bytes) {
    loop {
        let step = match stream.next().await {
            Some(Ok(chunk)) => match exchange.feed(Event::Chunk(&chunk)) {
                Step::Wait => continue,
                step => return (step, chunk),
            },
            Some(Err(_)) => exchange.feed(Event::Broken),
            None => exchange.feed(Event::End),
        };
        return (step, Bytes::new());
    }
}

async fn settle_permit(
    permit: Option<crate::durable::Permit>,
    completed: bool,
    usage: Option<Usage>,
) -> anyhow::Result<()> {
    if let Some(permit) = permit {
        if completed {
            permit.complete(recovery::completion(usage)).await?;
        } else {
            permit.fail(recovery::failure(true, usage)).await?;
        }
    }
    Ok(())
}

async fn settle_failure(permit: Option<crate::durable::Permit>, outcome: Outcome) -> Outcome {
    let (unknown, usage) = match &outcome {
        Outcome::Uncertain(_, bill) => (true, bill.as_ref().map(|(_, usage)| *usage)),
        Outcome::Failed(_, _, bill, _) => (false, bill.as_ref().map(|(_, usage)| *usage)),
        _ => return outcome,
    };
    if let Some(permit) = permit
        && let Err(error) = permit.fail(recovery::failure(unknown, usage)).await
    {
        return Outcome::Durable(error);
    }
    outcome
}

async fn attempt<U: Upstream>(
    lease: &Lease<U>,
    body: &Request<'_>,
    dispatch: &Dispatch,
    headers: &HeaderMap,
    tuning: &Tuning,
    queued: &mut Option<Instant>,
) -> Outcome {
    let hub = &lease.hub;
    let id = lease.id;
    let outbound = plan::outbound(dispatch, headers, tuning, body);
    let venue = match &dispatch.attempt {
        Attempt::Cloud(route) => Some(route.venue),
        Attempt::Local(_) => None,
    };
    let configured = venue.filter(|venue| {
        let stored = match venue {
            Venue::Surplus => tuning.surplus_key.as_deref(),
            Venue::UnusedMarket => tuning.unused_key.as_deref(),
        };
        stored.is_some() && stored == outbound.bearer
    });
    let cloud = venue.is_some();
    if venue.is_some_and(|venue| !hub.allow_start(id, venue)) {
        return Outcome::Revoked;
    }
    if let Some(start) = queued.take() {
        let delay = start.elapsed();
        hub.with(|l| l.flow.dispatched(delay));
    }
    // One deadline covers everything until the reply proves itself.
    let first = lease
        .deadline
        .min(Instant::now() + plan::first_wait(dispatch, tuning));
    let mut exchange = Exchange::new(body.stream);
    let permit = match &hub.broker {
        Some(broker) => {
            match tokio::time::timeout_at(
                first,
                broker.acquire(recovery::intent(id, dispatch, body, headers)),
            )
            .await
            {
                Ok(Ok(permit)) => Some(permit),
                Ok(Err(error)) => return Outcome::Durable(error),
                Err(_) => {
                    return failure_outcome(exchange.feed(Event::Expired), cloud, None, None);
                }
            }
        }
        None => None,
    };
    if Instant::now() >= first {
        return settle_failure(
            permit,
            failure_outcome(exchange.feed(Event::Expired), cloud, None, None),
        )
        .await;
    }
    let reply = match tokio::time::timeout_at(first, hub.upstream.send(outbound)).await {
        Ok(Ok(reply)) => reply,
        Ok(Err(cause)) => {
            let step = exchange.feed(Event::Unreachable(cause));
            return settle_failure(permit, failure_outcome(step, cloud, None, None)).await;
        }
        Err(_) => {
            return settle_failure(
                permit,
                failure_outcome(exchange.feed(Event::Expired), cloud, None, None),
            )
            .await;
        }
    };
    let payment_required = cloud && reply.status == StatusCode::PAYMENT_REQUIRED;
    if payment_required && let Some(venue) = configured {
        hub.pause_credits(venue);
    }
    let mut throttled = venue.filter(|&venue| {
        reply.status == StatusCode::TOO_MANY_REQUESTS
            && hub.throttled(venue, reply.status, reply.retry_after)
    });
    exchange.feed(Event::Head {
        status: reply.status.as_u16(),
    });
    if body.stream && reply.status.is_success() {
        exchange.lend(
            TAIL_CACHE
                .try_with(std::cell::Cell::take)
                .unwrap_or_default(),
        );
    }
    let mut stream = reply.stream;
    let scanning = Scanning {
        exchange: &mut exchange,
        lease: cloud.then_some(lease),
        seller: &reply.seller,
    };
    let read = read_verdict(&mut stream, scanning.exchange);
    let verdict = if payment_required {
        read.now_or_never()
    } else {
        tokio::time::timeout_at(first, read).await.ok()
    };
    let (step, chunk) = match verdict {
        Some(verdict) => verdict,
        None => (scanning.exchange.feed(Event::Expired), Bytes::new()),
    };
    drop(scanning);
    match step {
        Step::Commit { head, leftover } => {
            if leftover > 0 {
                let past_window = chunk.slice(chunk.len() - leftover..);
                stream = futures_util::stream::once(std::future::ready(Ok(past_window)))
                    .chain(stream)
                    .boxed();
            }
            Outcome::Committed(Box::new(Committed {
                status: reply.status,
                content_type: reply.content_type,
                seller: reply.seller,
                truncated: reply.truncated,
                request_id: reply.request_id,
                head: head.into(),
                exchange,
                rest: stream,
                permit,
            }))
        }
        mut step => {
            if let Some(venue) = venue
                && let Step::Fail(Failure {
                    cause,
                    detail: Some((_, detail)),
                    ..
                }) = &mut step
            {
                if *cause == Cause::Status(429)
                    && let Some(kind) = cloud::limit_kind(detail)
                {
                    hub.with(|l| l.feedback[venue.index()].record_limit(kind));
                }
                if payment_required {
                    if detail.trim_ascii().is_empty() {
                        *detail = plan::error_json(
                            "insufficient_credits",
                            "billion-token-router: upstream payment required",
                        )
                        .to_string()
                        .into_bytes();
                    }
                } else if ai_deals_core::wire::credit_exhausted(detail) {
                    if let Some(venue) = configured {
                        hub.pause_credits(venue);
                    }
                    *cause = Cause::Status(402);
                    throttled = None;
                } else if reply.status == StatusCode::OK && *cause == Cause::Status(429) {
                    throttled = hub
                        .throttled(venue, StatusCode::TOO_MANY_REQUESTS, reply.retry_after)
                        .then_some(venue);
                } else if matches!(reply.status.as_u16(), 503 | 529)
                    || (reply.status == StatusCode::OK && matches!(cause, Cause::Status(503 | 529)))
                {
                    throttled = hub
                        .service_unavailable(
                            &dispatch.attempt,
                            reply.seller.as_ref(),
                            reply.retry_after,
                            detail,
                        )
                        .then_some(venue);
                }
            }
            settle_failure(
                permit,
                failure_outcome(step, cloud, throttled, reply.seller),
            )
            .await
        }
    }
}

thread_local! {
    static TAIL_CACHE: std::cell::Cell<Tail> = std::cell::Cell::new(Tail::default());
}

struct Relay<U> {
    lease: Lease<U>,
    head: Option<Bytes>,
    rest: BoxStream<'static, io::Result<Bytes>>,
    exchange: Exchange,
    idle: Duration,
    surplus: bool,
    scrub: scrub::Stream,
    permit: Option<crate::durable::Permit>,
}

fn unresolved(id: RequestId, surplus: bool, usage: Option<&Usage>) {
    if surplus && usage.is_none_or(|u| u.charged.is_none()) {
        elog!(
            "billion-token-router: cloud commit {} without buyer_cost_micro",
            id.get()
        );
    }
}

impl<U> Drop for Relay<U> {
    fn drop(&mut self) {
        // The client left mid-relay: bill what the tail shows, if anything.
        if self.exchange.open() {
            let id = self.lease.id;
            let usage = self.exchange.finish();
            self.lease.hub.traces.usage(id, usage);
            self.lease.hub.traces.stream_end(id, false);
            unresolved(id, self.surplus, usage.as_ref());
            if usage.is_some() {
                self.lease.hub.apply(Input::Finished { id, usage });
            }
        }
        let tail = self.exchange.reclaim();
        let _ = TAIL_CACHE.try_with(|cache| cache.set(tail));
    }
}

impl<U: Upstream> Relay<U> {
    async fn finish(&mut self) -> anyhow::Result<()> {
        let completed = self
            .exchange
            .tail()
            .is_some_and(|tail| tail.completed() && !tail.failed());
        self.settle(completed).await
    }

    async fn fail(&mut self) -> anyhow::Result<()> {
        self.settle(false).await
    }

    async fn settle(&mut self, completed: bool) -> anyhow::Result<()> {
        let id = self.lease.id;
        let usage = self.exchange.finish();
        self.lease.hub.traces.usage(id, usage);
        self.lease.hub.traces.stream_end(id, completed);
        unresolved(id, self.surplus, usage.as_ref());
        self.lease.hub.apply(Input::Finished { id, usage });
        let settlement = settle_permit(self.permit.take(), completed, usage).await;
        let checkpoint = self.lease.hub.checkpoint().await;
        settlement.and(checkpoint)?;
        if completed {
            self.lease
                .hub
                .with(|l| l.flow.record(self.lease.hub.at(), true));
        }
        Ok(())
    }

    async fn next(&mut self) -> Option<io::Result<Bytes>> {
        loop {
            if let Some(head) = self.head.take() {
                let out = self.scrub.push(&head);
                if !out.is_empty() {
                    return Some(Ok(out));
                }
                continue;
            }
            let tail = self.exchange.tail()?;
            if tail.terminated() {
                if tail.failed() {
                    self.lease
                        .hub
                        .diagnostics
                        .stream_failed(self.lease.id, telemetry::Direction::Upstream);
                }
                return None;
            }
            let until = self.lease.deadline.min(Instant::now() + self.idle);
            match tokio::time::timeout_at(until, self.rest.next()).await {
                Ok(Some(Ok(chunk))) => {
                    self.exchange.feed(Event::Chunk(&chunk));
                    let out = self.scrub.push(&chunk);
                    if !out.is_empty() {
                        return Some(Ok(out));
                    }
                }
                Ok(None) => {
                    let tail = self.exchange.tail()?;
                    if tail.failed() {
                        self.lease
                            .hub
                            .diagnostics
                            .stream_failed(self.lease.id, telemetry::Direction::Upstream);
                        return None;
                    } else if tail.completed() {
                        return None;
                    }
                    return Some(Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "missing stream terminator",
                    )));
                }
                Ok(Some(Err(_))) | Err(_) => {
                    return Some(Err(io::Error::other("upstream stream ended early")));
                }
            }
        }
    }

    async fn forward(
        mut self,
        tx: mpsc::Sender<io::Result<Bytes>>,
        frames: std::collections::VecDeque<io::Result<Bytes>>,
    ) {
        let Ok(terminal) = tx.reserve().await else {
            return;
        };
        for frame in frames {
            if tx.send(frame).await.is_err() {
                return;
            }
        }
        let (error, direction) = loop {
            let item = tokio::select! {
                biased;
                _ = tx.closed() => return,
                item = self.next() => item,
            };
            let chunk = match item {
                None => {
                    let tail = self.scrub.finish();
                    if !tail.is_empty() {
                        let remaining = self
                            .lease
                            .deadline
                            .saturating_duration_since(Instant::now());
                        if remaining.is_zero() {
                            break (
                                io::Error::new(io::ErrorKind::TimedOut, "request deadline"),
                                telemetry::Direction::Deadline,
                            );
                        }
                        match tx.send_timeout(Ok(tail), self.idle.min(remaining)).await {
                            Ok(()) => (),
                            Err(mpsc::error::SendTimeoutError::Closed(_)) => return,
                            Err(mpsc::error::SendTimeoutError::Timeout(_)) => {
                                break (
                                    io::Error::new(io::ErrorKind::TimedOut, "downstream stalled"),
                                    telemetry::Direction::Downstream,
                                );
                            }
                        }
                    }
                    if let Err(error) = self.finish().await {
                        terminal.send(Err(relay_error(error)));
                    }
                    return;
                }
                Some(Err(e)) => break (e, telemetry::Direction::Upstream),
                Some(Ok(bytes)) => bytes,
            };
            let remaining = self
                .lease
                .deadline
                .saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break (
                    io::Error::new(io::ErrorKind::TimedOut, "request deadline"),
                    telemetry::Direction::Deadline,
                );
            }
            let blocked = match tx.try_send(Ok(chunk)) {
                Ok(()) => continue,
                Err(mpsc::error::TrySendError::Closed(_)) => return,
                Err(mpsc::error::TrySendError::Full(item)) => item,
            };
            match tx.send_timeout(blocked, self.idle.min(remaining)).await {
                Ok(()) => (),
                Err(mpsc::error::SendTimeoutError::Closed(_)) => return,
                Err(mpsc::error::SendTimeoutError::Timeout(_)) => {
                    break (
                        io::Error::new(io::ErrorKind::TimedOut, "downstream stalled"),
                        telemetry::Direction::Downstream,
                    );
                }
            }
        };
        let direction = if Instant::now() >= self.lease.deadline {
            telemetry::Direction::Deadline
        } else {
            direction
        };
        self.lease
            .hub
            .diagnostics
            .stream_failed(self.lease.id, direction);
        let error = match self.fail().await {
            Ok(()) => error,
            Err(durable) => relay_error(durable),
        };
        terminal.send(Err(error));
    }

    async fn body(mut self) -> Body {
        let mut frames = std::collections::VecDeque::new();
        let mut bytes = 0;
        while frames.len() < RELAY_BUFFER
            && bytes < 32 * 1024
            && Instant::now() < self.lease.deadline
        {
            match self.next().now_or_never() {
                Some(Some(Ok(chunk))) => {
                    bytes += chunk.len();
                    frames.push_back(Ok(chunk));
                }
                Some(None) => {
                    let tail = self.scrub.finish();
                    if !tail.is_empty() {
                        frames.push_back(Ok(tail));
                    }
                    if let Err(error) = self.finish().await {
                        frames.push_back(Err(relay_error(error)));
                    }
                    return Body::new(FusedRelay(frames));
                }
                Some(Some(Err(error))) => {
                    self.lease
                        .hub
                        .diagnostics
                        .stream_failed(self.lease.id, telemetry::Direction::Upstream);
                    if let Err(durable) = self.fail().await {
                        frames.push_back(Err(relay_error(durable)));
                    }
                    frames.push_back(Err(error));
                    return Body::new(FusedRelay(frames));
                }
                None => break,
            }
        }
        if let Some(failed) = self
            .exchange
            .tail()
            .filter(|t| t.terminated())
            .map(Tail::failed)
        {
            if failed {
                self.lease
                    .hub
                    .diagnostics
                    .stream_failed(self.lease.id, telemetry::Direction::Upstream);
            }
            let tail = self.scrub.finish();
            if !tail.is_empty() {
                frames.push_back(Ok(tail));
            }
            if let Err(error) = self.finish().await {
                frames.push_back(Err(relay_error(error)));
            }
            return Body::new(FusedRelay(frames));
        }
        let (tx, rx) = mpsc::channel(RELAY_BUFFER + 1);
        tokio::spawn(self.forward(tx, frames));
        Body::from_stream(futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        }))
    }
}

fn relay_error(error: anyhow::Error) -> io::Error {
    elog!("billion-token-router: durable attempt settlement failed: {error:#}");
    io::Error::other("durable attempt settlement failed")
}

struct FusedRelay(std::collections::VecDeque<io::Result<Bytes>>);

impl http_body::Body for FusedRelay {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<io::Result<http_body::Frame<Bytes>>>> {
        std::task::Poll::Ready(
            self.0
                .pop_front()
                .map(|item| item.map(http_body::Frame::data)),
        )
    }
}

async fn respond<U: Upstream>(
    lease: Lease<U>,
    dispatch: &Dispatch,
    mut up: Committed,
    tuning: &Tuning,
    redactor: &Redactor,
) -> Response {
    let id = lease.id;
    let seller = attributed(&dispatch.attempt, up.seller);
    let route = plan::route_label(dispatch, seller.as_ref());
    let surplus =
        matches!(&dispatch.attempt, Attempt::Cloud(route) if route.venue == Venue::Surplus);
    lease.hub.with(|l| {
        if let Attempt::Cloud(route) = &dispatch.attempt {
            let backlogged = l.core.venue_backlogged(lease.hub.at(), route.venue);
            l.feedback[route.venue.index()].committed(backlogged);
        }
        l.step(lease.hub.at(), Input::Committed { id, seller });
    });
    if let Err(error) = lease.hub.checkpoint().await {
        return durable_error(error);
    }
    let mut redacted = false;
    let body = if up.exchange.tail().is_some() {
        Relay {
            lease,
            head: Some(up.head),
            rest: up.rest,
            exchange: up.exchange,
            idle: tuning.idle,
            surplus,
            scrub: scrub::Stream::new(redactor.clone()),
            permit: up.permit,
        }
        .body()
        .await
    } else {
        let usage = up.exchange.finish();
        lease.hub.traces.usage(id, usage);
        unresolved(id, surplus, usage.as_ref());
        lease.hub.apply(Input::Finished { id, usage });
        let settlement = settle_permit(up.permit, true, usage).await;
        let checkpoint = lease.hub.checkpoint().await;
        if let Err(error) = settlement.and(checkpoint) {
            return durable_error(error);
        }
        match redactor.body(up.head.clone(), ()).await {
            Ok((scrubbed, ())) => {
                redacted = scrubbed.is_some();
                lease.hub.with(|l| l.flow.record(lease.hub.at(), true));
                Body::from(scrubbed.unwrap_or(up.head))
            }
            Err(_) => return unscrubbed(),
        }
    };
    let mut response = (up.status, body).into_response();
    let headers = response.headers_mut();
    if let Some(ct) = up.content_type.and_then(|v| redactor.header(v)) {
        headers.insert(header::CONTENT_TYPE, ct);
    }
    if redacted {
        mark_reply(headers);
    }
    for (name, value) in [
        ("x-ai-deals-route", HeaderValue::from_str(&route).ok()),
        ("x-si-truncated", up.truncated),
        ("x-request-id", up.request_id),
    ] {
        if let Some(value) = value.and_then(|v| redactor.header(v)) {
            headers.insert(name, value);
        }
    }
    response
}

fn mark_reply(headers: &mut HeaderMap) {
    headers.insert(REDACTED, HeaderValue::from_static("response"));
}

fn unscrubbed() -> Response {
    error(
        StatusCode::INTERNAL_SERVER_ERROR,
        "redaction_failed",
        "billion-token-router: body withheld, it could not be scanned for secrets",
    )
}

fn error(status: StatusCode, kind: &str, message: &str) -> Response {
    (status, axum::Json(plan::error_json(kind, message))).into_response()
}

fn durable_error(cause: anyhow::Error) -> Response {
    elog!("billion-token-router: durable attempt failed closed: {cause:#}");
    error(
        StatusCode::SERVICE_UNAVAILABLE,
        "durable_unavailable",
        "billion-token-router: durable attempt broker unavailable; request not replayed",
    )
}

fn refused(refusal: Refusal, context: Tokens) -> Response {
    let r = plan::refusal(refusal, context);
    let mut response = (r.status, axum::Json(r.body)).into_response();
    if r.retry_after {
        response
            .headers_mut()
            .insert(header::RETRY_AFTER, HeaderValue::from_static("5"));
    }
    response
}

async fn end_session<U: Upstream>(State(shell): State<Shell<U>>, headers: HeaderMap) -> StatusCode {
    let Some(session) = plan::session(&headers) else {
        return StatusCode::BAD_REQUEST;
    };
    shell.hub.apply(Input::SessionEnded(session));
    StatusCode::NO_CONTENT
}

fn unavailable(local_request: bool, missing_credentials: bool) -> Response {
    if !local_request {
        return error(
            StatusCode::SERVICE_UNAVAILABLE,
            "cloud_unavailable",
            "billion-token-router: no eligible cloud route available; local models are disabled",
        );
    }
    if missing_credentials {
        return error(
            StatusCode::UNAUTHORIZED,
            "missing_credentials",
            "billion-token-router: Auto requires cloud credentials while local models are disabled",
        );
    }
    error(
        StatusCode::BAD_REQUEST,
        "local_disabled",
        "billion-token-router: local models are disabled; use Auto with cloud credentials",
    )
}

impl<U> Hub<U> {
    fn pause_credits(&self, venue: Venue) {
        self.with(|l| {
            l.core.pause_venue_credits(
                venue,
                self.at(),
                ai_deals_core::core::CREDIT_PAUSE_MS,
                &mut l.effects,
            );
            l.flush();
        });
    }

    async fn failed(
        &self,
        id: RequestId,
        cause: Cause,
        seller: Option<SellerId>,
        backoff: &mut Option<backon::ExponentialBackoff>,
    ) -> anyhow::Result<()> {
        if !matches!(
            cause,
            Cause::Status(408 | 500..=599) | Cause::Connect | Cause::Stream | Cause::Timeout
        ) {
            self.apply(Input::Failed { id, cause, seller });
            return self.checkpoint().await;
        }
        let deferred = self.with(|l| {
            let retry = l
                .core
                .defer_failure(self.at(), id, cause, seller, &mut l.effects);
            l.flush();
            retry
        });
        self.checkpoint().await?;
        if deferred {
            retry::wait(backoff).await;
            self.with(|l| {
                l.core.retry_ready(self.at(), id, &mut l.effects);
                l.flush();
            });
        }
        Ok(())
    }
}

async fn chat<U: Upstream>(
    shell: &Shell<U>,
    id: RequestId,
    pin: Option<Extension<Gpu>>,
    mut headers: HeaderMap,
    upload_body: Body,
) -> Response {
    let deadline = Instant::now() + REQUEST_LIMIT;
    let active = match shell.hub.drain.enter() {
        Ok(guard) => guard,
        Err(drain::Admission::Draining) => return Drain::unavailable(),
        Err(drain::Admission::Full) => return refused(Refusal::Busy, Tokens::new(0)),
    };
    if scrub::is_encoded(&headers) {
        return error(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "unsupported_encoding",
            "billion-token-router: send the request body without Content-Encoding",
        );
    }
    let (raw, bytes) = match ingress::admit(shell.uploads.clone(), upload_body).await {
        Ok(upload) => upload,
        Err(e) => return ingress::failure(e),
    };
    let redactor = shell.redactor.for_client(&headers);
    let Ok((scrubbed, _bytes)) = redactor.body(raw.clone(), bytes).await else {
        return unscrubbed();
    };
    let redacted = scrubbed.is_some();
    let raw = scrubbed.unwrap_or(raw);
    let body = match Request::parse_shared(&raw) {
        Ok(b) => b,
        Err(e) => {
            return error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                &e.to_string(),
            );
        }
    };
    if !tiers::authorize(
        shell.main.as_ref(),
        &mut headers,
        body.lane,
        pin.is_some(),
        &shell.tuning,
    ) {
        return error(
            StatusCode::FORBIDDEN,
            "forbidden",
            "billion-token-router: request is not authorized for this tier",
        );
    }
    let lease = Lease {
        hub: Arc::clone(&shell.hub),
        id,
        _active: active,
        deadline,
    };
    let work = execute(shell, lease, pin, &headers, &body, raw.len(), &redactor);
    let mut response = match tokio::time::timeout_at(deadline, work).await {
        Ok(response) => response,
        Err(_) => error(
            StatusCode::GATEWAY_TIMEOUT,
            "timeout",
            "billion-token-router: request deadline reached",
        ),
    };
    if redacted {
        let headers = response.headers_mut();
        let sides = if headers.contains_key(REDACTED) {
            "request, response"
        } else {
            "request"
        };
        headers.insert(REDACTED, HeaderValue::from_static(sides));
    }
    response
}

async fn execute<U: Upstream>(
    shell: &Shell<U>,
    lease: Lease<U>,
    pin: Option<Extension<Gpu>>,
    headers: &HeaderMap,
    body: &Request<'_>,
    len: usize,
    redactor: &Redactor,
) -> Response {
    let id = lease.id;
    let (tx, mut rx) = mpsc::channel(1);
    let (context, estimate) = plan::request_context(headers, body, len);
    let mut arrival = plan::arrival_with_context(id, headers, body, context.tokens);
    arrival.blocked_venues = plan::blocked_venues(headers, &shell.tuning);
    let incompatible = pin.is_none()
        && arrival.blocked_venues & Venue::UnusedMarket.bit() == 0
        && arrival.lane != Lane::Local
        && !body.unused_compatible();
    if incompatible {
        arrival.blocked_venues |= Venue::UnusedMarket.bit();
    }
    arrival.independent_credits = plan::independent_credits(headers, &shell.tuning);
    if let Some(Extension(gpu)) = pin {
        arrival.lane = Lane::Pinned(gpu);
        arrival.only = None;
    }
    shell.hub.traces.admit(
        id,
        arrival.lane,
        body.stream,
        arrival.blocked_venues,
        incompatible,
    );
    shell.hub.traces.context(id, headers, context, estimate);
    let local_request = matches!(arrival.lane, Lane::Local | Lane::Pinned(_));
    if !local_request {
        let _ = tokio::time::timeout(plan::recv_wait(), shell.hub.ready.cancelled()).await;
    }
    let mut queued = Some(Instant::now());
    shell.hub.with(|l| {
        l.inbox.insert(id, tx);
        l.step(shell.hub.at(), Input::Arrive(arrival));
    });
    let mut last: Option<FailureDetail> = None;
    let mut backoff = None;
    let mut failures = 0;
    let deadline = lease
        .deadline
        .min(tokio::time::Instant::now() + plan::recv_wait());
    while failures < MAX_STEPS && tokio::time::Instant::now() < deadline {
        let Ok(Some(effect)) = tokio::time::timeout_at(deadline, rx.recv()).await else {
            break;
        };
        let Effect::Dispatch { dispatch, .. } = effect else {
            if let Effect::Reject { refusal, .. } = effect {
                if refusal == Refusal::Exhausted {
                    if let Some(detail) = last {
                        let Ok((scrubbed, ())) = redactor.body(detail.body.clone(), ()).await
                        else {
                            return unscrubbed();
                        };
                        let redacted = scrubbed.is_some();
                        let mut response = (
                            detail.status,
                            [(header::CONTENT_TYPE, "application/json")],
                            scrubbed.unwrap_or(detail.body),
                        )
                            .into_response();
                        if redacted {
                            mark_reply(response.headers_mut());
                        }
                        if let Some(venue) = detail.throttled {
                            shell.hub.retry_hint(venue, &mut response);
                        }
                        return response;
                    }
                    if shell.tuning.no_local {
                        return unavailable(
                            local_request,
                            pin.is_none() && body.lane == Lane::Auto,
                        );
                    }
                }
                shell
                    .hub
                    .traces
                    .refusal(id, refusal, context.tokens, context.source);
                if refusal == Refusal::Context {
                    let mut r = plan::refusal(refusal, context.tokens);
                    r.body["error"]["detail"] = serde_json::json!({
                        "context_source": context.source,
                        "context_tokens": context.tokens.get(),
                        "context_estimate": estimate.get(),
                        "context_limit": plan::CONTEXT_LIMIT,
                        "remaining_context": ai_deals_core::core::remaining_context(context.tokens.get()),
                    });
                    return (r.status, axum::Json(r.body)).into_response();
                }
                return refused(refusal, context.tokens);
            }
            continue;
        };
        if !plan::within_tier_cap(body, &dispatch) {
            return error(
                StatusCode::FORBIDDEN,
                "tier_cap_exceeded",
                "billion-token-router: route exceeds the request tier's output cap",
            );
        }
        let started = Instant::now();
        let outcome = attempt(&lease, body, &dispatch, headers, &shell.tuning, &mut queued).await;
        let elapsed = started.elapsed();
        shell.hub.traces.attempt(id, &dispatch, elapsed, &outcome);
        shell
            .hub
            .diagnostics
            .attempt(&dispatch.attempt, &outcome, elapsed);
        match outcome {
            Outcome::Revoked => {
                shell.hub.with(|l| {
                    l.core.revoke_cloud(shell.hub.at(), id, &mut l.effects);
                    l.flush();
                });
                if let Err(error) = shell.hub.checkpoint().await {
                    return durable_error(error);
                }
            }
            Outcome::Committed(up) => {
                return respond(lease, &dispatch, *up, &shell.tuning, redactor).await;
            }
            Outcome::Uncertain(cause, bill) => {
                shell.hub.failed_attempt(id, &dispatch.attempt, cause);
                if let Some((seller, usage)) = bill {
                    shell.hub.apply(Input::Billed { id, seller, usage });
                }
                if let Err(error) = shell.hub.checkpoint().await {
                    return durable_error(error);
                }
                let status = if cause == Cause::Timeout {
                    StatusCode::GATEWAY_TIMEOUT
                } else {
                    StatusCode::BAD_GATEWAY
                };
                return error(
                    status,
                    "outcome_unknown",
                    "billion-token-router: cloud outcome unknown; request not replayed",
                );
            }
            Outcome::Durable(cause) => return durable_error(cause),
            Outcome::Failed(cause, detail, bill, seller) => {
                shell.hub.failed_attempt(id, &dispatch.attempt, cause);
                last = detail.or(last);
                if let Some((seller, usage)) = bill {
                    shell.hub.apply(Input::Billed { id, seller, usage });
                }
                failures += 1;
                if let Err(error) = shell.hub.failed(id, cause, seller, &mut backoff).await {
                    return durable_error(error);
                }
            }
        }
    }
    drop(lease);
    error(
        StatusCode::GATEWAY_TIMEOUT,
        "timeout",
        "billion-token-router: no route completed",
    )
}

async fn ready<U: Upstream>(State(shell): State<Shell<U>>) -> StatusCode {
    if shell.hub.supervisor_ready.is_cancelled() {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

async fn models<U: Upstream>(State(shell): State<Shell<U>>) -> Response {
    let model = |id: &str| {
        serde_json::json!({
            "id": id,
            "object": "model",
            "owned_by": "ai-deals",
            "context_window": ai_deals_core::core::WINDOW,
            "max_input_tokens": plan::CONTEXT_LIMIT,
            "max_output_tokens": ai_deals_core::core::REPLY,
        })
    };
    let mut data = vec![model("auto")];
    if !shell.tuning.no_local {
        data.push(model("economy"));
        data.push(model("local"));
    }
    axum::Json(serde_json::json!({"object":"list","data":data})).into_response()
}

#[derive(Clone)]
enum Scores {
    Disk(PathBuf),
    Live(watch::Receiver<Arc<Benchmarks>>),
}

fn finish_books_poll<U>(hub: &Hub<U>, tuning: &Tuning, result: anyhow::Result<Heartbeat>) {
    match result {
        Ok(beat) => {
            let ready = !tuning.no_local || !beat.markets().is_empty();
            hub.apply(Input::Books(beat));
            hub.ready.cancel();
            if ready {
                hub.supervisor_ready.cancel();
            }
        }
        Err(e) => {
            elog!("billion-token-router: books unavailable: {e:#}");
            hub.ready.cancel();
            if !tuning.no_local {
                hub.supervisor_ready.cancel();
            }
        }
    }
}

async fn poll_books<U: Upstream>(hub: &Hub<U>, mut scores: Scores, tuning: &Tuning, seeded: bool) {
    let mut cache = SpeedCache::default();
    let start = tokio::time::Instant::now();
    let mut every = tokio::time::interval_at(
        if seeded { start + tuning.poll } else { start },
        tuning.poll,
    );
    every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        let result = match &mut scores {
            Scores::Disk(dir) => {
                every.tick().await;
                heartbeat::poll_venues_at(
                    &hub.http,
                    dir,
                    &mut cache,
                    &tuning.surplus,
                    tuning.unused.as_deref(),
                    Some(hub.at()),
                )
                .await
            }
            Scores::Live(rx) => {
                tokio::select! {
                    _ = every.tick() => (),
                    changed = rx.changed() => {
                        if changed.is_err() { return; }
                        every.reset();
                    }
                }
                let snapshot = Arc::clone(&rx.borrow_and_update());
                tokio::select! {
                    biased;
                    changed = rx.changed() => {
                        if changed.is_err() { return; }
                        every.reset_immediately();
                        continue;
                    }
                    beat = heartbeat::with_scores_venues_at(&hub.http, &snapshot, &mut cache, &tuning.surplus, tuning.unused.as_deref(), Some(hub.at())) => beat,
                }
            }
        };
        finish_books_poll(hub, tuning, result);
    }
}

// Sleeps until the core's next deadline, waking early when an earlier one appears.
async fn tick<U: Upstream>(hub: &Hub<U>, tuning: &Tuning, rearm: &Notify) {
    loop {
        let wait = hub.with(|l| {
            l.armed = l.core.alarm();
            l.armed.map_or(tuning.tick, |at| {
                Duration::from_millis(at.since(hub.at()).max(0).unsigned_abs()).min(tuning.tick)
            })
        });
        tokio::select! {
            () = tokio::time::sleep(wait) => hub.with(|ledger| {
                ledger.step(hub.at(), Input::Tick);
                if ledger.inbox.is_empty() && ledger.inbox.capacity() > 256 {
                    ledger.inbox = HashMap::new();
                }
            }),
            () = rearm.notified() => (),
        }
    }
}

#[cfg(test)]
fn new_hub_limited<U>(
    http: reqwest::Client,
    upstream: U,
    no_local: bool,
    limits: Limits,
) -> anyhow::Result<Arc<Hub<U>>> {
    new_hub_with_broker(http, upstream, no_local, limits, None)
}

fn new_hub_with_broker<U>(
    http: reqwest::Client,
    upstream: U,
    no_local: bool,
    limits: Limits,
    broker: Option<crate::durable::Client>,
) -> anyhow::Result<Arc<Hub<U>>> {
    let core = Core::paced(no_local).with_cloud_cap(limits.cloud_cap);
    let feedback = std::array::from_fn(|_| cloud::Feedback::new(&limits));
    Ok(Arc::new(Hub {
        limits,
        drain: Drain::new(),
        ready: CancellationToken::new(),
        supervisor_ready: CancellationToken::new(),
        epoch: now(),
        boot: Instant::now(),
        diagnostics: telemetry::Diagnostics::default(),
        traces: trace::Traces::new(broker.as_ref().map(crate::durable::Client::history_client)),
        ledger: Mutex::new(Ledger {
            core,
            flow: flow::Flow::default(),
            feedback,
            demand: Arc::new(Notify::new()),
            rearm: Arc::new(Notify::new()),
            armed: None,
            inbox: HashMap::new(),
            effects: Vec::with_capacity(16),
        }),
        upstream,
        http,
        next: AtomicU64::new(1),
        broker,
        checkpoint_lock: tokio::sync::Mutex::new(()),
    }))
}

pub fn app<U: Upstream>(
    dir: PathBuf,
    http: reqwest::Client,
    upstream: U,
    tuning: Tuning,
    books: Option<Heartbeat>,
) -> anyhow::Result<(Router, impl Future<Output = ()>, Drain)> {
    build_app(
        Scores::Disk(dir),
        http,
        upstream,
        tuning,
        books,
        Limits::default(),
    )
}

/// Same surface as [`app`], but with the opt-in benchmark ceilings from
/// [`Limits::benchmark`] instead of the production constants.
pub fn benchmark_app<U: Upstream>(
    dir: PathBuf,
    http: reqwest::Client,
    upstream: U,
    tuning: Tuning,
    books: Option<Heartbeat>,
) -> anyhow::Result<(Router, impl Future<Output = ()>, Drain)> {
    build_app(
        Scores::Disk(dir),
        http,
        upstream,
        tuning,
        books,
        Limits::benchmark(),
    )
}

struct BuildOptions {
    limits: Limits,
    broker: Option<crate::durable::Client>,
    recovered: Option<RecoverySnapshot>,
    redactor: Redactor,
    main: Option<blake3::Hash>,
}

fn build_app<U: Upstream>(
    scores: Scores,
    http: reqwest::Client,
    upstream: U,
    tuning: Tuning,
    books: Option<Heartbeat>,
    limits: Limits,
) -> anyhow::Result<(Router, impl Future<Output = ()>, Drain)> {
    let redactor = Redactor::from_env_with_secrets(
        tuning.redaction,
        tuning.surplus_key.iter().chain(&tuning.unused_key).cloned(),
    )?;
    build_redacted_app(
        scores,
        http,
        upstream,
        tuning,
        books,
        BuildOptions {
            limits,
            broker: None,
            recovered: None,
            redactor,
            main: None,
        },
    )
}

/// Build an application whose attempts and recovery state use a durable broker.
pub async fn app_with_broker<U: Upstream>(
    dir: PathBuf,
    http: reqwest::Client,
    upstream: U,
    tuning: Tuning,
    books: Option<Heartbeat>,
    broker: crate::durable::Client,
) -> anyhow::Result<(Router, impl Future<Output = ()>, Drain)> {
    app_with_broker_and_main(dir, http, upstream, tuning, books, broker, None).await
}

/// Build a broker-backed application with an optional Main capability key.
pub async fn app_with_broker_and_main<U: Upstream>(
    dir: PathBuf,
    http: reqwest::Client,
    upstream: U,
    tuning: Tuning,
    books: Option<Heartbeat>,
    broker: crate::durable::Client,
    main_key: Option<String>,
) -> anyhow::Result<(Router, impl Future<Output = ()>, Drain)> {
    let snapshot = recovery::load(&broker).await?;
    let main = tiers::capability(main_key.as_deref());
    let redactor = Redactor::from_env_with_secrets(
        tuning.redaction,
        tuning
            .surplus_key
            .iter()
            .chain(&tuning.unused_key)
            .chain(main_key.iter())
            .cloned(),
    )?;
    build_redacted_app(
        Scores::Disk(dir),
        http,
        upstream,
        tuning,
        books,
        BuildOptions {
            limits: Limits::default(),
            broker: Some(broker),
            recovered: Some(snapshot),
            redactor,
            main,
        },
    )
}

fn build_redacted_app<U: Upstream>(
    scores: Scores,
    http: reqwest::Client,
    upstream: U,
    tuning: Tuning,
    books: Option<Heartbeat>,
    options: BuildOptions,
) -> anyhow::Result<(Router, impl Future<Output = ()>, Drain)> {
    let BuildOptions {
        limits,
        broker,
        recovered,
        redactor,
        main,
    } = options;
    let hub = new_hub_with_broker(http, upstream, tuning.no_local, limits, broker)?;
    if let Some(snapshot) = recovered {
        let at = hub.at();
        hub.with(|ledger| {
            recovery::restore(&mut ledger.core, at, snapshot, &mut ledger.effects)?;
            ledger.flush();
            Ok::<(), anyhow::Error>(())
        })?;
    }
    telemetry::start_history(&hub);
    let drain = hub.drain.clone();
    let (demand, rearm) = hub.with(|l| (Arc::clone(&l.demand), Arc::clone(&l.rearm)));
    let seeded = books.is_some();
    if let Some(beat) = books {
        finish_books_poll(&hub, &tuning, Ok(beat));
    }
    let tuning = Arc::new(tuning);
    let background = {
        let hub = Arc::clone(&hub);
        let tuning = Arc::clone(&tuning);
        async move {
            let books = {
                let hub = Arc::clone(&hub);
                let tuning = Arc::clone(&tuning);
                async move {
                    crate::actors::supervise("books", move || {
                        let hub = Arc::clone(&hub);
                        let scores = scores.clone();
                        let tuning = Arc::clone(&tuning);
                        async move { poll_books(&hub, scores, &tuning, seeded).await }
                    })
                    .await;
                }
            };
            tokio::join!(
                books,
                tick(&hub, &tuning, &rearm),
                cloud::run(&hub, &demand)
            );
        }
    };
    let shell = Shell {
        uploads: ingress::uploads_with(&hub.limits),
        redactor,
        hub,
        tuning,
        main,
    };
    let router = Router::new()
        .route("/v1/chat/completions", post(telemetry::chat::<U>))
        .route(
            "/gpu/5090/v1/chat/completions",
            post(telemetry::chat::<U>).layer(Extension(Gpu::Rtx5090)),
        )
        .route(
            "/gpu/3090/v1/chat/completions",
            post(telemetry::chat::<U>).layer(Extension(Gpu::Rtx3090)),
        )
        .route("/v1/session", delete(end_session::<U>))
        .route("/v1/models", get(models::<U>))
        .route("/status", get(cloud::status::<U>))
        .route("/status.json", get(cloud::status_json::<U>))
        .route("/metrics", get(telemetry::metrics::<U>))
        .route("/logs", get(telemetry::logs::<U>))
        .route("/diagnostics/requests/{pid}/{id}", get(trace::request::<U>))
        .route("/diagnostics/history/{kind}", get(trace::history::<U>))
        .route("/internal/ready", get(ready::<U>))
        .layer(DefaultBodyLimit::max(ai_deals_core::wire::MAX_BODY))
        .with_state(shell);
    Ok((router, background, drain))
}

pub async fn run<F: Future<Output = ()>>(
    addr: &str,
    no_local: bool,
    redaction: scrub::Policy,
    http: reqwest::Client,
    scores: watch::Receiver<Arc<Benchmarks>>,
    scanner: F,
) -> anyhow::Result<()> {
    let (surplus_key, unused_key) = credentials::load().await;
    let main_key = credentials::main_key().await;
    let main = tiers::capability(main_key.as_deref());
    let raw = surplus_key
        .iter()
        .chain(&unused_key)
        .chain(main_key.iter())
        .cloned();
    scrub::init_logs_with_secrets(redaction, raw.clone())?;
    let redactor = Redactor::from_env_with_secrets(redaction, raw)?;
    let surplus_key = credentials::usable(surplus_key, Venue::Surplus);
    let unused_key = credentials::usable(unused_key, Venue::UnusedMarket);
    elog!(
        "billion-token-router: configured credentials surplus={} unused-market={}",
        surplus_key.is_some(),
        unused_key.is_some(),
    );
    let worker_socket = std::env::var_os("BTR_WORKER_SOCKET").map(PathBuf::from);
    let broker_socket = std::env::var_os("BTR_BROKER_SOCKET").map(PathBuf::from);
    let sockets = match (worker_socket, broker_socket) {
        (Some(worker), Some(broker)) => Some((worker, broker)),
        (None, None) => None,
        _ => anyhow::bail!("BTR_WORKER_SOCKET and BTR_BROKER_SOCKET must be set together"),
    };
    let tuning = Tuning {
        no_local,
        redaction,
        unused: Some(crate::UNUSED.to_owned()),
        surplus_key,
        unused_key,
        ..Tuning::default()
    };
    if let Some((worker, broker_socket)) = sockets {
        let listener = tokio::net::UnixListener::bind(&worker)?;
        let broker = crate::durable::Client::new(broker_socket);
        let snapshot = recovery::load(&broker).await?;
        let (router, background, drain) = build_redacted_app(
            Scores::Live(scores),
            http.clone(),
            ReqwestUpstream(http),
            tuning,
            None,
            BuildOptions {
                limits: Limits::default(),
                broker: Some(broker),
                recovered: Some(snapshot),
                redactor,
                main,
            },
        )?;
        let background = tokio::spawn(background);
        elog!(
            "billion-token-router: routing on unix://{}/v1",
            worker.display()
        );
        let served = tokio::select! {
            result = drain.serve(listener, router) => result,
            () = scanner => Err(io::Error::other("scanner stopped unexpectedly")),
        };
        background.abort();
        return Ok(served?);
    }
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let (router, background, drain) = build_redacted_app(
        Scores::Live(scores),
        http.clone(),
        ReqwestUpstream(http),
        tuning,
        None,
        BuildOptions {
            limits: Limits::default(),
            broker: None,
            recovered: None,
            redactor,
            main,
        },
    )?;
    let background = tokio::spawn(background);
    elog!("billion-token-router: routing on http://{addr}/v1");
    let served = tokio::select! {
        result = drain.serve(listener, router) => result,
        () = scanner => Err(io::Error::other("scanner stopped unexpectedly")),
    };
    background.abort();
    Ok(served?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ai_deals_core::{
        book::{Heartbeat, Market, Pick, Route, Speeds},
        domain::{Floor, Gpu, Micro, ModelId, Score, SellerId},
    };

    #[tokio::test]
    async fn fresh_scores_reach_routing_before_the_next_market_tick() -> anyhow::Result<()> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let tuning = Tuning {
            surplus: format!("http://{}", listener.local_addr()?),
            poll: Duration::from_secs(300),
            ..Tuning::default()
        };
        let catalog = Router::new().route("/api/markets", get(async || r#"{"markets":[]}"#));
        let http = crate::net::client().no_proxy().build()?;
        let hub = new_hub_limited(http.clone(), ReqwestUpstream(http), true, Limits::default())?;
        let (tx, rx) = watch::channel(Arc::new(Benchmarks::default()));
        let scenario = async {
            assert_eq!(hub.snapshot(hub.at()).router.local, None);
            let scores: Benchmarks = serde_json::from_value(serde_json::json!({
                "updated": now().get() as f64 / 1000.0 - 1.0,
                "scores": {"qwen4-35b-a3b": {
                    "score":24.0, "effort":"max", "name":"Qwen4 35B A3B Max", "creator":"Alibaba"
                }}
            }))?;
            tx.send_replace(Arc::new(scores));
            hub.ready.cancelled().await;
            loop {
                if let Some(score) = hub.snapshot(hub.at()).router.local {
                    assert_eq!(score, "24.0");
                    return Ok::<_, anyhow::Error>(());
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        tokio::select! {
            result = axum::serve(listener, catalog) => anyhow::bail!("catalog stopped: {result:?}"),
            () = poll_books(&hub, Scores::Live(rx), &tuning, false) => anyhow::bail!("poll stopped"),
            result = tokio::time::timeout(Duration::from_secs(2), scenario) => result?,
        }
    }

    async fn serve_mock(seller: Router) -> anyhow::Result<std::net::SocketAddr> {
        let seller_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let seller_addr = seller_listener.local_addr()?;
        tokio::spawn(async move {
            let _ = axum::serve(seller_listener, seller).await;
        });
        let at = now();
        let offer = serde_json::from_value(serde_json::json!({
            "provider_id": "mockseller",
            "healthy": true,
            "available": true,
            "pricing_mode": "per_token",
            "direct_input_per_1m": 100_000,
            "direct_output_per_1m": 500_000,
            "effective_input_per_1m": 20_000,
            "effective_output_per_1m": 10_000
        }))?;
        let market = Market::new(
            ModelId::try_from("glm-5.4")?,
            Score::try_from(50.0)?,
            at,
            &[offer],
            &Speeds::new(),
            at,
        )?;
        let beat = Heartbeat::new(at, Score::try_from(24.0)?, vec![market]);
        let http = crate::net::client().no_proxy().build()?;
        let (scores_tx, scores_rx) = watch::channel(Arc::new(Benchmarks::default()));
        drop(scores_tx);
        let (router, background, _drain) = build_app(
            Scores::Live(scores_rx),
            http.clone(),
            ReqwestUpstream(http),
            Tuning {
                surplus: format!("http://{seller_addr}"),
                no_local: true,
                ..Tuning::default()
            },
            Some(beat),
            Limits::default(),
        )?;
        tokio::spawn(background);
        let router_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let router_addr = router_listener.local_addr()?;
        tokio::spawn(async move {
            let _ = axum::serve(router_listener, router).await;
        });
        Ok(router_addr)
    }

    #[tokio::test]
    async fn secrets_are_scrubbed_in_both_directions_of_a_live_chat() -> anyhow::Result<()> {
        // `ghp_` plus 36 alphanumerics and `sk-ant-api03-` plus 20 characters,
        // the shapes the built-in patterns recognise.
        const GHP: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
        const ANT: &str = "QQQQQQQQQQQQQQQQQQQQ";
        const KEY: &str = "sk-live-e2e-0123456789abcdef";
        const OTHER: &str = "opaque-second-credential";

        type Captured = Arc<Mutex<Option<(String, String)>>>;
        let captured: Captured = Arc::new(Mutex::new(None));
        async fn capture(
            headers: HeaderMap,
            Extension(sink): Extension<Captured>,
            body: Bytes,
        ) -> impl IntoResponse {
            let auth = headers
                .get(header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default()
                .to_owned();
            let body = String::from_utf8_lossy(&body).into_owned();
            *sink.lock() = Some((body, auth));
            // Split both an Anthropic key and the opaque client bearer across
            // two SSE chunks (head and rest) so chunk-boundary scrubbing is
            // exercised end to end.
            let chunk1 = Bytes::from(format!(
                "data: {{\"choices\":[{{\"delta\":{{\"content\":\"leaked sk-ant-api03-{}",
                &ANT[..10]
            ));
            let chunk2 = Bytes::from(format!(
                "{} and {KEY} now \"}}}}]}}\n\n\
                 data: {{\"choices\":[{{\"delta\":{{\"content\":\"ghp_AAAAAAAAAA\"}}}}]}}\n\n\
                 data: {{\"choices\":[{{\"delta\":{{\"content\":\"AAAAAAAAAAAAAAAAAAAAAAAAAA\"}}}}]}}\n\n\
                 data: {{\"choices\":[{{\"delta\":{{\"content\":\" bob@example.com\"}}}}]}}\n\n\
                 data: {{\"choices\":[],\"usage\":{{\"prompt_tokens\":9,\"completion_tokens\":3,\"buyer_cost_micro\":17}}}}\n\n\
                 data: [DONE]\n\n",
                &ANT[10..]
            ));
            (
                [(header::CONTENT_TYPE, "text/event-stream")],
                axum::body::Body::from_stream(futures_util::stream::iter([
                    Ok::<_, std::io::Error>(chunk1),
                    Ok::<_, std::io::Error>(chunk2),
                ])),
            )
        }
        let surplus = Router::new()
            .route("/{*path}", post(capture))
            .layer(Extension(Arc::clone(&captured)));
        let router_addr = serve_mock(surplus).await?;

        let reply = reqwest::Client::new()
            .post(format!("http://{router_addr}/v1/chat/completions"))
            .header("Authorization", format!("Bearer {KEY}"))
            .header("x-api-key", OTHER)
            .header(header::CONTENT_TYPE, "application/json")
            .body(
                serde_json::json!({
                    "model": "auto",
                    "stream": true,
                    "messages": [{"role": "user", "content": format!(
                        "key ghp_{GHP} password=hunter2secret and {KEY} and sk-ant-api03-{ANT} and {OTHER} for bob@example.com"
                    )}]
                })
                .to_string(),
            )
            .send()
            .await?;
        let status = reply.status().as_u16();
        assert_eq!(reply.headers()["x-ai-deals-redacted"], "request");
        let text = reply.text().await?;
        assert_eq!(status, 200, "chat failed: {text}");
        for secret in ["ghp_", "AAAAAAAA", "hunter2secret", KEY, "sk-ant-api03-"] {
            assert!(
                !text.contains(secret),
                "{secret} survived into the reply: {text}"
            );
        }
        assert!(text.contains("bob@example.com"), "{text}");
        assert!(
            text.contains("**redacted**"),
            "reply was not redacted: {text}"
        );

        let (outbound, auth) = captured
            .lock()
            .clone()
            .ok_or_else(|| anyhow::anyhow!("the seller was never called"))?;
        assert_eq!(auth, format!("Bearer {KEY}"));
        for secret in ["ghp_", "hunter2secret", KEY, "sk-ant-api03-", OTHER] {
            assert!(
                !outbound.contains(secret),
                "{secret} survived into the forwarded body: {outbound}"
            );
        }
        assert!(outbound.contains("bob@example.com"), "{outbound}");
        assert!(
            outbound.contains("**redacted**"),
            "forwarded body was not redacted: {outbound}"
        );
        let parsed: serde_json::Value = serde_json::from_str(&outbound)?;
        assert_eq!(parsed["stream"], serde_json::json!(true));

        captured.lock().take();
        let encoded = reqwest::Client::new()
            .post(format!("http://{router_addr}/v1/chat/completions"))
            .header("Authorization", format!("Bearer {KEY}"))
            .header(header::CONTENT_ENCODING, "gzip")
            .body("compressed")
            .send()
            .await?;
        assert_eq!(encoded.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
        assert!(captured.lock().is_none());
        Ok(())
    }

    #[tokio::test]
    async fn buffered_replies_are_scrubbed_and_stay_valid_json() -> anyhow::Result<()> {
        const GHP: &str = "ghp_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
        const BEARER: &str = "e2e-buffered-8f2c6d41a9";
        async fn completion() -> axum::response::Response {
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                axum::Json(serde_json::json!({
                    "id": "chatcmpl-e2e-buffered",
                    "object": "chat.completion",
                    "model": "glm-5.4",
                    "choices": [{
                        "message": {
                            "role": "assistant",
                            "content": format!("leaked {GHP} plus {BEARER} and keep")
                        },
                        "finish_reason": "stop"
                    }],
                    "usage": {"prompt_tokens": 7, "completion_tokens": 11, "buyer_cost_micro": 2}
                })),
            )
                .into_response()
        }
        let seller = Router::new().route("/{*path}", post(completion));
        let router_addr = serve_mock(seller).await?;
        let reply = reqwest::Client::new()
            .post(format!("http://{router_addr}/v1/chat/completions"))
            .header("Authorization", format!("Bearer {BEARER}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(
                serde_json::json!({
                    "model": "auto",
                    "stream": false,
                    "messages": [{"role": "user", "content": "hello keep"}]
                })
                .to_string(),
            )
            .send()
            .await?;
        assert_eq!(reply.status(), StatusCode::OK);
        let text = reply.text().await?;
        let parsed: serde_json::Value = serde_json::from_str(&text)?;
        let content = parsed["choices"][0]["message"]["content"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("reply lost its content: {text}"))?;
        assert!(content.contains("**redacted**"), "{content}");
        assert!(content.contains("keep"), "{content}");
        assert!(!content.contains("ghp_"), "{content}");
        assert!(!content.contains(BEARER), "{content}");
        Ok(())
    }

    #[tokio::test]
    async fn upstream_error_bodies_are_scrubbed_when_the_router_gives_up() -> anyhow::Result<()> {
        const GHP: &str = "ghp_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
        const BEARER: &str = "e2e-errorbody-5b7e21c4";
        async fn failing() -> axum::response::Response {
            (
                StatusCode::BAD_GATEWAY,
                [(header::CONTENT_TYPE, "application/json")],
                axum::Json(serde_json::json!({
                    "error": {
                        "message": format!("upstream exploded carrying {GHP} and bearer {BEARER}"),
                        "type": "server_error",
                        "code": "upstream_exploded"
                    }
                })),
            )
                .into_response()
        }
        let seller = Router::new().route("/{*path}", post(failing));
        let router_addr = serve_mock(seller).await?;
        let reply = reqwest::Client::new()
            .post(format!("http://{router_addr}/v1/chat/completions"))
            .header("Authorization", format!("Bearer {BEARER}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(
                serde_json::json!({
                    "model": "auto",
                    "stream": false,
                    "messages": [{"role": "user", "content": "hello"}]
                })
                .to_string(),
            )
            .send()
            .await?;
        assert_eq!(reply.status(), StatusCode::BAD_GATEWAY);
        let text = reply.text().await?;
        assert!(text.contains("upstream exploded"), "{text}");
        assert!(text.contains("**redacted**"), "{text}");
        assert!(!text.contains("ghp_"), "{text}");
        assert!(!text.contains(BEARER), "{text}");
        Ok(())
    }

    #[tokio::test]
    async fn response_headers_carry_no_client_secrets() -> anyhow::Result<()> {
        const BEARER: &str = "e2e-header-7d41c9b2";
        const PLAIN: &str = "req-plain-0003";
        async fn reply(body: Bytes) -> axum::response::Response {
            let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
            let prompt = parsed["messages"][0]["content"]
                .as_str()
                .unwrap_or_default();
            let request_id = if prompt.contains("secret") {
                BEARER
            } else {
                PLAIN
            };
            let mut response = (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                axum::Json(serde_json::json!({
                    "choices": [{"message": {"role": "assistant", "content": "keep"}}],
                    "finish_reason": "stop",
                    "usage": {"prompt_tokens": 3, "completion_tokens": 5, "buyer_cost_micro": 2}
                })),
            )
                .into_response();
            response
                .headers_mut()
                .insert("x-request-id", HeaderValue::from_static(request_id));
            response
        }
        let seller = Router::new().route("/{*path}", post(reply));
        let router_addr = serve_mock(seller).await?;
        let client = reqwest::Client::new();
        let ask = |prompt: &str| {
            client
                .post(format!("http://{router_addr}/v1/chat/completions"))
                .header("Authorization", format!("Bearer {BEARER}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(
                    serde_json::json!({
                        "model": "auto",
                        "stream": false,
                        "messages": [{"role": "user", "content": prompt}]
                    })
                    .to_string(),
                )
                .send()
        };
        let leaked = ask("secret header case").await?;
        assert_eq!(leaked.status(), StatusCode::OK);
        assert!(
            leaked.headers().get("x-request-id").is_none(),
            "client secret echoed in response header"
        );
        let plain = ask("plain header case").await?;
        assert_eq!(plain.status(), StatusCode::OK);
        assert_eq!(
            plain.headers().get("x-request-id"),
            Some(&HeaderValue::from_static(PLAIN))
        );
        Ok(())
    }

    #[tokio::test]
    async fn clean_requests_reach_the_seller_unchanged() -> anyhow::Result<()> {
        const PROMPT: &str = "plain prompt with nothing hidden at all";
        const BEARER: &str = "e2e-clean-9c4a72f1";
        type Captured = Arc<Mutex<Option<String>>>;
        let captured: Captured = Arc::new(Mutex::new(None));
        async fn capture(
            Extension(sink): Extension<Captured>,
            body: Bytes,
        ) -> axum::response::Response {
            *sink.lock() = Some(String::from_utf8_lossy(&body).into_owned());
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                axum::Json(serde_json::json!({
                    "choices": [{"message": {"role": "assistant", "content": "keep"}}],
                    "finish_reason": "stop",
                    "usage": {"prompt_tokens": 3, "completion_tokens": 5, "buyer_cost_micro": 2}
                })),
            )
                .into_response()
        }
        let seller = Router::new()
            .route("/{*path}", post(capture))
            .layer(Extension(Arc::clone(&captured)));
        let router_addr = serve_mock(seller).await?;
        let reply = reqwest::Client::new()
            .post(format!("http://{router_addr}/v1/chat/completions"))
            .header("Authorization", format!("Bearer {BEARER}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(
                serde_json::json!({
                    "model": "auto",
                    "stream": false,
                    "messages": [{"role": "user", "content": PROMPT}]
                })
                .to_string(),
            )
            .send()
            .await?;
        assert_eq!(reply.status(), StatusCode::OK);
        assert!(reply.headers().get("x-ai-deals-redacted").is_none());
        let forwarded = captured
            .lock()
            .clone()
            .ok_or_else(|| anyhow::anyhow!("seller saw no request"))?;
        let parsed: serde_json::Value = serde_json::from_str(&forwarded)?;
        assert_eq!(parsed["messages"][0]["content"], serde_json::json!(PROMPT));
        assert_eq!(parsed["stream"], serde_json::json!(false));
        assert!(!forwarded.contains("**redacted**"), "{forwarded}");
        assert!(!forwarded.contains(BEARER), "{forwarded}");
        Ok(())
    }

    #[tokio::test]
    async fn an_encoded_upstream_reply_is_never_relayed() -> anyhow::Result<()> {
        async fn reply(uri: axum::http::Uri, headers: HeaderMap) -> impl IntoResponse {
            assert_eq!(headers[header::ACCEPT_ENCODING], "identity");
            let status = if uri.path() == "/ok" {
                StatusCode::OK
            } else {
                StatusCode::TOO_MANY_REQUESTS
            };
            (status, [(header::CONTENT_ENCODING, "gzip")], "opaque bytes")
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let server = Router::new().route("/{*path}", post(reply));
        tokio::spawn(async move {
            let _ = axum::serve(listener, server).await;
        });
        let upstream = ReqwestUpstream(crate::net::client().no_proxy().build()?);
        let send = |path: &str| {
            upstream.send(plan::Outbound {
                url: format!("http://{addr}/{path}").into(),
                body: plan::SegmentedBody::Single(b"{}".to_vec()),
                bearer: None,
                unused_prices: None,
                unused_session: None,
            })
        };
        assert!(matches!(send("ok").await, Err(Cause::Stream)));
        let mut limited = send("limited")
            .await
            .map_err(|cause| anyhow::anyhow!("{cause:?}"))?;
        assert_eq!(limited.status, StatusCode::TOO_MANY_REQUESTS);
        let mut body = Vec::new();
        while let Some(chunk) = limited.stream.next().await {
            body.extend_from_slice(&chunk?);
        }
        let body: serde_json::Value = serde_json::from_slice(&body)?;
        assert_eq!(body["error"]["type"], "upstream_error");
        Ok(())
    }

    async fn ask(router: std::net::SocketAddr, prompt: &str) -> anyhow::Result<reqwest::Response> {
        let body = serde_json::json!({
            "model": "auto",
            "stream": false,
            "messages": [{"role": "user", "content": prompt}]
        });
        Ok(reqwest::Client::new()
            .post(format!("http://{router}/v1/chat/completions"))
            .header("Authorization", "Bearer e2e-ask-4f81c2d7")
            .header(header::CONTENT_TYPE, "application/json")
            .body(body.to_string())
            .send()
            .await?)
    }

    #[tokio::test]
    async fn an_encoded_error_is_retried_like_a_plain_one_and_explained() -> anyhow::Result<()> {
        async fn calls(encoding: &'static str) -> anyhow::Result<(usize, serde_json::Value)> {
            let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let seen = Arc::clone(&count);
            let failing = move || {
                seen.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                std::future::ready((
                    StatusCode::BAD_GATEWAY,
                    [(header::CONTENT_ENCODING, encoding)],
                    r#"{"error":"plain"}"#,
                ))
            };
            let router = serve_mock(Router::new().route("/{*path}", post(failing))).await?;
            let reply = ask(router, "hello").await?;
            assert_eq!(reply.status(), StatusCode::BAD_GATEWAY);
            assert_eq!(reply.headers()[header::CONTENT_TYPE], "application/json");
            assert!(reply.headers().get("x-ai-deals-redacted").is_none());
            let body = serde_json::from_slice(&reply.bytes().await?)?;
            Ok((count.load(std::sync::atomic::Ordering::Relaxed), body))
        }
        let (plain, body) = calls("identity").await?;
        assert_eq!(body["error"], "plain");
        let (encoded, body) = calls("gzip").await?;
        assert_eq!(body["error"]["type"], "upstream_error");
        assert_eq!(encoded, plain);
        Ok(())
    }

    #[tokio::test]
    async fn the_redacted_header_names_every_changed_side() -> anyhow::Result<()> {
        const GHP: &str = "ghp_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
        async fn reply(body: Bytes) -> Response {
            let prompt = String::from_utf8_lossy(&body);
            let answer = if prompt.contains("leak") { GHP } else { "keep" };
            let status = if prompt.contains("fail") {
                StatusCode::BAD_GATEWAY
            } else {
                StatusCode::OK
            };
            let body = serde_json::json!({
                "choices": [{"message": {"role": "assistant", "content": answer}}],
                "usage": {"prompt_tokens": 3, "completion_tokens": 5, "buyer_cost_micro": 2}
            });
            (status, axum::Json(body)).into_response()
        }
        let router = serve_mock(Router::new().route("/{*path}", post(reply))).await?;
        for (prompt, expected) in [
            ("hello".to_owned(), None),
            (format!("hello {GHP}"), Some("request")),
            ("leak".to_owned(), Some("response")),
            (format!("leak {GHP}"), Some("request, response")),
            (format!("leak fail {GHP}"), Some("request, response")),
        ] {
            let reply = ask(router, &prompt).await?;
            let header = reply.headers().get("x-ai-deals-redacted").cloned();
            assert_eq!(header, expected.map(HeaderValue::from_static), "{prompt}");
        }
        Ok(())
    }

    fn seller(name: &str) -> SellerId {
        SellerId::try_from(name).unwrap()
    }

    fn cloud(sellers: &[&str]) -> Attempt {
        Attempt::Cloud(Arc::new(Route {
            venue: Venue::Surplus,
            model: ModelId::try_from("m").unwrap(),
            score: Score::try_from(50.0).unwrap(),
            floor: Floor::MAX,
            sellers: sellers
                .iter()
                .map(|s| Pick {
                    id: seller(s),
                    input: Micro::new(1),
                })
                .collect(),
            output: Micro::new(2),
        }))
    }

    #[test]
    fn attributed_prefers_header_then_single_seller() {
        assert_eq!(
            attributed(&cloud(&["s1", "s2"]), Some(seller("hx"))),
            Some(seller("hx"))
        );
        assert_eq!(attributed(&cloud(&["s1"]), None), Some(seller("s1")));
        assert_eq!(attributed(&cloud(&["s1", "s2"]), None), None);
        assert_eq!(attributed(&Attempt::Local(Gpu::Rtx5090), None), None);
    }

    #[test]
    fn upstream_ids_prefers_request_id_header() {
        let mut headers = HeaderMap::new();
        headers.insert("x-si-truncated", HeaderValue::from_static("true"));
        headers.insert("x-request-id", HeaderValue::from_static("req-1"));
        headers.insert("x-si-request-id", HeaderValue::from_static("req-2"));
        let (truncated, request_id) = upstream_ids(&headers);
        assert_eq!(truncated, Some(HeaderValue::from_static("true")));
        assert_eq!(request_id, Some(HeaderValue::from_static("req-1")));
        let mut fallback = HeaderMap::new();
        fallback.insert("x-si-request-id", HeaderValue::from_static("req-2"));
        assert_eq!(
            upstream_ids(&fallback),
            (None, Some(HeaderValue::from_static("req-2")))
        );
        assert_eq!(upstream_ids(&HeaderMap::new()), (None, None));
    }
}
