#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic)
)]

mod cloud;
mod drain;
#[cfg(test)]
mod grants;
mod ingress;
pub mod retry;
mod telemetry;
use crate::heartbeat::{self, SpeedCache, now};
use crate::net::{capped, client};
use crate::plan::{self, ERROR_BODY, FULL_BODY, Tuning};
use ai_deals_core::{
    book::Heartbeat,
    core::{Attempt, Cause, Core, Dispatch, Effect, Input, Lane, MAX_TRIED, Refusal, Usage},
    domain::{Gpu, Millis, RequestId, SellerId, Tokens},
    wire::{Body as Request, Precommit, Tail, Verdict, usage},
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
use drain::Drain;
use futures_util::{Stream, StreamExt, stream::BoxStream};
use parking_lot::Mutex;
use std::{
    collections::HashMap,
    future::Future,
    io,
    path::PathBuf,
    sync::{Arc, atomic::AtomicU64},
    time::Duration,
};
use tokio::sync::mpsc;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

pub const ADDR: &str = "127.0.0.1:11400";
const MAX_STEPS: usize = MAX_TRIED + 4;
const UPLOAD_BYTES: usize = 1024 * 1024 * 1024;
const RELAY_BUFFER: usize = 8;
const REQUEST_LIMIT: Duration = Duration::from_secs(19 * 60);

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

impl Upstream for ReqwestUpstream {
    async fn send(&self, outbound: plan::Outbound<'_>) -> std::result::Result<Reply, Cause> {
        let mut request = self
            .0
            .post(outbound.url.as_ref())
            .header(header::CONTENT_TYPE, "application/json")
            .body(outbound.body);
        if let Some(key) = outbound.bearer {
            request = request.bearer_auth(key);
        }
        let response = request.send().await.map_err(|e| plan::cause(&e))?;
        let (truncated, request_id) = upstream_ids(response.headers());
        Ok(Reply {
            status: response.status(),
            retry_after: retry::retry_after(response.headers()),
            content_type: response.headers().get(header::CONTENT_TYPE).cloned(),
            seller: plan::seller(response.headers()),
            truncated,
            request_id,
            stream: response
                .bytes_stream()
                .map(|chunk| chunk.map_err(|e| io::Error::other(e.to_string())))
                .boxed(),
        })
    }
}

struct Ledger {
    core: Core,
    feedback: cloud::Feedback,
    demand: Arc<tokio::sync::Notify>,
    inbox: HashMap<RequestId, mpsc::Sender<Effect>>,
    effects: Vec<Effect>,
}

struct Hub<U> {
    ledger: Mutex<Ledger>,
    limiter: ratewise::RateLimiter,
    diagnostics: telemetry::Diagnostics,
    upstream: U,
    http: reqwest::Client,
    next: AtomicU64,
    drain: Drain,
    ready: CancellationToken,
    epoch: Millis,
    boot: Instant,
}

#[derive(Clone)]
struct Shell<U> {
    hub: Arc<Hub<U>>,
    tuning: Arc<Tuning>,
    uploads: ingress::Uploads,
}

impl<U> Hub<U> {
    fn at(&self) -> Millis {
        self.epoch
            .after(self.boot.elapsed().as_millis().min(i64::MAX as u128) as i64)
    }

    fn apply(&self, input: Input) {
        self.with(|l| l.step(self.at(), input));
    }

    fn with<T>(&self, f: impl FnOnce(&mut Ledger) -> T) -> T {
        f(&mut self.ledger.lock())
    }
}

impl Ledger {
    fn step(&mut self, at: Millis, input: Input) {
        self.core.step(at, input, &mut self.effects);
        self.flush();
    }

    fn flush(&mut self) {
        if self.core.needs_permit() {
            self.demand.notify_one();
        }
        for effect in self.effects.drain(..) {
            match effect {
                Effect::Dispatch { id, .. } | Effect::Reject { id, .. } => {
                    if let Some(tx) = self.inbox.get(&id)
                        && let Err(e) = tx.try_send(effect)
                    {
                        eprintln!("ai-deals: dropped effect for {}: {e}", id.get());
                    }
                }
                Effect::Overcharge {
                    model,
                    seller,
                    charged,
                    limit,
                } => eprintln!(
                    "ai-deals: OVERCHARGE {model} via {seller:?}: charged {} > limit {} micro-dollars; rotating model",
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
    rest: Option<BoxStream<'static, io::Result<Bytes>>>,
}

type Bill = (Option<SellerId>, Usage);

struct FailureDetail {
    status: StatusCode,
    body: Bytes,
    throttled: bool,
}

impl FailureDetail {
    fn plain((status, body): (StatusCode, Bytes)) -> Self {
        Self {
            status,
            body,
            throttled: false,
        }
    }
}

enum Outcome {
    Revoked,
    Committed(Committed),
    Uncertain(Cause, Option<Bill>),
    Failed(Cause, Option<FailureDetail>, Option<Bill>, Option<SellerId>),
}

enum Decision {
    Commit(Bytes),
    Fail {
        cause: Cause,
        detail: Option<(StatusCode, Bytes)>,
        bill: Option<Bill>,
    },
}

impl std::fmt::Debug for Decision {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Decision::Commit(bytes) => f.debug_tuple("Commit").field(&bytes.len()).finish(),
            Decision::Fail {
                cause,
                detail,
                bill,
            } => f
                .debug_struct("Fail")
                .field("cause", cause)
                .field("detail", &detail.as_ref().map(|(status, _)| *status))
                .field("bill", &bill.as_ref().map(|(_, usage)| usage))
                .finish(),
        }
    }
}

fn classify(
    status: StatusCode,
    seller: Option<SellerId>,
    streaming: bool,
    bytes: Bytes,
    verdict: Option<Verdict>,
) -> Decision {
    if !status.is_success() {
        let bill = usage(&bytes).map(|u| (seller, u));
        return Decision::Fail {
            cause: Cause::Status(status.as_u16()),
            detail: Some((status, bytes)),
            bill,
        };
    }
    if streaming {
        return match verdict {
            Some(Verdict::Commit) => Decision::Commit(bytes),
            Some(Verdict::Failed) => {
                let bill = streamed_usage(&bytes).map(|u| (seller, u));
                Decision::Fail {
                    cause: Cause::Stream,
                    detail: Some((StatusCode::BAD_GATEWAY, bytes)),
                    bill,
                }
            }
            _ => Decision::Fail {
                cause: Cause::Stream,
                detail: None,
                bill: None,
            },
        };
    }
    if ai_deals_core::wire::classify(&bytes) == ai_deals_core::wire::Event::Visible {
        Decision::Commit(bytes)
    } else {
        let bill = usage(&bytes).map(|u| (seller, u));
        Decision::Fail {
            cause: Cause::Stream,
            detail: Some((StatusCode::BAD_GATEWAY, bytes)),
            bill,
        }
    }
}

fn attributed(attempt: &Attempt, seller: Option<SellerId>) -> Option<SellerId> {
    seller.or_else(|| match attempt {
        Attempt::Cloud(route) if route.sellers.len() == 1 => route.ids().next().cloned(),
        Attempt::Cloud(_) => None,
        Attempt::Local(_) => None,
    })
}

fn streamed_usage(bytes: &[u8]) -> Option<Usage> {
    let mut tail = Tail::default();
    tail.push(bytes);
    tail.usage()
}

async fn attempt<U: Upstream>(
    lease: &Lease<U>,
    body: &Request<'_>,
    dispatch: &Dispatch,
    headers: &HeaderMap,
    tuning: &Tuning,
) -> Outcome {
    let hub = &lease.hub;
    let id = lease.id;
    let mut outbound = plan::outbound(dispatch, headers, tuning);
    body.render(dispatch, &mut outbound.body);
    let cloud = matches!(dispatch.attempt, Attempt::Cloud(_));
    if cloud && !hub.allow_start(id) {
        return Outcome::Revoked;
    }
    let first = lease
        .deadline
        .min(Instant::now() + plan::first_wait(dispatch, tuning));
    let reply = match tokio::time::timeout_at(first, hub.upstream.send(outbound)).await {
        Ok(Ok(reply)) => reply,
        Ok(Err(cause @ (Cause::Timeout | Cause::Stream))) if cloud => {
            return Outcome::Uncertain(cause, None);
        }
        Err(_) if cloud => return Outcome::Uncertain(Cause::Timeout, None),
        Ok(Err(cause)) => {
            return Outcome::Failed(cause, None, None, None);
        }
        Err(_) => {
            return Outcome::Failed(Cause::Timeout, None, None, None);
        }
    };
    if !reply.status.is_success() {
        let limited = cloud
            && reply.status == StatusCode::TOO_MANY_REQUESTS
            && hub.throttled(reply.status, reply.retry_after);
        let detail = match tokio::time::timeout_at(first, capped(reply.stream, ERROR_BODY)).await {
            Ok(Ok(bytes)) => bytes,
            Ok(Err(_)) | Err(_) => Bytes::new(),
        };
        let throttled = limited
            || (reply.status == StatusCode::SERVICE_UNAVAILABLE
                && hub.service_unavailable(&dispatch.attempt, reply.retry_after, &detail));
        let seller = reply.seller.clone();
        return match classify(reply.status, seller, false, detail, None) {
            Decision::Commit(bytes) => Outcome::Committed(Committed {
                status: reply.status,
                content_type: reply.content_type,
                seller: reply.seller,
                truncated: reply.truncated,
                request_id: reply.request_id,
                head: bytes,
                rest: None,
            }),
            Decision::Fail {
                cause,
                detail,
                bill,
            } => Outcome::Failed(
                cause,
                detail.map(|(status, body)| FailureDetail {
                    status,
                    body,
                    throttled,
                }),
                bill,
                reply.seller,
            ),
        };
    }
    if body.stream {
        precommit(reply, cloud.then_some(lease), first).await
    } else {
        whole(reply, cloud, first).await
    }
}

async fn whole(reply: Reply, cloud: bool, first: Instant) -> Outcome {
    let bytes = match tokio::time::timeout_at(first, capped(reply.stream, FULL_BODY)).await {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(_)) if cloud => return Outcome::Uncertain(Cause::Stream, None),
        Err(_) if cloud => return Outcome::Uncertain(Cause::Timeout, None),
        Ok(Err(_)) => return Outcome::Failed(Cause::Stream, None, None, reply.seller),
        Err(_) => return Outcome::Failed(Cause::Timeout, None, None, reply.seller),
    };
    if cloud && ai_deals_core::wire::classify(&bytes) == ai_deals_core::wire::Event::Quiet {
        return Outcome::Uncertain(Cause::Stream, usage(&bytes).map(|u| (reply.seller, u)));
    }
    match classify(reply.status, reply.seller.clone(), false, bytes, None) {
        Decision::Commit(bytes) => Outcome::Committed(Committed {
            status: reply.status,
            content_type: reply.content_type,
            seller: reply.seller,
            truncated: reply.truncated,
            request_id: reply.request_id,
            head: bytes,
            rest: None,
        }),
        Decision::Fail {
            cause,
            detail,
            bill,
        } => Outcome::Failed(cause, detail.map(FailureDetail::plain), bill, reply.seller),
    }
}

struct PendingBill<'a, U> {
    lease: Option<&'a Lease<U>>,
    seller: &'a Option<SellerId>,
    pre: Precommit,
}

impl<U> Drop for PendingBill<'_, U> {
    fn drop(&mut self) {
        if let Some(lease) = self.lease
            && let Some(usage) = std::mem::take(&mut self.pre)
                .into_bytes()
                .split(|&b| b == b'\n')
                .rev()
                .filter_map(|line| line.strip_prefix(b"data:"))
                .find_map(usage)
        {
            lease.hub.apply(Input::Billed {
                id: lease.id,
                seller: self.seller.clone(),
                usage,
            });
        }
    }
}

async fn precommit<U>(reply: Reply, lease: Option<&Lease<U>>, first: Instant) -> Outcome {
    let mut stream = reply.stream;
    let mut pending = PendingBill {
        lease,
        seller: &reply.seller,
        pre: Precommit::default(),
    };
    let scan = async {
        while let Some(chunk) = stream.next().await {
            match pending.pre.push(&chunk.map_err(|_| Cause::Stream)?) {
                Verdict::Pending => (),
                Verdict::Commit => return Ok(Verdict::Commit),
                Verdict::Failed => return Ok(Verdict::Failed),
            }
        }
        Err(Cause::Stream)
    };
    let scanned = tokio::time::timeout_at(first, scan).await;
    let verdict = match scanned {
        Ok(Ok(v)) => Some(v),
        failure => {
            let cause = match failure {
                Ok(Err(cause)) => cause,
                _ => Cause::Timeout,
            };
            drop(pending);
            if lease.is_some() {
                return Outcome::Uncertain(cause, None);
            }
            return Outcome::Failed(cause, None, None, reply.seller);
        }
    };
    let pre = std::mem::take(&mut pending.pre);
    pending.lease = None;
    drop(pending);
    match classify(
        reply.status,
        reply.seller.clone(),
        true,
        Bytes::from(pre.into_bytes()),
        verdict,
    ) {
        Decision::Commit(bytes) => Outcome::Committed(Committed {
            status: reply.status,
            content_type: reply.content_type,
            seller: reply.seller,
            truncated: reply.truncated,
            request_id: reply.request_id,
            head: bytes,
            rest: Some(stream),
        }),
        Decision::Fail {
            cause,
            detail,
            bill,
        } => Outcome::Failed(cause, detail.map(FailureDetail::plain), bill, reply.seller),
    }
}

struct Relay<U> {
    lease: Lease<U>,
    head: Option<Bytes>,
    rest: Option<BoxStream<'static, io::Result<Bytes>>>,
    tail: Tail,
    idle: Duration,
    cloud: bool,
}

fn unresolved(id: RequestId, cloud: bool, usage: Option<&Usage>) {
    if cloud && usage.is_none_or(|u| u.charged.is_none()) {
        eprintln!(
            "ai-deals: cloud commit {} without buyer_cost_micro",
            id.get()
        );
    }
}

impl<U> Drop for Relay<U> {
    fn drop(&mut self) {
        if self.rest.take().is_none() {
            return;
        }
        let id = self.lease.id;
        let usage = self.tail.usage();
        unresolved(id, self.cloud, usage.as_ref());
        if usage.is_some() {
            self.lease.hub.apply(Input::Finished { id, usage });
        }
    }
}

impl<U: Upstream> Relay<U> {
    fn finish(&mut self) {
        let id = self.lease.id;
        let usage = self.tail.usage();
        unresolved(id, self.cloud, usage.as_ref());
        self.rest = None;
        self.lease.hub.apply(Input::Finished { id, usage });
    }

    async fn next(&mut self) -> Option<io::Result<Bytes>> {
        if let Some(head) = self.head.take() {
            return Some(Ok(head));
        }
        if self.tail.terminated() {
            if self.tail.failed() {
                self.lease
                    .hub
                    .diagnostics
                    .stream_failed(self.lease.id, telemetry::Direction::Upstream);
            }
            return None;
        }
        let stream = self.rest.as_mut()?;
        let until = self.lease.deadline.min(Instant::now() + self.idle);
        match tokio::time::timeout_at(until, stream.next()).await {
            Ok(Some(Ok(chunk))) => {
                self.tail.push(&chunk);
                Some(Ok(chunk))
            }
            Ok(None) if self.tail.failed() => {
                self.lease
                    .hub
                    .diagnostics
                    .stream_failed(self.lease.id, telemetry::Direction::Upstream);
                None
            }
            Ok(None) if self.tail.completed() => None,
            Ok(None) => Some(Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "missing stream terminator",
            ))),
            Ok(Some(Err(_))) | Err(_) => Some(Err(io::Error::other("upstream stream ended early"))),
        }
    }

    async fn forward(mut self, tx: mpsc::Sender<io::Result<Bytes>>) {
        let Ok(terminal) = tx.reserve().await else {
            return;
        };
        let (error, direction) = loop {
            let item = tokio::select! {
                biased;
                _ = tx.closed() => return,
                item = self.next() => item,
            };
            let chunk = match item {
                None => {
                    self.finish();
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
            match tx.send_timeout(Ok(chunk), self.idle.min(remaining)).await {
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
        self.finish();
        terminal.send(Err(error));
    }

    fn stream(mut self) -> impl Stream<Item = io::Result<Bytes>> + Send + 'static {
        if let Some(head) = &self.head {
            self.tail.push(head);
        }
        let (tx, rx) = mpsc::channel(RELAY_BUFFER + 1);
        tokio::spawn(self.forward(tx));
        futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        })
    }
}

fn respond<U: Upstream>(
    lease: Lease<U>,
    dispatch: &Dispatch,
    up: Committed,
    tuning: &Tuning,
) -> Response {
    let id = lease.id;
    let seller = attributed(&dispatch.attempt, up.seller);
    let route = plan::route_label(dispatch, seller.as_ref());
    let cloud = matches!(dispatch.attempt, Attempt::Cloud(_));
    lease.hub.with(|l| {
        if cloud {
            l.feedback.committed(&lease.hub.limiter);
        }
        l.step(lease.hub.at(), Input::Committed { id, seller });
    });
    let body = match up.rest {
        Some(rest) => Body::from_stream(
            Relay {
                lease,
                head: Some(up.head),
                rest: Some(rest),
                tail: Tail::default(),
                idle: tuning.idle,
                cloud,
            }
            .stream(),
        ),
        None => {
            let usage = usage(&up.head);
            unresolved(id, cloud, usage.as_ref());
            lease.hub.apply(Input::Finished { id, usage });
            Body::from(up.head)
        }
    };
    let mut response = (up.status, body).into_response();
    let headers = response.headers_mut();
    if let Some(ct) = up.content_type {
        headers.insert(header::CONTENT_TYPE, ct);
    }
    if let Ok(v) = HeaderValue::from_str(&route) {
        headers.insert("x-ai-deals-route", v);
    }
    if let Some(truncated) = up.truncated {
        headers.insert("x-si-truncated", truncated);
    }
    if let Some(request_id) = up.request_id {
        headers.insert("x-request-id", request_id);
    }
    response
}

fn error(status: StatusCode, kind: &str, message: &str) -> Response {
    (status, axum::Json(plan::error_json(kind, message))).into_response()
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
            "ai-deals: no eligible cloud route available; local models are disabled",
        );
    }
    if missing_credentials {
        return error(
            StatusCode::UNAUTHORIZED,
            "missing_credentials",
            "ai-deals: Auto requires cloud credentials while local models are disabled",
        );
    }
    error(
        StatusCode::BAD_REQUEST,
        "local_disabled",
        "ai-deals: local models are disabled; use Auto with cloud credentials",
    )
}

impl<U> Hub<U> {
    async fn failed(
        &self,
        id: RequestId,
        cause: Cause,
        seller: Option<SellerId>,
        backoff: &mut Option<backon::ExponentialBackoff>,
    ) {
        if !matches!(cause, Cause::Status(500..=599)) {
            self.apply(Input::Failed { id, cause, seller });
            return;
        }
        let deferred = self.with(|l| {
            let retry = l
                .core
                .defer_failure(self.at(), id, cause, seller, &mut l.effects);
            l.flush();
            retry
        });
        if deferred {
            retry::wait(backoff).await;
            self.with(|l| {
                l.core.retry_ready(self.at(), id, &mut l.effects);
                l.flush();
            });
        }
    }
}

async fn chat<U: Upstream>(
    shell: &Shell<U>,
    id: RequestId,
    pin: Option<Extension<Gpu>>,
    headers: HeaderMap,
    upload_body: Body,
) -> Response {
    let deadline = Instant::now() + REQUEST_LIMIT;
    let active = match shell.hub.drain.enter() {
        Ok(guard) => guard,
        Err(drain::Admission::Draining) => return Drain::unavailable(),
        Err(drain::Admission::Full) => return refused(Refusal::Busy, Tokens::new(0)),
    };
    let (raw, _bytes) = match ingress::admit(shell.uploads.clone(), upload_body).await {
        Ok(upload) => upload,
        Err(e) => return ingress::failure(e),
    };
    let body = match Request::parse(&raw) {
        Ok(b) => b,
        Err(e) => {
            return error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                &e.to_string(),
            );
        }
    };
    let lease = Lease {
        hub: Arc::clone(&shell.hub),
        id,
        _active: active,
        deadline,
    };
    let work = execute(shell, lease, pin, &headers, &body, raw.len());
    match tokio::time::timeout_at(deadline, work).await {
        Ok(response) => response,
        Err(_) => error(
            StatusCode::GATEWAY_TIMEOUT,
            "timeout",
            "ai-deals: request deadline reached",
        ),
    }
}

async fn execute<U: Upstream>(
    shell: &Shell<U>,
    lease: Lease<U>,
    pin: Option<Extension<Gpu>>,
    headers: &HeaderMap,
    body: &Request<'_>,
    len: usize,
) -> Response {
    let id = lease.id;
    let (tx, mut rx) = mpsc::channel(1);
    let mut arrival = plan::arrival(id, headers, body, len);
    if let Some(Extension(gpu)) = pin {
        arrival.lane = Lane::Pinned(gpu);
    }
    let local_request = arrival.lane != Lane::Auto;
    let context = arrival.context;
    if !local_request {
        shell.hub.ready.cancelled().await;
    }
    shell.hub.with(|l| {
        l.inbox.insert(id, tx);
        l.step(shell.hub.at(), Input::Arrive(arrival));
    });
    let mut last: Option<FailureDetail> = None;
    let mut backoff = None;
    let mut failures = 0;
    let mut deadline = tokio::time::Instant::now() + plan::recv_wait();
    while failures < MAX_STEPS && tokio::time::Instant::now() < deadline {
        let Ok(Some(effect)) = tokio::time::timeout_at(deadline, rx.recv()).await else {
            break;
        };
        let Effect::Dispatch { dispatch, .. } = effect else {
            if let Effect::Reject { refusal, .. } = effect {
                if refusal == Refusal::Exhausted {
                    if let Some(detail) = last {
                        let mut response = (
                            detail.status,
                            [(header::CONTENT_TYPE, "application/json")],
                            detail.body,
                        )
                            .into_response();
                        if detail.throttled {
                            shell.hub.retry_hint(&mut response);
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
                return refused(refusal, context);
            }
            continue;
        };
        match attempt(&lease, body, &dispatch, headers, &shell.tuning).await {
            Outcome::Revoked => shell.hub.with(|l| {
                l.core.revoke_cloud(shell.hub.at(), id, &mut l.effects);
                l.flush();
            }),
            Outcome::Committed(up) => return respond(lease, &dispatch, up, &shell.tuning),
            Outcome::Uncertain(cause, bill) => {
                shell.hub.failed_attempt(id, &dispatch.attempt, cause);
                if let Some((seller, usage)) = bill {
                    shell.hub.apply(Input::Billed { id, seller, usage });
                }
                let status = if cause == Cause::Timeout {
                    StatusCode::GATEWAY_TIMEOUT
                } else {
                    StatusCode::BAD_GATEWAY
                };
                return error(
                    status,
                    "outcome_unknown",
                    "ai-deals: cloud outcome unknown; request not replayed",
                );
            }
            Outcome::Failed(cause, detail, bill, seller) => {
                shell.hub.failed_attempt(id, &dispatch.attempt, cause);
                last = detail.or(last);
                if let Some((seller, usage)) = bill {
                    shell.hub.apply(Input::Billed { id, seller, usage });
                }
                failures += 1;
                deadline = tokio::time::Instant::now() + plan::recv_wait();
                shell.hub.failed(id, cause, seller, &mut backoff).await;
            }
        }
    }
    drop(lease);
    error(
        StatusCode::GATEWAY_TIMEOUT,
        "timeout",
        "ai-deals: no route completed",
    )
}

async fn models<U: Upstream>(State(shell): State<Shell<U>>) -> Response {
    let mut data = vec![serde_json::json!({"id":"auto","object":"model","owned_by":"ai-deals"})];
    if !shell.tuning.no_local {
        data.push(serde_json::json!({"id":"local","object":"model","owned_by":"ai-deals"}));
    }
    axum::Json(serde_json::json!({"object":"list","data":data})).into_response()
}

async fn poll_books<U: Upstream>(hub: &Hub<U>, dir: PathBuf, tuning: &Tuning, seeded: bool) {
    let mut cache = SpeedCache::default();
    let start = tokio::time::Instant::now();
    let mut every = tokio::time::interval_at(
        if seeded { start + tuning.poll } else { start },
        tuning.poll,
    );
    every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        every.tick().await;
        match heartbeat::poll(&hub.http, &dir, &mut cache, &tuning.surplus).await {
            Ok(beat) => hub.apply(Input::Books(beat)),
            Err(e) => eprintln!("ai-deals: books unavailable: {e:#}"),
        }
        hub.ready.cancel();
    }
}

async fn tick<U: Upstream>(hub: &Hub<U>, tuning: &Tuning) {
    let mut every = tokio::time::interval(tuning.tick);
    loop {
        every.tick().await;
        hub.apply(Input::Tick);
    }
}

fn new_hub<U>(http: reqwest::Client, upstream: U, no_local: bool) -> anyhow::Result<Arc<Hub<U>>> {
    Ok(Arc::new(Hub {
        drain: Drain::new(),
        ready: CancellationToken::new(),
        epoch: now(),
        boot: Instant::now(),
        limiter: cloud::limiter()?,
        diagnostics: telemetry::Diagnostics::default(),
        ledger: Mutex::new(Ledger {
            core: Core::paced(no_local),
            feedback: cloud::Feedback::default(),
            demand: Arc::new(tokio::sync::Notify::new()),
            inbox: HashMap::new(),
            effects: Vec::with_capacity(16),
        }),
        upstream,
        http,
        next: AtomicU64::new(1),
    }))
}

pub fn app<U: Upstream>(
    dir: PathBuf,
    http: reqwest::Client,
    upstream: U,
    tuning: Tuning,
    books: Option<Heartbeat>,
) -> anyhow::Result<(Router, impl Future<Output = ()>, Drain)> {
    let hub = new_hub(http, upstream, tuning.no_local)?;
    let drain = hub.drain.clone();
    let demand = hub.with(|l| Arc::clone(&l.demand));
    let seeded = books.is_some();
    if let Some(beat) = books {
        hub.apply(Input::Books(beat));
        hub.ready.cancel();
    }
    let tuning = Arc::new(tuning);
    let background = {
        let hub = Arc::clone(&hub);
        let tuning = Arc::clone(&tuning);
        async move {
            tokio::join!(
                poll_books(&hub, dir, &tuning, seeded),
                tick(&hub, &tuning),
                cloud::run(&hub, &demand)
            );
        }
    };
    let shell = Shell {
        hub,
        tuning,
        uploads: ingress::uploads(),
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
        .layer(DefaultBodyLimit::max(ai_deals_core::wire::MAX_BODY))
        .with_state(shell);
    Ok((router, background, drain))
}

pub fn run(dir: PathBuf, addr: &str, no_local: bool) -> anyhow::Result<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let listener = tokio::net::TcpListener::bind(addr).await?;
        let http = client().build()?;
        let (router, background, drain) = app(
            dir,
            http.clone(),
            ReqwestUpstream(http),
            Tuning {
                no_local,
                ..Tuning::default()
            },
            None,
        )?;
        let background = tokio::spawn(background);
        eprintln!("ai-deals: routing on http://{addr}/v1");
        let served = drain.serve(listener, router).await;
        background.abort();
        Ok(served?)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use ai_deals_core::{
        book::{Pick, Route},
        domain::{Floor, Gpu, Micro, ModelId, Score, SellerId, Spend, Tokens},
    };

    fn seller(name: &str) -> SellerId {
        SellerId::try_from(name).unwrap()
    }

    fn cloud(sellers: &[&str]) -> Attempt {
        Attempt::Cloud(Arc::new(Route {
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
    fn classify_maps_status_verdict_and_visibility() {
        let visible = Bytes::from_static(b"{\"choices\":[{\"message\":{\"content\":\"hi\"}}]}");
        match classify(StatusCode::OK, None, false, visible.clone(), None) {
            Decision::Commit(bytes) => assert_eq!(bytes, visible),
            other => panic!("{other:?}"),
        }
        let invisible = Bytes::from_static(b"{\"choices\":[]}");
        match classify(StatusCode::OK, None, false, invisible.clone(), None) {
            Decision::Fail {
                cause,
                detail,
                bill,
            } => {
                assert_eq!(cause, Cause::Stream);
                assert_eq!(detail, Some((StatusCode::BAD_GATEWAY, invisible)));
                assert!(bill.is_none());
            }
            other => panic!("{other:?}"),
        }
        let errored = Bytes::from_static(b"{\"error\":{\"message\":\"boom\"}}");
        match classify(StatusCode::OK, None, false, errored, None) {
            Decision::Fail { cause, .. } => assert_eq!(cause, Cause::Stream),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn classify_status_failure_bills_usage() {
        let bytes = Bytes::from_static(
            b"{\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":2,\"buyer_cost_micro\":3}}",
        );
        match classify(
            StatusCode::SERVICE_UNAVAILABLE,
            Some(seller("s1")),
            false,
            bytes.clone(),
            None,
        ) {
            Decision::Fail {
                cause,
                detail,
                bill,
            } => {
                assert_eq!(cause, Cause::Status(503));
                assert_eq!(detail, Some((StatusCode::SERVICE_UNAVAILABLE, bytes)));
                let (bill_seller, usage) = bill.unwrap();
                assert_eq!(bill_seller, Some(seller("s1")));
                assert_eq!(usage.charged, Some(Spend::new(3)));
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn classify_streaming_verdicts() {
        let committed = classify(
            StatusCode::OK,
            None,
            true,
            Bytes::from_static(b"data: {}"),
            Some(Verdict::Commit),
        );
        assert!(matches!(committed, Decision::Commit(_)));
        let failed = classify(
            StatusCode::OK,
            Some(seller("s1")),
            true,
            Bytes::from_static(
                b"data: {\"usage\":{\"prompt_tokens\":4,\"completion_tokens\":5,\"buyer_cost_micro\":6}}\n",
            ),
            Some(Verdict::Failed),
        );
        match failed {
            Decision::Fail {
                cause,
                detail,
                bill,
            } => {
                assert_eq!(cause, Cause::Stream);
                assert!(detail.is_some());
                let (bill_seller, usage) = bill.unwrap();
                assert_eq!(bill_seller, Some(seller("s1")));
                assert_eq!(usage.completion, Tokens::new(5));
            }
            other => panic!("{other:?}"),
        }
        let pending = classify(
            StatusCode::OK,
            None,
            true,
            Bytes::from_static(b"data: {}"),
            None,
        );
        match pending {
            Decision::Fail {
                cause,
                detail,
                bill,
            } => {
                assert_eq!(cause, Cause::Stream);
                assert!(detail.is_none());
                assert!(bill.is_none());
            }
            other => panic!("{other:?}"),
        }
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
