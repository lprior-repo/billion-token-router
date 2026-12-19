mod drain;
use crate::heartbeat::{self, SpeedCache, now};
use crate::net::client;
use crate::plan::{self, Tuning};
use ai_deals_core::{
    book::Heartbeat,
    core::{Attempt, Cause, Core, Dispatch, Effect, Input, Lane, MAX_TRIED, Refusal, Usage},
    domain::{Gpu, Millis, RequestId, SellerId, Tokens},
    exchange::{Clock, Event, Exchange, Failure, Step},
    wire::Body as Request,
};
use axum::{
    Extension, Router,
    body::{Body, HttpBody},
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
};
use bytes::Bytes;
use drain::Drain;
use futures_util::{Stream, StreamExt, stream::BoxStream};
use std::{
    collections::HashMap,
    future::Future,
    io,
    path::PathBuf,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Notify, Semaphore, mpsc};

pub const ADDR: &str = "127.0.0.1:11400";
const MAX_STEPS: usize = MAX_TRIED + 4;
const MAX_UPLOADS: usize = 32;
// Charge before reading. A chunked upload reserves the whole per-body limit.
// The queue holds borrowed fields; it must never imply 10,000 x 64 MiB of RAM.
const UPLOAD_BYTES: usize = 1024 * 1024 * 1024;
const UPLOAD_WAIT: Duration = Duration::from_secs(30);
const RELAY_BUFFER: usize = 8;

pub struct Reply {
    pub status: StatusCode,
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
    inbox: HashMap<RequestId, mpsc::Sender<Effect>>,
    effects: Vec<Effect>,
    rearm: Arc<Notify>,
}

struct Hub<U> {
    ledger: Mutex<Ledger>,
    upstream: U,
    http: reqwest::Client,
    next: AtomicU64,
    drain: Drain,
}

#[derive(Clone)]
struct Shell<U> {
    hub: Arc<Hub<U>>,
    tuning: Arc<Tuning>,
    uploads: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
}

impl<U> Hub<U> {
    fn apply(&self, input: Input) {
        self.with(|l| l.step(now(), input));
    }

    fn with<T>(&self, f: impl FnOnce(&mut Ledger) -> T) -> T {
        f(&mut self.ledger.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

impl Ledger {
    fn step(&mut self, at: Millis, input: Input) {
        let armed = self.core.alarm();
        self.core.step(at, input, &mut self.effects);
        // A permit is kept if the timer is busy, so an earlier deadline is never lost.
        if let Some(next) = self.core.alarm()
            && armed.is_none_or(|a| next < a)
        {
            self.rearm.notify_one();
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
    _active: tokio::sync::watch::Receiver<bool>,
}

impl<U> Drop for Lease<U> {
    fn drop(&mut self) {
        let id = self.id;
        self.hub.with(|l| {
            l.inbox.remove(&id);
            l.step(now(), Input::Cancelled { id });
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
}

type Bill = (Option<SellerId>, Usage);

enum Outcome {
    Committed(Committed),
    Failed(
        Cause,
        Option<(StatusCode, Bytes)>,
        Option<Bill>,
        Option<SellerId>,
    ),
}

fn attributed(attempt: &Attempt, seller: Option<SellerId>) -> Option<SellerId> {
    seller.or_else(|| match attempt {
        Attempt::Cloud(route) if route.sellers.len() == 1 => route.ids().next().cloned(),
        Attempt::Cloud(_) => None,
        Attempt::Local(_) => None,
    })
}

fn wait(clock: Clock, dispatch: &Dispatch, tuning: &Tuning) -> Duration {
    match clock {
        Clock::First => plan::first_wait(dispatch, tuning),
        Clock::Whole => tuning.local_first,
        Clock::Idle => tuning.idle,
    }
}

fn failed(failure: Failure, seller: Option<SellerId>) -> Outcome {
    let detail = failure
        .detail
        .and_then(|(status, body)| Some((StatusCode::from_u16(status).ok()?, Bytes::from(body))));
    let bill = failure.bill.map(|u| (seller.clone(), u));
    Outcome::Failed(failure.cause, detail, bill, seller)
}

// The shell only moves bytes and keeps the timer the exchange names.
async fn attempt<U: Upstream>(
    hub: &Hub<U>,
    body: &Request<'_>,
    dispatch: &Dispatch,
    headers: &HeaderMap,
    tuning: &Tuning,
) -> Outcome {
    let mut exchange = Exchange::new(body.stream);
    let mut outbound = plan::outbound(dispatch, headers, tuning);
    body.render(dispatch, &mut outbound.body);
    let sent = tokio::time::timeout(
        wait(Clock::First, dispatch, tuning),
        hub.upstream.send(outbound),
    )
    .await;
    let reply: Result<Reply, Event<'static>> = match sent {
        Ok(Ok(reply)) => Ok(reply),
        Ok(Err(cause)) => Err(Event::Unreachable(cause)),
        Err(_) => Err(Event::Expired),
    };
    let reply = match reply {
        Ok(reply) => reply,
        Err(event) => {
            return match exchange.feed(event) {
                Step::Fail(failure) => failed(failure, None),
                _ => Outcome::Failed(Cause::Stream, None, None, None),
            };
        }
    };
    exchange.feed(Event::Head {
        status: reply.status.as_u16(),
    });
    let mut stream = reply.stream;
    let sleep = tokio::time::sleep(Duration::ZERO);
    tokio::pin!(sleep);
    let mut armed = None;
    loop {
        let Some(timer) = exchange.timer() else {
            return Outcome::Failed(Cause::Stream, None, None, None);
        };
        if armed != Some(timer) {
            let deadline = tokio::time::Instant::now() + wait(timer.clock, dispatch, tuning);
            sleep.as_mut().reset(deadline);
            armed = Some(timer);
        }
        let item = tokio::select! {
            biased;
            item = stream.next() => Some(item),
            () = &mut sleep => None,
        };
        let step = match &item {
            None => exchange.feed(Event::Expired),
            Some(Some(Ok(bytes))) => exchange.feed(Event::Chunk(bytes)),
            Some(Some(Err(_))) => exchange.feed(Event::Broken),
            Some(None) => exchange.feed(Event::End),
        };
        match step {
            Step::Wait => (),
            Step::Commit(head) => {
                return Outcome::Committed(Committed {
                    status: reply.status,
                    content_type: reply.content_type,
                    seller: reply.seller,
                    truncated: reply.truncated,
                    request_id: reply.request_id,
                    head: Bytes::from(head),
                    exchange,
                    rest: stream,
                });
            }
            Step::Fail(failure) => return failed(failure, reply.seller),
            Step::Relay | Step::Finish(_) => {
                return Outcome::Failed(Cause::Stream, None, None, None);
            }
        }
    }
}

struct Relay<U> {
    lease: Lease<U>,
    head: Option<Bytes>,
    rest: BoxStream<'static, io::Result<Bytes>>,
    exchange: Exchange,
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
        // The client left mid-relay: bill what the tail shows, if anything.
        if !self.exchange.open() {
            return;
        }
        let id = self.lease.id;
        let usage = self.exchange.finish();
        unresolved(id, self.cloud, usage.as_ref());
        if usage.is_some() {
            self.lease.hub.apply(Input::Finished { id, usage });
        }
    }
}

impl<U: Upstream> Relay<U> {
    fn finish(&mut self, usage: Option<Usage>) {
        let id = self.lease.id;
        unresolved(id, self.cloud, usage.as_ref());
        self.lease.hub.apply(Input::Finished { id, usage });
    }

    async fn next(mut self) -> Option<(io::Result<Bytes>, Self)> {
        if let Some(head) = self.head.take() {
            return Some((Ok(head), self));
        }
        if !self.exchange.open() {
            return None;
        }
        let item = tokio::time::timeout(self.idle, self.rest.next()).await;
        let (event, chunk) = match item {
            Ok(Some(Ok(chunk))) => (None, Some(chunk)),
            Ok(None) => (Some(Event::End), None),
            Ok(Some(Err(_))) => (Some(Event::Broken), None),
            Err(_) => (Some(Event::Expired), None),
        };
        if let Some(chunk) = chunk {
            self.exchange.feed(Event::Chunk(&chunk));
            return Some((Ok(chunk), self));
        }
        let ended = event == Some(Event::End);
        if let Some(Step::Finish(usage)) = event.map(|e| self.exchange.feed(e)) {
            self.finish(usage);
        }
        if ended {
            None
        } else {
            Some((Err(io::Error::other("upstream stream ended early")), self))
        }
    }

    fn stream(self) -> impl Stream<Item = io::Result<Bytes>> + Send + 'static {
        let idle = self.idle;
        let (tx, rx) = mpsc::channel(RELAY_BUFFER);
        tokio::spawn(async move {
            let mut upstream = std::pin::pin!(futures_util::stream::unfold(self, Relay::next));
            loop {
                let item = tokio::select! {
                    biased;
                    _ = tx.closed() => break,
                    item = upstream.next() => item,
                };
                let Some(item) = item else { break };
                if tx.send_timeout(item, idle).await.is_err() {
                    break;
                }
            }
        });
        futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        })
    }
}

fn respond<U: Upstream>(
    lease: Lease<U>,
    dispatch: &Dispatch,
    mut up: Committed,
    tuning: &Tuning,
) -> Response {
    let id = lease.id;
    let seller = attributed(&dispatch.attempt, up.seller);
    let route = plan::route_label(dispatch, seller.as_ref());
    lease.hub.apply(Input::Committed { id, seller });
    let cloud = matches!(dispatch.attempt, Attempt::Cloud(_));
    let body = if up.exchange.timer().is_some() {
        Body::from_stream(
            Relay {
                lease,
                head: Some(up.head),
                rest: up.rest,
                exchange: up.exchange,
                idle: tuning.idle,
                cloud,
            }
            .stream(),
        )
    } else {
        let usage = up.exchange.finish();
        unresolved(id, cloud, usage.as_ref());
        lease.hub.apply(Input::Finished { id, usage });
        Body::from(up.head)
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

fn refused(refusal: Refusal, context: Tokens, last: Option<(StatusCode, Bytes)>) -> Response {
    if let (Refusal::Exhausted, Some((status, body))) = (refusal, last) {
        return (status, [(header::CONTENT_TYPE, "application/json")], body).into_response();
    }
    let r = plan::refusal(refusal, context);
    let mut response = (r.status, axum::Json(r.body)).into_response();
    if r.retry_after {
        response
            .headers_mut()
            .insert(header::RETRY_AFTER, HeaderValue::from_static("5"));
    }
    response
}

async fn upload(shell_uploads: &Semaphore, body: Body) -> Option<Bytes> {
    let _permit = tokio::time::timeout(UPLOAD_WAIT, shell_uploads.acquire())
        .await
        .ok()?
        .ok()?;
    tokio::time::timeout(
        UPLOAD_WAIT,
        axum::body::to_bytes(body, ai_deals_core::wire::MAX_BODY),
    )
    .await
    .ok()?
    .ok()
}

async fn end_session<U: Upstream>(State(shell): State<Shell<U>>, headers: HeaderMap) -> StatusCode {
    let Some(session) = plan::session(&headers) else {
        return StatusCode::BAD_REQUEST;
    };
    shell.hub.apply(Input::SessionEnded(session));
    StatusCode::NO_CONTENT
}

async fn chat<U: Upstream>(
    State(shell): State<Shell<U>>,
    pin: Option<Extension<Gpu>>,
    headers: HeaderMap,
    upload_body: Body,
) -> Response {
    let Some(active) = shell.hub.drain.enter() else {
        return Drain::unavailable();
    };
    let size = upload_body
        .size_hint()
        .upper()
        .unwrap_or(ai_deals_core::wire::MAX_BODY as u64);
    if size > ai_deals_core::wire::MAX_BODY as u64 {
        return error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "invalid_request_error",
            "ai-deals: request body too large",
        );
    }
    let Ok(_bytes) = shell.bytes.try_acquire_many(size as u32) else {
        return refused(Refusal::Busy, Tokens::new(0), None);
    };
    let Some(raw) = upload(&shell.uploads, upload_body).await else {
        return error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "invalid_request_error",
            "ai-deals: request body too large, too slow, or too many concurrent uploads",
        );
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
    let id = RequestId::new(shell.hub.next.fetch_add(1, Ordering::Relaxed));
    let (tx, mut rx) = mpsc::channel(4);
    let mut arrival = plan::arrival(id, &headers, &body, raw.len());
    if let Some(Extension(gpu)) = pin {
        arrival.lane = Lane::Pinned(gpu);
    }
    let local_request = arrival.lane != Lane::Auto;
    let context = arrival.context;
    shell.hub.with(|l| {
        l.inbox.insert(id, tx);
        l.step(now(), Input::Arrive(arrival));
    });
    let lease = Lease {
        hub: Arc::clone(&shell.hub),
        id,
        _active: active,
    };
    let mut last = None;
    for _ in 0..MAX_STEPS {
        let Ok(Some(effect)) = tokio::time::timeout(plan::recv_wait(), rx.recv()).await else {
            break;
        };
        let Effect::Dispatch { dispatch, .. } = effect else {
            if let Effect::Reject { refusal, .. } = effect {
                if shell.tuning.no_local && refusal == Refusal::Exhausted && last.is_none() {
                    if local_request {
                        if pin.is_none() && body.lane == Lane::Auto {
                            return error(
                                StatusCode::UNAUTHORIZED,
                                "missing_credentials",
                                "ai-deals: Auto requires cloud credentials while local models are disabled",
                            );
                        }
                        return error(
                            StatusCode::BAD_REQUEST,
                            "local_disabled",
                            "ai-deals: local models are disabled; use Auto with cloud credentials",
                        );
                    }
                    return error(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "cloud_unavailable",
                        "ai-deals: no eligible cloud route available; local models are disabled",
                    );
                }
                return refused(refusal, context, last);
            }
            continue;
        };
        match attempt(&shell.hub, &body, &dispatch, &headers, &shell.tuning).await {
            Outcome::Committed(up) => return respond(lease, &dispatch, up, &shell.tuning),
            Outcome::Failed(cause, detail, bill, seller) => {
                last = detail.or(last);
                if let Some((seller, usage)) = bill {
                    shell.hub.apply(Input::Billed { id, seller, usage });
                }
                shell.hub.apply(Input::Failed { id, cause, seller });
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

async fn status<U: Upstream>(State(shell): State<Shell<U>>) -> String {
    let at = now();
    plan::render(&shell.hub.with(|l| l.core.status(at)), at)
}

async fn status_json<U: Upstream>(State(shell): State<Shell<U>>) -> Response {
    let at = now();
    axum::Json(shell.hub.with(|l| l.core.status(at))).into_response()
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
    }
}

// The core names its next deadline; sleep until then instead of polling.
// `tuning.tick` only caps the sleep, as a guard against wall-clock jumps.
async fn tick<U: Upstream>(hub: &Hub<U>, tuning: &Tuning, rearm: &Notify) {
    loop {
        let wait = hub.with(|l| l.core.alarm()).map_or(tuning.tick, |at| {
            Duration::from_millis(at.since(now()).max(0).unsigned_abs()).min(tuning.tick)
        });
        tokio::select! {
            () = tokio::time::sleep(wait) => hub.apply(Input::Tick),
            () = rearm.notified() => (),
        }
    }
}

pub fn app<U: Upstream>(
    dir: PathBuf,
    http: reqwest::Client,
    upstream: U,
    tuning: Tuning,
    books: Option<Heartbeat>,
) -> (Router, impl Future<Output = ()>, Drain) {
    let drain = Drain::new();
    let rearm = Arc::new(Notify::new());
    let hub = Arc::new(Hub {
        drain: drain.clone(),
        ledger: Mutex::new(Ledger {
            core: if tuning.no_local {
                Core::cloud_only()
            } else {
                Core::default()
            },
            inbox: HashMap::new(),
            effects: Vec::with_capacity(16),
            rearm: Arc::clone(&rearm),
        }),
        upstream,
        http,
        next: AtomicU64::new(1),
    });
    let seeded = books.is_some();
    if let Some(beat) = books {
        hub.apply(Input::Books(beat));
    }
    let tuning = Arc::new(tuning);
    let background = {
        let hub = Arc::clone(&hub);
        let tuning = Arc::clone(&tuning);
        async move {
            tokio::join!(
                poll_books(&hub, dir, &tuning, seeded),
                tick(&hub, &tuning, &rearm)
            );
        }
    };
    let shell = Shell {
        hub,
        tuning,
        uploads: Arc::new(Semaphore::new(MAX_UPLOADS)),
        bytes: Arc::new(Semaphore::new(UPLOAD_BYTES)),
    };
    let router = Router::new()
        .route("/v1/chat/completions", post(chat::<U>))
        .route(
            "/gpu/5090/v1/chat/completions",
            post(chat::<U>).layer(Extension(Gpu::Rtx5090)),
        )
        .route(
            "/gpu/3090/v1/chat/completions",
            post(chat::<U>).layer(Extension(Gpu::Rtx3090)),
        )
        .route("/v1/session", delete(end_session::<U>))
        .route("/v1/models", get(models::<U>))
        .route("/status", get(status::<U>))
        .route("/status.json", get(status_json::<U>))
        .layer(DefaultBodyLimit::max(ai_deals_core::wire::MAX_BODY))
        .with_state(shell);
    (router, background, drain)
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
        );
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
        domain::{Floor, Gpu, Micro, ModelId, Score, SellerId},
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
