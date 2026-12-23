use crate::{
    Case, Sample,
    workload::{self, END, FRAMES, JSON, TOKEN},
};
use ai_deals_core::core::Cause;
use anyhow::{Context, Result, ensure};
use axum::{
    Router,
    body::Body,
    extract::DefaultBodyLimit,
    http::{StatusCode, header},
    response::IntoResponse,
    routing::post,
};
use billion_token_router::plan::{self, Outbound, SegmentedBody};
use billion_token_router::serve::{Reply, Upstream, retry, upstream_ids};
use billion_token_router::{
    net,
    plan::Tuning,
    serve::{ReqwestUpstream, benchmark_app},
};
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use http_body_util::BodyExt;
use hyper_util::client::legacy::{Client as HyperClient, connect::HttpConnector};
use hyper_util::rt::{TokioExecutor, TokioTimer};
use reqwest::Client;
use serde::Deserialize;
use std::{
    convert::Infallible,
    net::Ipv4Addr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
use tokio::{net::TcpListener, runtime::Builder, sync::oneshot};

static LOADGEN_AFFINITY: std::sync::OnceLock<Arc<std::sync::atomic::AtomicBool>> =
    std::sync::OnceLock::new();

/// Pin load-generator runtime workers when `BASELINE_LOADGEN_CPUS` is set to a
/// comma-separated list of logical CPU IDs. Values are checked against the
/// CPUs visible to this process; workers are assigned round-robin.
pub(super) fn pin_loadgen(builder: &mut Builder) -> Result<()> {
    if let Some(cores) = configured_cores("BASELINE_LOADGEN_CPUS")? {
        let status = attach_affinity(builder, cores);
        LOADGEN_AFFINITY
            .set(status)
            .map_err(|_| anyhow::anyhow!("load-generator affinity configured more than once"))?;
    }
    Ok(())
}

fn configured_cores(name: &str) -> Result<Option<Vec<core_affinity::CoreId>>> {
    let Ok(raw) = std::env::var(name) else {
        return Ok(None);
    };
    let available = core_affinity::get_core_ids().context("CPU affinity is unavailable")?;
    let mut requested: Vec<core_affinity::CoreId> = Vec::new();
    for value in raw.split(',') {
        let id: usize = value
            .trim()
            .parse()
            .with_context(|| format!("invalid {name} CPU ID"))?;
        let core = available
            .iter()
            .copied()
            .find(|core| core.id == id)
            .with_context(|| format!("CPU {id} in {name} is unavailable to this process"))?;
        ensure!(
            !requested.iter().any(|prior| prior.id == id),
            "duplicate CPU {id} in {name}"
        );
        requested.push(core);
    }
    ensure!(!requested.is_empty(), "{name} must not be empty");
    Ok(Some(requested))
}

fn attach_affinity(
    builder: &mut Builder,
    cores: Vec<core_affinity::CoreId>,
) -> Arc<std::sync::atomic::AtomicBool> {
    let next = Arc::new(AtomicUsize::new(0));
    let status = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let worker_status = Arc::clone(&status);
    builder.on_thread_start(move || {
        let index = next.fetch_add(1, Ordering::Relaxed) % cores.len();
        if cores
            .get(index)
            .is_none_or(|core| !core_affinity::set_for_current(*core))
        {
            worker_status.store(false, Ordering::Relaxed);
        }
    });
    status
}

fn client(cold: bool) -> Result<Client> {
    let builder = net::client()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(60));
    Ok(if cold {
        builder.pool_max_idle_per_host(0)
    } else {
        builder
    }
    .build()?)
}

async fn listen_upstream(router: Router) -> Result<(String, oneshot::Sender<()>)> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let addr = listener.local_addr()?;
    let (stop, stopping) = oneshot::channel();
    tokio::spawn(async move {
        let _ = axum::serve(net::low_latency(listener), router)
            .with_graceful_shutdown(async {
                let _ = stopping.await;
            })
            .await;
    });
    Ok((format!("http://{addr}"), stop))
}

async fn upstream(case: &Case, calls: Arc<AtomicUsize>) -> Result<(String, oneshot::Sender<()>)> {
    let streaming = case.streaming;
    let delay = case.delay;
    let handler = move |body: Bytes| {
        let calls = Arc::clone(&calls);
        async move {
            if calls.fetch_add(1, Ordering::Relaxed) == 0
                && workload::validate_wire(&body, streaming).is_err()
            {
                return StatusCode::BAD_REQUEST.into_response();
            }
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            if !streaming {
                return ([(header::CONTENT_TYPE, "application/json")], JSON).into_response();
            }
            let frames = std::iter::repeat_n(TOKEN, FRAMES)
                .chain([END])
                .map(|s| Ok::<_, Infallible>(Bytes::from_static(s.as_bytes())));
            (
                [(header::CONTENT_TYPE, "text/event-stream")],
                Body::from_stream(stream::iter(frames)),
            )
                .into_response()
        }
    };
    listen_upstream(
        Router::new()
            .route("/{floor}/v1/chat/completions", post(handler))
            .layer(DefaultBodyLimit::max(ai_deals_core::wire::MAX_BODY + 4096)),
    )
    .await
}

struct RouterThread {
    stop: Option<oneshot::Sender<()>>,
    join: Option<JoinHandle<Result<()>>>,
}

impl RouterThread {
    fn start(case: &Case, upstream: String) -> Result<(String, Self)> {
        let workers = setting_usize("BASELINE_ROUTER_WORKERS")?.unwrap_or(case.workers);
        ensure!(
            (1..=32).contains(&workers),
            "BASELINE_ROUTER_WORKERS must be 1..=32"
        );
        let cores = configured_cores("BASELINE_ROUTER_CPUS")?;
        let (stop, stopping) = oneshot::channel();
        let (ready, started) = mpsc::sync_channel(1);
        let cold = case.cold;
        let join = thread::Builder::new()
            .name("baseline-router-runtime".into())
            .spawn(move || router_thread(upstream, workers, cores, cold, stopping, &ready))?;
        let base = match started.recv_timeout(Duration::from_secs(10)) {
            Ok(Ok(base)) => base,
            Ok(Err(error)) => {
                let _ = join.join();
                anyhow::bail!("starting router runtime: {error}");
            }
            Err(error) => {
                let _ = stop.send(());
                let _ = join.join();
                anyhow::bail!("router runtime did not start: {error}");
            }
        };
        Ok((
            base,
            Self {
                stop: Some(stop),
                join: Some(join),
            },
        ))
    }

    async fn shutdown(&mut self) -> Result<()> {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(join) = self.join.take() {
            tokio::task::spawn_blocking(move || {
                join.join()
                    .map_err(|_| anyhow::anyhow!("router thread panicked"))?
            })
            .await??;
        }
        Ok(())
    }
}

impl Drop for RouterThread {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        // Never block an async worker in Drop. Normal completion joins in shutdown().
        self.join.take();
    }
}

fn setting_usize(name: &str) -> Result<Option<usize>> {
    match std::env::var(name) {
        Ok(value) => Ok(Some(
            value.parse().with_context(|| format!("invalid {name}"))?,
        )),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

#[derive(Clone)]
struct Direct(HyperClient<HttpConnector, SegmentedBody>);

impl Upstream for Direct {
    async fn send(&self, outbound: Outbound<'_>) -> Result<Reply, Cause> {
        let mut request = hyper::Request::post(outbound.url.as_ref())
            .header(header::CONTENT_TYPE, "application/json");
        if let Some(key) = outbound.bearer {
            request = request.header(header::AUTHORIZATION, format!("Bearer {key}"));
        }
        let request = request.body(outbound.body).map_err(|_| Cause::Stream)?;
        let response = tokio::time::timeout(Duration::from_secs(60), self.0.request(request))
            .await
            .map_err(|_| Cause::Timeout)?
            .map_err(|e| {
                if e.is_connect() {
                    Cause::Connect
                } else {
                    Cause::Stream
                }
            })?;
        let headers = response.headers();
        let (truncated, request_id) = upstream_ids(headers);
        Ok(Reply {
            status: response.status(),
            retry_after: retry::retry_after(headers),
            content_type: headers.get(header::CONTENT_TYPE).cloned(),
            seller: plan::seller(headers),
            truncated,
            request_id,
            stream: response
                .into_body()
                .into_data_stream()
                .map(|item| item.map_err(std::io::Error::other))
                .boxed(),
        })
    }
}

fn router_with<U: Upstream>(transport: U, tuning: Tuning) -> Result<Router> {
    let (router, background, _drain) = benchmark_app(
        std::env::temp_dir(),
        client(false)?,
        transport,
        tuning,
        Some(workload::books()?),
    )?;
    tokio::spawn(background);
    Ok(router)
}

fn router_thread(
    upstream: String,
    workers: usize,
    cores: Option<Vec<core_affinity::CoreId>>,
    cold: bool,
    stopping: oneshot::Receiver<()>,
    ready: &mpsc::SyncSender<Result<String, String>>,
) -> Result<()> {
    let mut builder = Builder::new_multi_thread();
    builder.worker_threads(workers).enable_all();
    let affinity = cores.map(|cores| attach_affinity(&mut builder, cores));
    let runtime = builder.build()?;
    runtime.block_on(async move {
        let tuning = Tuning {
            no_local: true,
            surplus: upstream,
            poll: Duration::from_secs(3600),
            ..Tuning::default()
        };
        let idle = setting_usize("BASELINE_IDLE_POOL")?.unwrap_or(64);
        ensure!(idle <= 10_000, "idle pool exceeds scenario limit");
        let idle = if cold { 0 } else { idle };
        let router = match std::env::var("BASELINE_TRANSPORT").as_deref() {
            Ok("hyper") => {
                let mut connector = HttpConnector::new();
                connector.set_nodelay(true);
                connector.set_connect_timeout(Some(Duration::from_secs(5)));
                let client = HyperClient::builder(TokioExecutor::new())
                    .pool_timer(TokioTimer::new())
                    .pool_idle_timeout(Duration::from_secs(90))
                    .pool_max_idle_per_host(idle)
                    .build(connector);
                router_with(Direct(client), tuning)?
            }
            Err(std::env::VarError::NotPresent) | Ok("reqwest") => {
                let transport = net::client()
                    .no_proxy()
                    .redirect(reqwest::redirect::Policy::none())
                    .timeout(Duration::from_secs(60))
                    .pool_max_idle_per_host(idle)
                    .build()?;
                router_with(ReqwestUpstream(transport), tuning)?
            }
            _ => anyhow::bail!("BASELINE_TRANSPORT must be reqwest or hyper"),
        };
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let addr = listener.local_addr()?;
        let base = format!("http://{addr}");
        ready
            .send(Ok(base))
            .map_err(|_| anyhow::anyhow!("load generator exited during router startup"))?;
        axum::serve(net::low_latency(listener), router)
            .with_graceful_shutdown(async move {
                let _ = stopping.await;
            })
            .await?;
        ensure!(
            affinity.is_none_or(|status| status.load(Ordering::Relaxed)),
            "failed to pin one or more router runtime workers"
        );
        Ok::<_, anyhow::Error>(())
    })
}

pub struct Loopback {
    client: Client,
    base: String,
    expected: Bytes,
    calls: Arc<AtomicUsize>,
    router: Mutex<Option<RouterThread>>,
    upstream_stop: Mutex<Option<oneshot::Sender<()>>>,
}

impl Loopback {
    pub async fn new(case: &Case) -> Result<Self> {
        let calls = Arc::new(AtomicUsize::new(0));
        let (upstream, upstream_stop) = upstream(case, Arc::clone(&calls)).await?;
        let (base, router) = RouterThread::start(case, upstream)?;
        let expected = if case.streaming {
            Bytes::from(TOKEN.repeat(FRAMES) + END)
        } else {
            Bytes::from_static(JSON.as_bytes())
        };
        Ok(Self {
            client: client(case.cold)?,
            base,
            expected,
            calls,
            router: Mutex::new(Some(router)),
            upstream_stop: Mutex::new(Some(upstream_stop)),
        })
    }

    pub async fn one(&self, input: &Bytes, n: usize) -> Result<Sample> {
        let start = Instant::now();
        let mut response = self
            .client
            .post(format!("{}/v1/chat/completions", self.base))
            .headers(workload::headers(n)?)
            // Reqwest owns the body until transmission; share its backing storage.
            .body(input.clone())
            .send()
            .await?
            .error_for_status()?;
        ensure!(
            response
                .headers()
                .get("x-ai-deals-route")
                .is_some_and(|v| v.as_bytes().starts_with(b"surplus/bench-model@")),
            "unexpected route"
        );
        let mut received = 0usize;
        let mut first = None;
        while let Some(chunk) = response.chunk().await? {
            if !chunk.is_empty() && first.is_none() {
                first = Some(start.elapsed());
            }
            let remaining = self
                .expected
                .get(received..)
                .context("response body exceeded expected length")?;
            ensure!(
                chunk.len() <= remaining.len()
                    && remaining.get(..chunk.len()) == Some(chunk.as_ref()),
                "response body differs from expected bytes at offset {received} for request {n}"
            );
            received = received
                .checked_add(chunk.len())
                .context("response length overflow")?;
        }
        let first = first.context("upstream returned an empty HTTP body")?;
        ensure!(
            received == self.expected.len(),
            "truncated response body for request {n}"
        );
        Ok(Sample {
            first,
            total: start.elapsed(),
        })
    }

    pub async fn check(&self, expected: usize) -> Result<()> {
        #[derive(Debug, Deserialize)]
        struct Status {
            inflight: usize,
            waiting: usize,
            ledger: Counts,
        }
        #[derive(Debug, Deserialize)]
        struct Counts {
            arrived: usize,
            cloud: usize,
            local: usize,
            rejected: usize,
            failovers: usize,
        }
        let reply = self
            .client
            .get(format!("{}/status.json", self.base))
            .send()
            .await?
            .error_for_status()?;
        let status: Status = serde_json::from_slice(&reply.bytes().await?)?;
        if LOADGEN_AFFINITY
            .get()
            .is_some_and(|status| !status.load(Ordering::Relaxed))
        {
            anyhow::bail!("failed to pin one or more load-generator runtime workers");
        }
        let ledger = &status.ledger;
        ensure!(
            self.calls.load(Ordering::Relaxed) == expected
                && status.inflight == 0
                && status.waiting == 0
                && ledger.arrived == expected
                && ledger.cloud == expected
                && ledger.local == 0
                && ledger.rejected == 0
                && ledger.failovers == 0,
            "unexpected HTTP state: {status:?}"
        );
        let router = self
            .router
            .lock()
            .map_err(|_| anyhow::anyhow!("router lock poisoned"))?
            .take();
        if let Some(mut router) = router {
            router.shutdown().await?;
        }
        let upstream_stop = self
            .upstream_stop
            .lock()
            .map_err(|_| anyhow::anyhow!("upstream lock poisoned"))?
            .take();
        if let Some(stop) = upstream_stop {
            let _ = stop.send(());
        }
        Ok(())
    }
}
