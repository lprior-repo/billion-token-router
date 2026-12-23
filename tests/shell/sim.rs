pub use ai_deals_core::{
    book::{Heartbeat, Market, Offer, Speeds},
    core::Cause,
    domain::{ModelId, Score},
};
use axum::{
    Json, Router,
    response::{IntoResponse, Response, Sse, sse::Event},
    routing::{get, post},
};
pub use billion_token_router::heartbeat::now;
pub use billion_token_router::plan::{Outbound, Tuning};
pub use billion_token_router::serve::{Reply, Upstream, app, upstream_ids};
pub use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
pub use http_body_util::{BodyExt, Full};
pub use hyper::{Request, StatusCode, header};
pub use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
pub use std::{
    future::Future,
    io,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
pub use turmoil::{net::TcpListener, net::TcpStream, partition};

pub const fn addr(a: u8, b: u8, c: u8, d: u8, port: u16) -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(a, b, c, d)), port)
}

pub const ROUTER_IP: &str = "192.168.0.1";
pub const SURPLUS_IP: &str = "192.168.0.4";
pub const CLIENT_IP: &str = "192.168.0.9";

pub fn work_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "billion-token-router-shell-{}-{}",
        std::process::id(),
        name
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

pub fn write_benchmarks(dir: &Path) {
    let updated = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();
    let json = format!(
        r#"{{"updated":{updated},"scores":{{"gpt-6-2-sol":{{"score":53.8,"effort":"max","name":"gpt-6.2-sol","creator":"openai"}},"glm-5-4":{{"score":37.2,"effort":"max","name":"glm-5.4","creator":"zhipu"}},"qwen4-35b-a3b":{{"score":24.0,"effort":"max","name":"Qwen4 35B A3B Max","creator":"Alibaba"}}}}}}"#
    );
    std::fs::write(dir.join("benchmarks.json"), json).unwrap();
}

pub fn offer(provider: &str, din: u64, dout: u64, ein: u64, eout: u64) -> Offer {
    serde_json::from_value(serde_json::json!({
        "provider_id": provider,
        "healthy": true,
        "available": true,
        "pricing_mode": "per_token",
        "direct_input_per_1m": din,
        "direct_output_per_1m": dout,
        "effective_input_per_1m": ein,
        "effective_output_per_1m": eout,
    }))
    .unwrap()
}

pub fn market(model: &str, score: f64, offers: &[Offer]) -> Market {
    let at = now();
    Market::new(
        ModelId::try_from(model).unwrap(),
        Score::try_from(score).unwrap(),
        at,
        offers,
        &Speeds::new(),
        at,
    )
    .unwrap()
}

pub fn sol_market() -> Market {
    market(
        "gpt-6.2-sol",
        53.8,
        &[offer("s1", 200_000, 4_000, 20_000, 400)],
    )
}

pub fn glm_market() -> Market {
    market(
        "glm-5.4",
        37.2,
        &[offer("s2", 100_000, 100_000, 100, 1_000)],
    )
}

pub fn books(markets: Vec<Market>) -> Heartbeat {
    Heartbeat::new(now(), Score::try_from(24.0).unwrap(), markets)
}

#[derive(Clone, Copy)]
pub enum GpuMode {
    Fast,
    Hold(u64),
}

#[derive(Clone, Copy, PartialEq)]
pub enum SurplusMode {
    Normal,
    NoBooks,
    Sol503GlmHang,
    Recover,
    SseError,
    VisibleThenError,
}

const HI: &str = r#"{"choices":[{"delta":{"content":"hi"}}]}"#;
const ERROR: &str = r#"{"error":{"message":"boom"}}"#;
const SSE_OK: &[&str] = &[
    HI,
    r#"{"usage":{"prompt_tokens":10,"completion_tokens":20,"buyer_cost_micro":1}}"#,
    "[DONE]",
];

fn sse(events: &'static [&'static str], mode: GpuMode) -> Response {
    let stream = stream::iter(events.iter().enumerate()).then(move |(i, data)| async move {
        if i == 1
            && let GpuMode::Hold(secs) = mode
        {
            tokio::time::sleep(Duration::from_secs(secs)).await;
        }
        Ok::<_, std::convert::Infallible>(Event::default().data(data))
    });
    Sse::new(stream).into_response()
}

async fn gpu_listener(which: SocketAddr, mode: GpuMode, hits: Arc<AtomicUsize>) -> turmoil::Result {
    let chat = post(move || async move {
        hits.fetch_add(1, Ordering::SeqCst);
        sse(SSE_OK, mode)
    });
    let router = Router::new().route("/v1/chat/completions", chat);
    axum::serve(TurmoilListener::bind(which).await?, router).await?;
    Ok(())
}

async fn surplus_chat(mode: SurplusMode, is_sol: bool) -> Response {
    match mode {
        SurplusMode::Normal if is_sol => (
            [("x-si-truncated", "true"), ("x-si-request-id", "req-42")],
            sse(SSE_OK, GpuMode::Fast),
        )
            .into_response(),
        SurplusMode::Normal => Json(json!({
            "choices":[{"message":{"content":"hi"}}],
            "usage":{"prompt_tokens":10,"completion_tokens":20,"buyer_cost_micro":5}
        }))
        .into_response(),
        SurplusMode::Sol503GlmHang if is_sol => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error":{"message":"capacity"}})),
        )
            .into_response(),
        SurplusMode::Sol503GlmHang => {
            tokio::time::sleep(Duration::from_secs(200)).await;
            sse(SSE_OK, GpuMode::Fast)
        }
        SurplusMode::Recover => sse(SSE_OK, GpuMode::Fast),
        SurplusMode::SseError => sse(&[ERROR], GpuMode::Fast),
        SurplusMode::VisibleThenError => sse(&[HI, ERROR], GpuMode::Fast),
        SurplusMode::NoBooks => unreachable!(),
    }
}

pub async fn surplus_listener(
    surplus: SocketAddr,
    mode: SurplusMode,
    sol: Arc<AtomicUsize>,
    glm: Arc<AtomicUsize>,
) -> turmoil::Result {
    let market = get(move || async move {
        if mode == SurplusMode::NoBooks {
            return (StatusCode::SERVICE_UNAVAILABLE, Json(json!({}))).into_response();
        }
        Json(
            json!({"model":"gpt-6.2-sol","book_as_of":now().get(),"offers":[
            {"provider_id":"s1","healthy":true,"available":true,"pricing_mode":"per_token",
             "direct_input_per_1m":200000,"direct_output_per_1m":4000,
             "effective_input_per_1m":20000,"effective_output_per_1m":400}]}),
        )
        .into_response()
    });
    let chat = post(move |Json(body): Json<Value>| async move {
        let is_sol = body["model"] == "gpt-6.2-sol";
        let hits = if is_sol { sol } else { glm };
        let prior = hits.fetch_add(1, Ordering::SeqCst);
        if mode == SurplusMode::Recover {
            assert_eq!(body["provider"], json!(["s1"]));
            assert_eq!(body["provider_order"], json!(["s1"]));
            if prior == 0 {
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    [("x-si-provider-family", "s1")],
                )
                    .into_response();
            }
        }
        surplus_chat(mode, is_sol).await
    });
    let router = Router::new()
        .route("/api/markets/{model}", market)
        .route(
            "/api/analytics/performance/{model}",
            get(|| async { Json(json!({"providers":[]})) }),
        )
        .route("/min80/v1/chat/completions", chat);
    let listener = TurmoilListener::bind(addr(0, 0, 0, 0, surplus.port())).await?;
    axum::serve(listener, router).await?;
    Ok(())
}

pub struct TurmoilListener(pub TcpListener);

impl TurmoilListener {
    async fn bind(which: SocketAddr) -> turmoil::Result<Self> {
        Ok(Self(TcpListener::bind(which).await?))
    }
}

impl axum::serve::Listener for TurmoilListener {
    type Io = TcpStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            match self.0.accept().await {
                Ok(connection) => return connection,
                Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
            }
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.0.local_addr()
    }
}

#[derive(Clone, Copy)]
pub struct HyperUpstream;

impl Upstream for HyperUpstream {
    async fn send(&self, outbound: Outbound<'_>) -> Result<Reply, Cause> {
        let uri = outbound
            .url
            .parse::<hyper::Uri>()
            .map_err(|_| Cause::Connect)?;
        let host = uri.host().ok_or(Cause::Connect)?;
        let port = uri.port_u16().unwrap_or(80);
        let target: std::net::SocketAddr = format!("{host}:{port}")
            .parse()
            .map_err(|_| Cause::Connect)?;
        let stream = TcpStream::connect(target)
            .await
            .map_err(|_| Cause::Connect)?;
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|_| Cause::Connect)?;
        tokio::spawn(conn);
        let request = Request::builder()
            .method("POST")
            .uri(uri.path())
            .header(header::HOST, format!("{host}:{port}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(outbound.body)
            .map_err(|_| Cause::Connect)?;
        let response = sender
            .send_request(request)
            .await
            .map_err(|_| Cause::Connect)?;
        let status = response.status();
        let content_type = response.headers().get(header::CONTENT_TYPE).cloned();
        let (truncated, request_id) = upstream_ids(response.headers());
        let seller = billion_token_router::plan::seller(response.headers());
        let retry_after = billion_token_router::serve::retry::retry_after(response.headers());
        let stream = response
            .into_body()
            .into_data_stream()
            .map_err(io::Error::other);
        Ok(Reply {
            status,
            content_type,
            seller,
            truncated,
            request_id,
            retry_after,
            stream: Box::pin(stream),
        })
    }
}

pub struct Hit {
    pub status: StatusCode,
    pub route: Option<String>,
    pub truncated: Option<String>,
    pub request_id: Option<String>,
    pub body: Vec<u8>,
}

pub async fn connect_retry(router: SocketAddr) -> TcpStream {
    for _attempt in 0..30 {
        match TcpStream::connect(router).await {
            Ok(stream) => return stream,
            Err(_) => tokio::time::sleep(Duration::from_secs(1)).await,
        }
    }
    panic!("router {router} never accepted a connection");
}

pub async fn send_request(
    router: SocketAddr,
    method: &str,
    path: &str,
    bearer: Option<&str>,
    body: Option<&str>,
    extra: &[(&str, &str)],
) -> Hit {
    let bearer = bearer.unwrap_or("sk-test");
    let stream = connect_retry(router).await;
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(conn);
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header(header::HOST, format!("{router}"));
    for (key, value) in extra {
        builder = builder.header(*key, *value);
    }
    builder = builder.header(header::AUTHORIZATION, format!("Bearer {bearer}"));
    let request = match body {
        Some(body) => builder
            .header(header::CONTENT_TYPE, "application/json")
            .body(Full::new(Bytes::copy_from_slice(body.as_bytes())))
            .unwrap(),
        None => builder.body(Full::new(Bytes::new())).unwrap(),
    };
    let response = sender.send_request(request).await.unwrap();
    let status = response.status();
    let route = response
        .headers()
        .get("x-ai-deals-route")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let truncated = response
        .headers()
        .get("x-si-truncated")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let request_id = response
        .headers()
        .get("x-request-id")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let body = response
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes()
        .to_vec();
    Hit {
        status,
        route,
        truncated,
        request_id,
        body,
    }
}

pub fn chat_body(model: &str, stream: bool) -> String {
    format!(
        r#"{{"model":"{model}","stream":{stream},"messages":[{{"role":"user","content":"hi"}}],"max_tokens":50}}"#
    )
}

#[derive(Clone)]
pub struct Fixture {
    pub dir: PathBuf,
    pub tuning: Tuning,
    pub books: Option<Heartbeat>,
    pub gpu_mode: GpuMode,
    pub surplus_mode: SurplusMode,
    pub router: SocketAddr,
    pub gpu_a: SocketAddr,
    pub gpu_b: SocketAddr,
    pub surplus: SocketAddr,
    pub gpu_hits: Arc<AtomicUsize>,
    pub sol_hits: Arc<AtomicUsize>,
    pub glm_hits: Arc<AtomicUsize>,
}

#[allow(clippy::too_many_arguments)]
pub fn fixture(
    name: &str,
    ports: (u16, u16, u16, u16),
    gpu_mode: GpuMode,
    surplus_mode: SurplusMode,
    with_books: bool,
    markets: Vec<Market>,
    cloud_first: Option<Duration>,
) -> Fixture {
    let dir = work_dir(name);
    if with_books {
        write_benchmarks(&dir);
    }
    let (router_port, gpu_a, gpu_b, surplus_port) = ports;
    Fixture {
        dir,
        tuning: Tuning {
            surplus: format!("http://{SURPLUS_IP}:{surplus_port}"),
            poll: Duration::from_secs(10_000),
            cloud_first: cloud_first.unwrap_or(Tuning::default().cloud_first),
            ..Tuning::default()
        },
        books: with_books.then(|| books(markets)),
        gpu_mode,
        surplus_mode,
        router: addr(192, 168, 0, 1, router_port),
        gpu_a: addr(127, 0, 0, 1, gpu_a),
        gpu_b: addr(127, 0, 0, 1, gpu_b),
        surplus: addr(127, 0, 4, 4, surplus_port),
        gpu_hits: Arc::new(AtomicUsize::new(0)),
        sol_hits: Arc::new(AtomicUsize::new(0)),
        glm_hits: Arc::new(AtomicUsize::new(0)),
    }
}

pub async fn router_host(fixture: Fixture) -> turmoil::Result {
    let (router, background, _) = app(
        fixture.dir,
        billion_token_router::net::client().build()?,
        HyperUpstream,
        fixture.tuning,
        fixture.books,
    )?;
    let listener = TurmoilListener::bind(addr(0, 0, 0, 0, fixture.router.port())).await?;
    let (served, _) = tokio::join!(axum::serve(listener, router), background);
    served?;
    Ok(())
}

pub async fn gpu_in_router(fixture: Fixture) -> turmoil::Result {
    let gpu_mode = fixture.gpu_mode;
    let gpu_a = fixture.gpu_a;
    let gpu_b = fixture.gpu_b;
    let hits = fixture.gpu_hits;
    let (a, b) = tokio::join!(
        gpu_listener(gpu_a, gpu_mode, hits.clone()),
        gpu_listener(gpu_b, gpu_mode, hits)
    );
    a?;
    b?;
    Ok(())
}

pub fn run_case(fixture: Fixture, case: impl Future<Output = turmoil::Result> + 'static) {
    let mut builder = turmoil::Builder::new();
    builder.tick_duration(Duration::from_secs(1));
    builder.simulation_duration(Duration::from_secs(1200));
    let mut sim = builder.build();
    let router_fixture = fixture.clone();
    sim.host(ROUTER_IP, move || {
        let fixture = router_fixture.clone();
        async move { tokio::join!(router_host(fixture.clone()), gpu_in_router(fixture)).1 }
    });
    let surplus = fixture.surplus;
    let surplus_mode = fixture.surplus_mode;
    let sol = fixture.sol_hits.clone();
    let glm = fixture.glm_hits.clone();
    sim.host(SURPLUS_IP, move || {
        let surplus = surplus;
        let surplus_mode = surplus_mode;
        let sol = sol.clone();
        let glm = glm.clone();
        async move { surplus_listener(surplus, surplus_mode, sol, glm).await }
    });
    sim.client(CLIENT_IP, async move { client_case(case).await });
    sim.run().unwrap();
}

pub async fn client_case(case: impl Future<Output = turmoil::Result>) -> turmoil::Result {
    case.await
}
