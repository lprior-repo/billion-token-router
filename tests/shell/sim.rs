pub use ai_deals::heartbeat::now;
pub use ai_deals::plan::{Outbound, Tuning};
pub use ai_deals::serve::{Reply, Upstream, app, upstream_ids};
pub use ai_deals_core::{
    book::{Heartbeat, Market, Offer, Speeds},
    core::Cause,
    domain::{ModelId, Score},
};
pub use bytes::Bytes;
pub use futures_util::future::poll_fn;
pub use http_body_util::{BodyExt, Full};
pub use hyper::{Request, StatusCode, header};
pub use hyper_util::rt::TokioIo;
pub use std::{
    future::Future,
    io,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};
pub use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
pub use turmoil::{net::TcpListener, net::TcpStream, partition};

pub const fn addr(a: u8, b: u8, c: u8, d: u8, port: u16) -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(a, b, c, d)), port)
}

pub const ROUTER_IP: &str = "192.168.0.1";
pub const SURPLUS_IP: &str = "192.168.0.4";
pub const CLIENT_IP: &str = "192.168.0.9";

pub fn work_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("ai-deals-shell-{}-{}", std::process::id(), name));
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
    SseError,
    VisibleThenError,
}

pub fn sse(chunks: &[&str]) -> Vec<u8> {
    let mut out = Vec::new();
    for chunk in chunks {
        out.extend_from_slice(format!("data: {chunk}\n\n").as_bytes());
    }
    out
}

pub const SSE_OK: &[&str] = &[
    r#"{"choices":[{"delta":{"content":"hi"}}]}"#,
    r#"{"usage":{"prompt_tokens":10,"completion_tokens":20,"buyer_cost_micro":5}}"#,
    "[DONE]",
];

pub const SSE_HEAD: &str =
    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n";
pub const JSON_HEAD: &str =
    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n";
pub const JSON_503: &str = "HTTP/1.1 503 Service Unavailable\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n";
pub const SSE_HEAD_TRUNC: &str = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nx-si-truncated: true\r\nx-si-request-id: req-42\r\nConnection: close\r\n\r\n";

pub async fn w_all(stream: &mut TcpStream, buf: &[u8]) {
    let mut off = 0;
    while off < buf.len() {
        let n = poll_fn(|cx| Pin::new(&mut *stream).poll_write(cx, &buf[off..]))
            .await
            .unwrap_or(0);
        if n == 0 {
            break;
        }
        off += n;
    }
}

pub async fn w_shutdown(stream: &mut TcpStream) {
    let _ = poll_fn(|cx| Pin::new(&mut *stream).poll_shutdown(cx)).await;
}

pub async fn respond(stream: &mut TcpStream, head: &str, body: &[u8]) {
    respond_close(stream, head, body, true).await;
}

pub async fn respond_close(stream: &mut TcpStream, head: &str, body: &[u8], close: bool) {
    w_all(stream, head.as_bytes()).await;
    if !body.is_empty() {
        w_all(stream, body).await;
    }
    if close {
        w_shutdown(stream).await;
    }
}

pub async fn gpu_conn(mut stream: TcpStream, mode: GpuMode, _hits: Arc<AtomicUsize>) {
    match mode {
        GpuMode::Fast => {
            respond(&mut stream, SSE_HEAD, &sse(SSE_OK)).await;
        }
        GpuMode::Hold(secs) => {
            respond_close(&mut stream, SSE_HEAD, &sse(&SSE_OK[..1]), false).await;
            tokio::time::sleep(Duration::from_secs(secs)).await;
            respond(&mut stream, "", &sse(&SSE_OK[1..])).await;
        }
    }
}

pub async fn gpu_listener(
    which: SocketAddr,
    mode: GpuMode,
    hits: Arc<AtomicUsize>,
) -> turmoil::Result {
    let listener = TcpListener::bind(which).await?;
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            continue;
        };
        hits.fetch_add(1, Ordering::SeqCst);
        let hits = hits.clone();
        tokio::spawn(gpu_conn(stream, mode, hits));
    }
}

fn complete(buf: &[u8]) -> bool {
    let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") else {
        return false;
    };
    let head = String::from_utf8_lossy(&buf[..end]).to_ascii_lowercase();
    let len = head
        .lines()
        .find_map(|l| l.strip_prefix("content-length:"))
        .and_then(|v| v.trim().parse::<usize>().ok())
        .unwrap_or(0);
    buf.len() >= end + 4 + len
}

pub async fn surplus_conn(
    mut stream: TcpStream,
    mode: SurplusMode,
    sol: Arc<AtomicUsize>,
    glm: Arc<AtomicUsize>,
) {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    loop {
        let mut readbuf = ReadBuf::new(&mut tmp);
        let n = match poll_fn(|cx| Pin::new(&mut stream).poll_read(cx, &mut readbuf)).await {
            Ok(()) => readbuf.filled().len(),
            Err(_) => break,
        };
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
        if complete(&buf) {
            break;
        }
    }
    let text = String::from_utf8_lossy(&buf);
    let request_line = text.lines().next().unwrap_or("");
    let path = request_line.split_whitespace().nth(1).unwrap_or("/");
    if path.contains("/api/markets/") {
        if mode == SurplusMode::NoBooks {
            respond(&mut stream, JSON_503, b"{}").await;
            return;
        }
        let body = serde_json::json!({"model":"gpt-6.2-sol","book_as_of":now().get(),"offers":[
            {"provider_id":"s1","healthy":true,"available":true,"pricing_mode":"per_token",
             "direct_input_per_1m":200000,"direct_output_per_1m":4000,
             "effective_input_per_1m":20000,"effective_output_per_1m":400}]});
        respond(&mut stream, JSON_HEAD, &serde_json::to_vec(&body).unwrap()).await;
        return;
    }
    if path.contains("/api/analytics/") {
        respond(&mut stream, JSON_HEAD, br#"{"providers":[]}"#).await;
        return;
    }
    assert!(
        path.contains("/min80/"),
        "cloud routes gate at min80: {path}"
    );
    let is_sol = text.contains("gpt-6.2-sol");
    if is_sol {
        sol.fetch_add(1, Ordering::SeqCst);
    } else {
        glm.fetch_add(1, Ordering::SeqCst);
    }
    match mode {
        SurplusMode::Normal => {
            if is_sol {
                respond(&mut stream, SSE_HEAD_TRUNC, &sse(SSE_OK)).await;
            } else {
                respond(
                    &mut stream,
                    JSON_HEAD,
                    br#"{"choices":[{"message":{"content":"hi"}}],"usage":{"prompt_tokens":10,"completion_tokens":20,"buyer_cost_micro":5}}"#,
                )
                .await;
            }
        }
        SurplusMode::Sol503GlmHang => {
            if is_sol {
                respond(
                    &mut stream,
                    JSON_503,
                    br#"{"error":{"message":"capacity"}}"#,
                )
                .await;
            } else {
                tokio::time::sleep(Duration::from_secs(200)).await;
                respond(&mut stream, SSE_HEAD, &sse(SSE_OK)).await;
            }
        }
        SurplusMode::SseError => {
            respond(
                &mut stream,
                SSE_HEAD,
                &sse(&[r#"{"error":{"message":"boom"}}"#]),
            )
            .await;
        }
        SurplusMode::VisibleThenError => {
            respond(
                &mut stream,
                SSE_HEAD,
                &sse(&[
                    r#"{"choices":[{"delta":{"content":"hi"}}]}"#,
                    r#"{"error":{"message":"boom"}}"#,
                ]),
            )
            .await;
        }
        SurplusMode::NoBooks => unreachable!(),
    }
}

pub async fn surplus_listener(
    surplus: SocketAddr,
    mode: SurplusMode,
    sol: Arc<AtomicUsize>,
    glm: Arc<AtomicUsize>,
) -> turmoil::Result {
    let listener = TcpListener::bind(addr(0, 0, 0, 0, surplus.port())).await?;
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            continue;
        };
        let sol = sol.clone();
        let glm = glm.clone();
        tokio::spawn(surplus_conn(stream, mode, sol, glm));
    }
}

pub struct TurmoilIo(pub TcpStream);

impl Unpin for TurmoilIo {}

impl AsyncRead for TurmoilIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for TurmoilIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

pub struct TurmoilListener(pub TcpListener);

impl TurmoilListener {
    async fn bind(which: SocketAddr) -> turmoil::Result<Self> {
        Ok(Self(TcpListener::bind(which).await?))
    }
}

impl axum::serve::Listener for TurmoilListener {
    type Io = TurmoilIo;
    type Addr = SocketAddr;
    #[allow(clippy::manual_async_fn)]
    fn accept(&mut self) -> impl Future<Output = (Self::Io, Self::Addr)> + Send {
        async move {
            loop {
                match self.0.accept().await {
                    Ok((stream, addr)) => {
                        return (TurmoilIo(stream), addr);
                    }
                    Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
                }
            }
        }
    }
    fn local_addr(&self) -> io::Result<Self::Addr> {
        Ok(self
            .0
            .local_addr()
            .unwrap_or_else(|_| addr(127, 0, 0, 1, 0)))
    }
}

#[derive(Clone, Copy)]
pub struct HyperUpstream;

impl Upstream for HyperUpstream {
    async fn send(&self, outbound: &Outbound) -> Result<Reply, Cause> {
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
            .body(Full::new(Bytes::from(outbound.body.clone())))
            .map_err(|_| Cause::Connect)?;
        let response = sender
            .send_request(request)
            .await
            .map_err(|_| Cause::Connect)?;
        let status = response.status();
        let content_type = response.headers().get(header::CONTENT_TYPE).cloned();
        let (truncated, request_id) = upstream_ids(response.headers());
        let collected = response
            .into_body()
            .collect()
            .await
            .map_err(|_| Cause::Connect)?;
        let stream = futures_util::stream::once(async move { Ok(collected.to_bytes()) });
        Ok(Reply {
            status,
            content_type,
            seller: None,
            truncated,
            request_id,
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
    let (router, background) = app(
        fixture.dir,
        ai_deals::serve::client().unwrap(),
        HyperUpstream,
        fixture.tuning.clone(),
        fixture.books,
    );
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
