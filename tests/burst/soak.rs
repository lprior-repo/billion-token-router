use super::*;
use axum::{Json, extract::ConnectInfo};
use billion_token_router::serve::ReqwestUpstream;
use std::{collections::BTreeSet, net::SocketAddr};

fn seed() -> Result<Heartbeat> {
    let at = now();
    Ok(Heartbeat::new(
        at,
        Score::try_from(24.0)?,
        vec![market("model-a", 50.0, "seller-a", at)?],
    ))
}

fn request(agent: usize, payload: Value) -> Result<Request<Body>> {
    Ok(Request::post("/v1/chat/completions")
        .header("x-ai-deals-session", format!("agent-{agent}"))
        .header("x-ai-deals-root", format!("group-{}", agent % 25))
        .header(header::AUTHORIZATION, "Bearer test-key")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(serde_json::to_vec(&payload)?))?)
}

async fn status(router: &Router) -> Result<Value> {
    let get = Request::get("/status.json").body(Body::empty())?;
    Ok(serde_json::from_slice(&serve(router, get, 65536).await?)?)
}

#[derive(Clone)]
struct LongStream;

impl Upstream for LongStream {
    async fn send(&self, _: Outbound<'_>) -> Result<Reply, Cause> {
        let head =
            Bytes::from_static(b"data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\n");
        let tail = Bytes::from_static(b"data: {\"choices\":[{\"delta\":{\"content\":\"world\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1,\"buyer_cost_micro\":1}}\n\ndata: [DONE]\n\n");
        Ok(Reply {
            status: StatusCode::OK,
            content_type: Some(header::HeaderValue::from_static("text/event-stream")),
            seller: None,
            truncated: None,
            request_id: None,
            retry_after: None,
            stream: stream::iter([Ok(head)])
                .chain(stream::once(async move {
                    tokio::time::sleep(Duration::from_secs(180)).await;
                    Ok(tail)
                }))
                .boxed(),
        })
    }
}

#[tokio::test(start_paused = true)]
async fn five_hundred_long_streams_preserve_tails_and_billing() -> Result<()> {
    let (router, background, _drain) = app(
        std::env::temp_dir(),
        reqwest::Client::new(),
        LongStream,
        Tuning {
            no_local: true,
            poll: Duration::from_secs(3600),
            ..Tuning::default()
        },
        Some(seed()?),
    )?;
    let requests = join_all((0..500).map(|id| {
        let router = &router;
        async move {
            let input = request(id, json!({"model":"auto", "stream":true, "messages":[{"role":"user","content":"long stream"}]}))?;
            let bytes = serve(router, input, 4096).await?;
            let text = std::str::from_utf8(&bytes)?;
            ensure!(text.contains("hello") && text.contains("world") && text.matches("[DONE]").count() == 1);
            Ok::<_, anyhow::Error>(())
        }
    }));
    tokio::pin!(requests);
    tokio::select! {
        () = background => bail!("background stopped"),
        result = async {
            tokio::select! {
                _ = &mut requests => bail!("premature completion"),
                () = tokio::time::sleep(Duration::from_secs(60)) => (),
            }
            ensure!(status(&router).await?["cloud_busy"] == 500);
            for reply in tokio::time::timeout(Duration::from_secs(160), requests).await? { reply?; }
            let end = status(&router).await?;
            ensure!(end["inflight"] == 0 && end["ledger"]["cloud"] == 500 && end["ledger"]["spend"] == 500);
            Ok(())
        } => result,
    }
}

#[derive(Default)]
struct Seen {
    requests: BTreeSet<(String, bool)>,
    peers: BTreeSet<SocketAddr>,
    duplicates: usize,
}

async fn turns(router: &Router, agent: usize) -> Result<()> {
    let mut history = Vec::new();
    for turn in 0..4 {
        let tag = format!("step-{agent}-{turn}");
        history.push(json!({"role":"user", "content": tag}));
        let send = |messages: &[Value]| {
            request(
                agent,
                json!({"model":"auto","messages":messages,"tools":[{"type":"function","function":{"name":"echo","parameters":{"type":"object"}}}]}),
            )
        };
        let first: Value = serde_json::from_slice(&serve(router, send(&history)?, 65536).await?)?;
        let message = &first["choices"][0]["message"];
        ensure!(
            message["tool_calls"][0]["id"] == tag
                && message["tool_calls"][0]["function"]["name"] == "echo"
        );
        history.push(message.clone());
        history.push(json!({"role":"tool","tool_call_id":tag,"content":"ok"}));
        let answer: Value = serde_json::from_slice(&serve(router, send(&history)?, 65536).await?)?;
        ensure!(answer["choices"][0]["message"]["content"] == tag);
        history.push(answer["choices"][0]["message"].clone());
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "2000 tool continuations against an isolated loopback seller; make soak"]
async fn tool_continuations_reuse_connections_without_replay() -> Result<()> {
    let seen = Arc::new(Mutex::new(Seen::default()));
    let record = seen.clone();
    let mock = Router::new().fallback(move |ConnectInfo(peer): ConnectInfo<SocketAddr>, Json(body): Json<Value>| {
        let record = record.clone();
        async move {
            let messages = body["messages"].as_array().ok_or(StatusCode::BAD_REQUEST)?;
            let last = messages.last().ok_or(StatusCode::BAD_REQUEST)?;
            let tool = last["role"] == "tool";
            let tag = last[if tool { "tool_call_id" } else { "content" }].as_str().ok_or(StatusCode::BAD_REQUEST)?;
            if tool && (messages.len() < 2 || messages[messages.len()-2]["tool_calls"][0]["id"] != tag || last["content"] != "ok") { return Err(StatusCode::BAD_REQUEST); }
            let mut state = record.lock();
            if !state.requests.insert((tag.to_owned(), tool)) { state.duplicates += 1; }
            state.peers.insert(peer);
            let message = if tool { json!({"role":"assistant","content":tag}) } else {
                json!({"role":"assistant","tool_calls":[{"id":tag,"type":"function","function":{"name":"echo","arguments":"{}"}}]})
            };
            Ok(Json(json!({"choices":[{"message":message}],"usage":{"prompt_tokens":10,"completion_tokens":2,"buyer_cost_micro":1}})))
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let surplus = format!("http://{}", listener.local_addr()?);
    let server = axum::serve(
        listener,
        mock.into_make_service_with_connect_info::<SocketAddr>(),
    );
    let http = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let (router, background, _drain) = app(
        std::env::temp_dir(),
        http.clone(),
        ReqwestUpstream(http),
        Tuning {
            no_local: true,
            surplus,
            poll: Duration::from_secs(3600),
            ..Tuning::default()
        },
        Some(seed()?),
    )?;
    tokio::select! {
        () = background => bail!("background stopped"),
        _ = async { server.await } => bail!("mock stopped"),
        result = tokio::time::timeout(Duration::from_secs(80), join_all((0..500).map(|agent| turns(&router, agent)))) => {
            for reply in result? { reply?; }
        }
    }
    let end = status(&router).await?;
    ensure!(
        end["ledger"]["spend"] == 4000 && end["inflight"] == 0 && end["ledger"]["cloud"] == 4000
    );
    let seen = seen.lock();
    ensure!(seen.requests.len() == 4000 && seen.duplicates == 0);
    ensure!(seen.peers.len() <= 500, "insufficient connection reuse");
    Ok(())
}
