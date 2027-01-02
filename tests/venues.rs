use axum::{
    Json, Router,
    body::Body,
    http::{HeaderMap, Request, StatusCode, Uri, header},
    routing::{get, post},
};
use billion_token_router::{
    durable::Client,
    heartbeat::now,
    net,
    plan::Tuning,
    serve::{self, ReqwestUpstream},
};
use bytes::Bytes;
use futures_util::StreamExt;
use http_body_util::BodyExt;
use parking_lot::Mutex;
use serde_json::{Value, json};
use std::{
    fs,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::net::TcpListener;
use tower::ServiceExt;

const SURPLUS: &str = "test-surplus";
const UNUSED: &str = "unsd_test-unused";
const MODEL: &str = "glm-5.4";
const ASTRA: &str = "gpt-6.3-astra";
const LUNA: &str = "gpt-5.6-luna";
const SONNET: &str = "claude-sonnet-5";
const CODER: &str = "qwen3-coder-next";
const VISION: &str = "qwen3-vl-235b-a22b-instruct";

struct Call {
    headers: HeaderMap,
    body: Value,
    unused: bool,
}

type Calls = Arc<Mutex<Vec<Call>>>;

fn surplus(model: &'static str, output: u64) -> Router {
    surplus_book(&[(model, output, &["s1"])])
}

fn surplus_book(books: &[(&'static str, u64, &'static [&str])]) -> Router {
    let books = books
        .iter()
        .map(|&(model, output, sellers)| (model, output, sellers, 500_000))
        .collect::<Vec<_>>();
    surplus_book_with_direct(&books)
}

fn surplus_book_with_direct(books: &[(&'static str, u64, &'static [&str], u64)]) -> Router {
    let markets = books
        .iter()
        .map(|(model, output, _, _)| json!({"model":model,"best_output_per_1m":output}))
        .collect::<Vec<_>>();
    let mut router = Router::new().route(
        "/api/markets",
        get(move || async move { Json(json!({"markets":markets})) }),
    );
    for &(model, output, sellers, direct_output) in books {
        router = router
            .route(
                &format!("/api/analytics/performance/{model}"),
                get(|| async { Json(json!({"providers":[]})) }),
            )
            .route(
                &format!("/api/markets/{model}"),
                get(move || async move {
                    let offers = sellers.iter().enumerate().map(|(i, seller)| json!({
                    "provider_id":seller,"healthy":true,"available":true,"pricing_mode":"per_token",
                    "direct_input_per_1m":100000,"direct_output_per_1m":direct_output,
                    "effective_input_per_1m":100,"effective_output_per_1m":output + i as u64
                })).collect::<Vec<_>>();
                    Json(json!({"model":model,"book_as_of":now().get() - 1000,"offers":offers}))
                }),
            );
    }
    router
}

fn sse_market(
    router: Router,
    path: &'static str,
    event: &'static str,
    calls: Calls,
    unused: bool,
    delayed_eof: bool,
) -> Router {
    router.route(
        path,
        post(
            move |headers: HeaderMap, Json(body): Json<Value>| async move {
                calls.lock().push(Call {
                    headers,
                    body,
                    unused,
                });
                let body = if delayed_eof {
                    let content = "visible committed content".to_owned() + &"x".repeat(9000);
                    let extra = json!({"choices":[{"index":0,"delta":{"content":content}}]});
                    let first = format!("{event}data: {extra}\n\n");
                    let chunks =
                        futures_util::stream::iter([Ok::<_, std::io::Error>(Bytes::from(first))])
                            .chain(futures_util::stream::once(async {
                                tokio::time::sleep(Duration::from_millis(50)).await;
                                Ok::<_, std::io::Error>(Bytes::new())
                            }));
                    Body::from_stream(chunks)
                } else {
                    Body::from(event)
                };
                (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "text/event-stream")],
                    body,
                )
            },
        ),
    )
}

fn unused(model: &'static str) -> Router {
    Router::new()
        .route("/api/v1/marketplace", get(move |uri: Uri| async move {
            assert_eq!(uri.query(), Some("sort=price"));
            Json(json!([{"id":model,"bestOutputPricePerM":0.002,"contextTokens":131072}]))
        }))
        .route(&format!("/api/v1/marketplace/{model}"), get(move || async move {
            Json(json!({"model":{"id":model,"contextTokens":131072},"offers":[{
                "id":"u1","inputPricePerM":0.000123,"outputPricePerM":0.002,"availableTokens":1000000
            }]}))
        }))
}

fn market(router: Router, unused: bool, status: StatusCode, calls: Calls) -> Router {
    let path = if unused {
        "/v1/chat/completions"
    } else {
        "/min80/v1/chat/completions"
    };
    router.route(
        path,
        post(
            move |headers: HeaderMap, Json(body): Json<Value>| async move {
                calls.lock().push(Call {
                    headers,
                    body,
                    unused,
                });
                let reply = if status.is_success() {
                    json!({"choices":[{"message":{"content":format!("hello {SURPLUS} {UNUSED}")}}],
                   "usage":{"prompt_tokens":10,"completion_tokens":5,"buyer_cost_micro":1}})
                } else {
                    json!({"error":{"message":format!("account rejected {SURPLUS} {UNUSED}")}})
                };
                let mut headers = HeaderMap::new();
                let other_key = if unused { SURPLUS } else { UNUSED };
                headers.insert("x-request-id", format!("id-{other_key}").parse().unwrap());
                if status == StatusCode::TOO_MANY_REQUESTS {
                    headers.insert(header::RETRY_AFTER, "60".parse().unwrap());
                }
                (status, headers, Json(reply))
            },
        ),
    )
}

async fn exercise(
    key: &str,
    unused_first: bool,
    failure: StatusCode,
    expected: StatusCode,
) -> Vec<Call> {
    let (si_status, um_status, route) = if unused_first {
        (StatusCode::OK, failure, "surplus/glm-5.4@s1")
    } else {
        (failure, StatusCode::OK, "unused_market/glm-5.4@u1")
    };
    request(
        key,
        "only/glm-5.4",
        (surplus(MODEL, 1000), si_status),
        (unused(MODEL), um_status),
        expected,
        route,
        None,
    )
    .await
}

async fn request(
    key: &str,
    model: &str,
    si_market: (Router, StatusCode),
    um_market: (Router, StatusCode),
    expected: StatusCode,
    route: &str,
    session: Option<&str>,
) -> Vec<Call> {
    let calls = Calls::default();
    let si = market(si_market.0, false, si_market.1, calls.clone());
    let um = market(um_market.0, true, um_market.1, calls.clone());
    run_venues(si, um, async |router, _client, _broker| {
        turn(router, key, model, expected, route, session).await;
    })
    .await;
    std::mem::take(&mut *calls.lock())
}

type BrokerTask = Arc<tokio::task::JoinHandle<anyhow::Result<()>>>;

async fn run_venues(
    si_app: Router,
    um_app: Router,
    exercise: impl AsyncFnOnce(Router, Client, BrokerTask),
) {
    run_venues_with_main(si_app, um_app, None, exercise).await;
}

async fn run_venues_with_main(
    si_app: Router,
    um_app: Router,
    main_key: Option<String>,
    exercise: impl AsyncFnOnce(Router, Client, BrokerTask),
) {
    let si = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let um = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tuning = Tuning {
        surplus: format!("http://{}", si.local_addr().unwrap()),
        unused: Some(format!("http://{}", um.local_addr().unwrap())),
        no_local: true,
        surplus_key: Some(SURPLUS.into()),
        unused_key: Some(UNUSED.into()),
        ..Tuning::default()
    };
    let dir = std::path::PathBuf::from("/tmp").join(format!(
        "btr-v-{}-{}",
        std::process::id(),
        si.local_addr().unwrap().port()
    ));
    fs::create_dir(&dir).unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let scores = json!({"updated":now().get() as f64 / 1000.0 - 1.0,"scores":{
        "gpt-6-3-astra":{"score":61.0,"effort":"max","name":ASTRA,"creator":"OpenAI"},
        "gpt-5-6-luna":{"score":35.0,"effort":"max","name":LUNA,"creator":"OpenAI"},
        "glm-5-4":{"score":37.2,"effort":"max","name":MODEL,"creator":"zhipu"},
        "qwen3-vl-235b-a22b-instruct":{"score":95.0,"effort":"max","name":VISION,"creator":"Alibaba"},
        "qwen4-35b-a3b":{"score":24.0,"effort":"max","name":"Qwen4 35B A3B Max","creator":"Alibaba"}
    }});
    fs::write(dir.join("benchmarks.json"), scores.to_string()).unwrap();
    let http = net::client().no_proxy().build().unwrap();
    let path = dir.join("b.sock");
    let client = Client::new(path.clone());
    let broker: BrokerTask = Arc::new(tokio::spawn(billion_token_router::durable::serve(
        path.clone(),
        dir.clone(),
    )));
    tokio::time::timeout(Duration::from_secs(5), async {
        while !path.exists() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let (router, background, _drain) = serve::app_with_broker_and_main(
        dir.clone(),
        http.clone(),
        ReqwestUpstream(http),
        tuning,
        None,
        client.clone(),
        main_key,
    )
    .await
    .unwrap();
    let result = tokio::select! {
        _ = axum::serve(si, si_app) => panic!("Surplus mock stopped"),
        _ = axum::serve(um, um_app) => panic!("Unused mock stopped"),
        _ = background => panic!("router stopped"),
        result = tokio::time::timeout(
            Duration::from_secs(5),
            exercise(router, client, broker.clone()),
        ) => result,
    };
    broker.abort();
    fs::remove_dir_all(dir).unwrap();
    result.unwrap();
}

async fn streaming_reply(router: Router) -> (Vec<u8>, Option<String>, Value) {
    let body = json!({"model":"auto","messages":[{"role":"user","content":format!("hi {SURPLUS} {UNUSED}")}],"max_tokens":50,"stream":true,
        "provider":["unexpected"],"provider_order":["unexpected"],"si_route":{"objective":"speed"}});
    let request = Request::post("/v1/chat/completions")
        .header(header::AUTHORIZATION, format!("Bearer {SURPLUS}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let headers = response.headers().clone();
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "text/event-stream"
    );
    let mut body = response.into_body();
    let mut received = Vec::new();
    let mut error = None;
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(5), body.frame())
            .await
            .unwrap();
        match frame {
            Some(Ok(frame)) => {
                if let Ok(data) = frame.into_data() {
                    received.extend_from_slice(&data);
                }
            }
            Some(Err(e)) => {
                error = Some(e.to_string());
                break;
            }
            None => break,
        }
    }
    let trace = diagnostic(router, &headers).await;
    assert_eq!(trace["response_status"], 200);
    (received, error, trace)
}

#[tokio::test]
async fn committed_sse_eof_is_unknown_and_never_replayed() {
    const VISIBLE: &str = "visible committed content";
    let calls = Calls::default();
    let si = market(surplus(MODEL, 1000), false, StatusCode::OK, calls.clone());
    let um = sse_market(
        unused(MODEL),
        "/v1/chat/completions",
        "data: {\"choices\":[{\"delta\":{\"content\":\"visible committed content\"}}]}\n\n",
        calls.clone(),
        true,
        true,
    );
    run_venues(si, um, async |router, client, _broker| {
        let (received, error, trace) = streaming_reply(router).await;
        assert_eq!(trace["stream_completed"], false);
        assert_eq!(trace["attempts"][0]["outcome"], "committed");
        let text = String::from_utf8(received).unwrap();
        assert!(text.contains(VISIBLE), "{text}");
        assert!(error.is_some(), "premature EOF must fail the response body");
        let summary = client.summary().await.unwrap();
        assert_eq!(summary.attempts, 1);
        assert_eq!(summary.failed, 1);
        assert_eq!(summary.unknown, 1);
        assert_eq!(summary.completed, 0);
    })
    .await;
    assert_eq!(calls.lock().len(), 1);
    verify(&calls.lock()[0], true, UNUSED);
}

#[tokio::test]
async fn explicit_sse_error_tail_is_an_unknown_failure_without_replay() {
    let calls = Calls::default();
    let si = market(surplus(MODEL, 1000), false, StatusCode::OK, calls.clone());
    let um = sse_market(
        unused(MODEL),
        "/v1/chat/completions",
        "data: {\"choices\":[{\"delta\":{\"content\":\"visible before error\"}}]}\n\ndata: {\"error\":{\"message\":\"upstream failed\"}}\n\ndata: [DONE]\n\n",
        calls.clone(),
        true,
        false,
    );
    run_venues(si, um, async |router, client, _broker| {
        let (received, error, trace) = streaming_reply(router).await;
        assert_eq!(trace["stream_completed"], false);
        assert_eq!(trace["attempts"][0]["outcome"], "committed");
        let text = String::from_utf8(received).unwrap();
        assert!(text.contains("visible before error"), "{text}");
        assert!(text.contains("upstream failed"), "{text}");
        assert_eq!(error, None);
        let summary = client.summary().await.unwrap();
        assert_eq!(summary.attempts, 1);
        assert_eq!(summary.failed, 1);
        assert_eq!(summary.unknown, 1);
        assert_eq!(summary.completed, 0);
    })
    .await;
    assert_eq!(calls.lock().len(), 1);
    verify(&calls.lock()[0], true, UNUSED);
}

#[tokio::test]
async fn precommit_sse_price_limit_retries_with_supply_cooldown() {
    let calls = Calls::default();
    let si = sse_market(
        surplus(MODEL, 1000),
        "/min80/v1/chat/completions",
        "data: {\"choices\":[{\"delta\":{\"content\":\"surplus streamed\"}}]}\n\ndata: [DONE]\n\n",
        calls.clone(),
        false,
        false,
    );
    let um = sse_market(
        unused(MODEL),
        "/v1/chat/completions",
        ": keep-alive\n\ndata: {\"error\":{\"code\":\"price_limit_exceeded\"}}\n\n",
        calls.clone(),
        true,
        false,
    );
    run_venues(si, um, async |router, client, _broker| {
        let (received, error, trace) = streaming_reply(router.clone()).await;
        assert_eq!(trace["stream_completed"], true);
        assert_eq!(trace["attempts"][0]["error_class"], "supply_unavailable");
        assert_eq!(trace["attempts"][1]["venue"], "surplus");
        let text = String::from_utf8(received).unwrap();
        assert!(text.contains("surplus streamed"), "{text}");
        assert_eq!(error, None);
        let summary = client.summary().await.unwrap();
        assert_eq!(summary.attempts, 2);
        assert_eq!(summary.completed, 1);
        assert_eq!(summary.failed, 1);
        assert_eq!(summary.unknown, 0);

        let response = router
            .oneshot(Request::get("/status.json").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .unwrap();
        let status: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(status["ledger"]["supply_cooldowns"], 1, "{status}");
    })
    .await;
    let calls = calls.lock();
    assert_eq!(calls.len(), 2);
    verify(&calls[0], true, UNUSED);
    verify(&calls[1], false, SURPLUS);
}

#[tokio::test]
async fn durable_broker_records_completed_attempt_and_usage() {
    let calls = Calls::default();
    let si = market(surplus(MODEL, 1000), false, StatusCode::OK, calls.clone());
    let um = market(unused(MODEL), true, StatusCode::OK, calls.clone());
    run_venues(si, um, async |router, client, _broker| {
        turn(
            router,
            SURPLUS,
            "auto",
            StatusCode::OK,
            "unused_market/glm-5.4@u1",
            None,
        )
        .await;
        let summary = client.summary().await.unwrap();
        assert_eq!(summary.attempts, 1);
        assert_eq!(summary.completed, 1);
        assert_eq!(summary.failed, 0);
        assert_eq!(summary.unknown, 0);
        assert_eq!(summary.cost_micro, 1);
    })
    .await;
    assert_eq!(calls.lock().len(), 1);
    verify(&calls.lock()[0], true, UNUSED);
}

#[tokio::test]
async fn unavailable_durable_broker_fails_closed_without_upstream() {
    let calls = Calls::default();
    let si = market(surplus(MODEL, 1000), false, StatusCode::OK, calls.clone());
    let um = market(unused(MODEL), true, StatusCode::OK, calls.clone());
    run_venues(si, um, async |router, client, broker| {
        broker.abort();
        tokio::time::timeout(Duration::from_secs(5), async {
            while client.summary().await.is_ok() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let body = json!({"model":"auto","messages":[{"role":"user","content":"hi"}]});
        let request = Request::post("/v1/chat/completions")
            .header(header::AUTHORIZATION, format!("Bearer {SURPLUS}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        let response = router.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let reply: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(reply["error"]["code"], "durable_unavailable");
    })
    .await;
    assert!(calls.lock().is_empty());
}

async fn turn(
    router: Router,
    key: &str,
    model: &str,
    expected: StatusCode,
    route: &str,
    session: Option<&str>,
) -> HeaderMap {
    let body = json!({"model":model,"messages":[{"role":"user","content":format!("hi {SURPLUS} {UNUSED}")}],"max_tokens":50,
        "provider":["unexpected"],"provider_order":["unexpected"],"si_route":{"objective":"speed"}});
    let request = Request::post("/v1/chat/completions")
        .header(header::AUTHORIZATION, format!("Bearer {key}"))
        .header(header::CONTENT_TYPE, "application/json")
        .header("x-session-id", "untrusted-id")
        .header("x-ai-deals-root", "private-root");
    let request = match session {
        Some(id) => request.header("x-ai-deals-session", id),
        None => request,
    };
    let request = request.body(Body::from(body.to_string())).unwrap();
    let (parts, body) = router.oneshot(request).await.unwrap().into_parts();
    let reply: Value = serde_json::from_slice(&body.collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(parts.status, expected, "{reply}");
    assert!(!parts.headers.contains_key("x-request-id"));
    for secret in [SURPLUS, UNUSED] {
        assert!(!reply.to_string().contains(secret));
    }
    if expected.is_success() {
        assert_eq!(
            reply["choices"][0]["message"]["content"],
            "hello **redacted** **redacted**"
        );
        assert_eq!(parts.headers["x-ai-deals-route"], route);
    } else {
        assert_eq!(
            reply["error"]["message"],
            "account rejected **redacted** **redacted**"
        );
    }
    parts.headers
}

fn numeric_header(headers: &HeaderMap, name: &'static str) -> u64 {
    let value = headers
        .get(name)
        .unwrap_or_else(|| panic!("missing {name}"))
        .to_str()
        .unwrap();
    assert!(!value.is_empty(), "empty {name}");
    assert!(
        value.bytes().all(|byte| byte.is_ascii_digit()),
        "non-numeric {name}: {value}"
    );
    value.parse().unwrap()
}

async fn diagnostic(router: Router, headers: &HeaderMap) -> Value {
    let worker_pid = numeric_header(headers, "x-ai-deals-worker-pid");
    let request_id = numeric_header(headers, "x-ai-deals-request-id");
    let response = router
        .clone()
        .oneshot(
            Request::get(format!("/diagnostics/requests/{worker_pid}/{request_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let trace: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(trace["worker_pid"], json!(worker_pid));
    assert_eq!(trace["request_id"], json!(request_id));
    for path in [
        format!("/diagnostics/requests/{}/{request_id}", worker_pid + 1),
        format!("/diagnostics/requests/{worker_pid}/{}", request_id + 1),
    ] {
        let response = router
            .clone()
            .oneshot(Request::get(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    }
    trace
}

async fn metrics(router: Router) -> String {
    let response = router
        .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    String::from_utf8(body.to_vec()).unwrap()
}

fn metric_value(metrics: &str, name: &str, expected: &[(&str, &str)]) -> Option<f64> {
    metrics.lines().find_map(|line| {
        let rest = line.strip_prefix(name)?;
        let (labels, value) = if let Some(rest) = rest.strip_prefix('{') {
            rest.split_once("} ")?
        } else {
            ("", rest.strip_prefix(' ')?)
        };
        let actual = if labels.is_empty() {
            Vec::new()
        } else {
            labels.split(',').collect::<Vec<_>>()
        };
        let expected = expected
            .iter()
            .map(|(key, value)| format!("{key}=\"{value}\""))
            .collect::<Vec<_>>();
        if actual.len() != expected.len()
            || !expected
                .iter()
                .all(|label| actual.contains(&label.as_str()))
        {
            return None;
        }
        value.trim().parse().ok()
    })
}

fn has_dispatch(metrics: &str, outcome: &str, venue: &str) -> bool {
    metric_value(
        metrics,
        "ai_deals_dispatches_total",
        &[("outcome", outcome), ("venue", venue)],
    ) == Some(1.0)
}

fn assert_metric(metrics: &str, name: &str, labels: &[(&str, &str)], expected: f64) {
    assert_eq!(
        metric_value(metrics, name, labels),
        Some(expected),
        "unexpected metric {name}"
    );
}

fn assert_type_once(metrics: &str, family: &str) {
    let prefix = format!("# TYPE {family} ");
    let count = metrics
        .lines()
        .filter(|line| line.starts_with(&prefix))
        .count();
    assert_eq!(count, 1, "unexpected TYPE count for {family}");
}

const A: &str = "surplus/glm-5.4@a";
const B: &str = "surplus/glm-5.4@b";
const C: &str = "surplus/glm-5.4@c";

async fn conversation(
    with_astra: bool,
    replies: &'static [(&str, StatusCode)],
    turns: &[(&str, &str, &str)],
) -> Vec<Call> {
    let calls = Calls::default();
    let um = Router::new().route("/api/v1/marketplace", get(|| async { Json(json!([])) }));
    let log = calls.clone();
    let mut books = vec![(MODEL, 1000, &["a", "b", "c"][..])];
    if with_astra {
        books.push((ASTRA, 50_000, &["s1"]));
    }
    let si = surplus_book(&books).route(
        "/min80/v1/chat/completions",
        post(
            move |headers: HeaderMap, Json(body): Json<Value>| async move {
                let (seller, status) = {
                    let mut calls = log.lock();
                    let reply = replies[calls.len()];
                    calls.push(Call {
                        headers,
                        body,
                        unused: false,
                    });
                    reply
                };
                let reply = if status.is_success() {
                    json!({"choices":[{"message":{"content":format!("hello {SURPLUS} {UNUSED}")}}],
                    "usage":{"prompt_tokens":10,"completion_tokens":5,"buyer_cost_micro":1}})
                } else {
                    json!({"error":{"code":"no_healthy_sellers","message":"unavailable"}})
                };
                (status, [("x-si-provider-family", seller)], Json(reply))
            },
        ),
    );
    run_venues(si, um, async |router, _client, _broker| {
        for &(session, model, route) in turns {
            turn(
                router.clone(),
                SURPLUS,
                model,
                StatusCode::OK,
                route,
                Some(session),
            )
            .await;
        }
    })
    .await;
    std::mem::take(&mut *calls.lock())
}

fn assert_orders(calls: &[Call], orders: &[&[&str]]) {
    assert_eq!(calls.len(), orders.len());
    for (call, order) in calls.iter().zip(orders) {
        assert!(!call.unused);
        assert_eq!(call.body["model"], MODEL);
        assert_eq!(call.body["provider_order"], json!(order));
        assert_eq!(call.body["provider"], json!(order));
        assert!(!call.headers.contains_key("x-ai-deals-session"));
    }
}

#[tokio::test]
async fn surplus_reuses_the_attributed_seller_only_in_its_own_session() {
    let calls = conversation(
        false,
        &[
            ("b", StatusCode::OK),
            ("b", StatusCode::OK),
            ("a", StatusCode::OK),
            ("b", StatusCode::OK),
        ],
        &[
            ("one", "auto", B),
            ("one", "auto", B),
            ("two", "auto", A),
            ("one", "auto", B),
        ],
    )
    .await;
    assert_orders(
        &calls,
        &[
            &["a", "b", "c"],
            &["b", "a", "c"],
            &["a", "b", "c"],
            &["b", "a", "c"],
        ],
    );
}

#[tokio::test]
async fn surplus_excludes_unavailable_cached_seller_and_remembers_replacement() {
    let calls = conversation(
        false,
        &[
            ("b", StatusCode::OK),
            ("b", StatusCode::SERVICE_UNAVAILABLE),
            ("c", StatusCode::OK),
            ("c", StatusCode::OK),
        ],
        &[("one", "auto", B), ("one", "auto", C), ("one", "auto", C)],
    )
    .await;
    assert_orders(
        &calls,
        &[&["a", "b", "c"], &["b", "a", "c"], &["a", "c"], &["c", "a"]],
    );
}

#[tokio::test]
async fn auto_upgrades_a_working_surplus_session_after_releasing_a_model_pin() {
    let calls = conversation(
        true,
        &[
            ("b", StatusCode::OK),
            ("b", StatusCode::OK),
            ("s1", StatusCode::OK),
        ],
        &[
            ("one", "only/glm-5.4", B),
            ("one", "only/glm-5.4", B),
            ("one", "auto", "surplus/gpt-6.3-astra@s1"),
        ],
    )
    .await;
    assert_eq!(calls.len(), 3);
    assert_orders(&calls[..2], &[&["a", "b", "c"], &["b", "a", "c"]]);
    verify_model(&calls[2], false, SURPLUS, ASTRA);
}

async fn auto(output: u64, astra_status: StatusCode, route: &str) -> Vec<Call> {
    request(
        UNUSED,
        "auto",
        (surplus(ASTRA, output), astra_status),
        (unused(LUNA), StatusCode::OK),
        StatusCode::OK,
        route,
        None,
    )
    .await
}

#[tokio::test]
async fn provisional_sonnet_outranks_measured_glm_without_an_aa_row() {
    let calls = request(
        SURPLUS,
        "auto",
        (surplus(SONNET, 50_000), StatusCode::OK),
        (unused(MODEL), StatusCode::OK),
        StatusCode::OK,
        "surplus/claude-sonnet-5@s1",
        None,
    )
    .await;
    assert_eq!(calls.len(), 1);
    verify_model(&calls[0], false, SURPLUS, SONNET);
}

#[tokio::test]
async fn provisional_coder_at_the_floor_beats_high_scoring_vision() {
    let calls = request(
        SURPLUS,
        "auto",
        (surplus(CODER, 3000), StatusCode::OK),
        (unused(VISION), StatusCode::OK),
        StatusCode::OK,
        "surplus/qwen3-coder-next@s1",
        None,
    )
    .await;
    assert_eq!(calls.len(), 1);
    verify_model(&calls[0], false, SURPLUS, CODER);
}

#[tokio::test]
async fn measured_glm_outranks_provisional_coder_and_excludes_surplus_vision() {
    let si = surplus_book(&[(VISION, 500, &["v1"]), (CODER, 1000, &["s1"])]);
    let calls = request(
        SURPLUS,
        "auto",
        (si, StatusCode::OK),
        (unused(MODEL), StatusCode::OK),
        StatusCode::OK,
        "unused_market/glm-5.4@u1",
        None,
    )
    .await;
    assert_eq!(calls.len(), 1);
    verify_model(&calls[0], true, UNUSED, MODEL);
}

#[tokio::test]
async fn auto_prefers_higher_score_at_the_cap_over_cheaper_luna() {
    let calls = auto(50_000, StatusCode::OK, "surplus/gpt-6.3-astra@s1").await;
    assert_eq!(calls.len(), 1);
    verify_model(&calls[0], false, SURPLUS, ASTRA);
}

#[tokio::test]
async fn auto_skips_astra_one_microdollar_above_the_cap() {
    let calls = auto(50_001, StatusCode::OK, "unused_market/gpt-5.6-luna@u1").await;
    assert_eq!(calls.len(), 1);
    verify_model(&calls[0], true, UNUSED, LUNA);
}

#[tokio::test]
async fn auto_retries_luna_after_astra_payment_failure() {
    let calls = auto(
        50_000,
        StatusCode::PAYMENT_REQUIRED,
        "unused_market/gpt-5.6-luna@u1",
    )
    .await;
    assert_eq!(calls.len(), 2);
    verify_model(&calls[0], false, SURPLUS, ASTRA);
    verify_model(&calls[1], true, UNUSED, LUNA);
}

fn verify(call: &Call, unused: bool, key: &str) {
    verify_model(call, unused, key, MODEL);
}

fn verify_model(call: &Call, unused: bool, key: &str, model: &str) {
    assert_eq!(call.unused, unused);
    assert_eq!(
        call.headers.get_all(header::AUTHORIZATION).iter().count(),
        1
    );
    assert_eq!(call.headers[header::AUTHORIZATION], format!("Bearer {key}"));
    assert_eq!(call.body["model"], model);
    assert_eq!(
        call.body["messages"],
        json!([{"role":"user","content":"hi **redacted** **redacted**"}])
    );
    assert!(!call.headers.contains_key("x-ai-deals-root"));
    assert!(!call.headers.contains_key("x-ai-deals-session"));
    if unused {
        assert_eq!(call.body["max_completion_tokens"], 50);
        assert!(call.body.get("max_tokens").is_none());
        let id = call.headers["x-session-id"].to_str().unwrap();
        assert_eq!(id.len(), 64);
        assert!(
            id.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        );
        assert_eq!(call.headers["x-max-input-price"], "0.000123");
        assert_eq!(call.headers["x-max-output-price"], "0.002000");
        assert_eq!(call.headers[header::USER_AGENT], "billion-token-router/2.0");
        for field in ["provider", "provider_order", "si_route"] {
            assert!(call.body.get(field).is_none());
        }
    } else {
        assert_eq!(call.body["max_tokens"], 50);
        assert!(call.body.get("max_completion_tokens").is_none());
        assert!(!call.headers.contains_key("x-session-id"));
        assert!(!call.headers.contains_key("x-max-input-price"));
        assert!(!call.headers.contains_key("x-max-output-price"));
        assert_eq!(call.body["provider"], json!(["s1"]));
        assert_eq!(call.body["provider_order"], json!(["s1"]));
        assert_eq!(call.body["si_route"], json!({"objective":"price"}));
    }
}

#[tokio::test]
async fn unused_session_is_opaque_and_stable_per_conversation() {
    async fn session_id(session: &str) -> String {
        let calls = request(
            UNUSED,
            "auto",
            (surplus(MODEL, 1000), StatusCode::OK),
            (unused(MODEL), StatusCode::OK),
            StatusCode::OK,
            "unused_market/glm-5.4@u1",
            Some(session),
        )
        .await;
        assert_eq!(calls.len(), 1);
        let call = &calls[0];
        verify(call, true, UNUSED);
        assert!(!call.body.to_string().contains(session));
        assert!(!call.headers.values().any(|value| value == session));
        call.headers["x-session-id"].to_str().unwrap().to_owned()
    }
    let first = session_id("private-session-a").await;
    assert_eq!(first, session_id("private-session-a").await);
    assert_ne!(first, session_id("private-session-b").await);
}

#[tokio::test]
async fn auto_prefers_unused_over_cheaper_surplus_for_the_same_model() {
    let calls = request(
        SURPLUS,
        "auto",
        (surplus(MODEL, 1000), StatusCode::OK),
        (unused(MODEL), StatusCode::OK),
        StatusCode::OK,
        "unused_market/glm-5.4@u1",
        None,
    )
    .await;
    assert_eq!(calls.len(), 1);
    verify(&calls[0], true, UNUSED);
}

#[tokio::test]
async fn incompatible_request_stays_on_surplus_with_field_unchanged() {
    let calls = Calls::default();
    let si = market(surplus(MODEL, 1000), false, StatusCode::OK, calls.clone());
    let um = market(unused(MODEL), true, StatusCode::OK, calls.clone());
    run_venues(si, um, async |router, _client, _broker| {
        let body = json!({"model":"auto","messages":[{"role":"user","content":format!("hi {SURPLUS} {UNUSED}")}],"max_tokens":50,"n":2,
            "provider":["unexpected"],"provider_order":["unexpected"],"si_route":{"objective":"speed"}});
        let request = Request::post("/v1/chat/completions")
            .header(header::AUTHORIZATION, format!("Bearer {SURPLUS}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        let response = router.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()["x-ai-deals-route"],
            format!("surplus/{MODEL}@s1")
        );
        let headers = response.headers().clone();
        drop(response);
        let trace = diagnostic(router, &headers).await;
        assert_eq!(trace["response_status"], json!(200));
        assert_eq!(trace["unused_incompatible"], json!(true));
    })
    .await;
    let calls = calls.lock();
    assert_eq!(calls.len(), 1);
    verify(&calls[0], false, SURPLUS);
    assert_eq!(calls[0].body["n"], 2);
}

#[tokio::test]
async fn unused_payment_failure_retries_same_model_on_surplus() {
    let calls = Calls::default();
    let si = market(surplus(MODEL, 1000), false, StatusCode::OK, calls.clone());
    let um = market(
        unused(MODEL),
        true,
        StatusCode::PAYMENT_REQUIRED,
        calls.clone(),
    );
    run_venues(si, um, async |router, _client, _broker| {
        let headers = turn(
            router.clone(),
            UNUSED,
            "only/glm-5.4",
            StatusCode::OK,
            "surplus/glm-5.4@s1",
            None,
        )
        .await;
        let upstream_session = calls.lock()[0].headers["x-session-id"]
            .to_str()
            .unwrap()
            .to_owned();
        let trace = diagnostic(router.clone(), &headers).await;
        assert_eq!(trace["response_status"], json!(200));
        assert_eq!(trace["unused_incompatible"], json!(false));
        let attempts = trace["attempts"].as_array().unwrap();
        assert_eq!(attempts.len(), 2, "unexpected attempt count");
        assert_eq!(attempts[0]["venue"], json!("unused_market"));
        assert_eq!(attempts[0]["outcome"], json!("failed"));
        assert_eq!(attempts[1]["venue"], json!("surplus"));
        assert_eq!(attempts[1]["outcome"], json!("committed"));
        let metrics = metrics(router).await;
        assert!(
            has_dispatch(&metrics, "failed", "unused_market"),
            "missing failed unused_market dispatch"
        );
        assert!(
            has_dispatch(&metrics, "committed", "surplus"),
            "missing committed surplus dispatch"
        );
        for venue in ["unused_market", "surplus"] {
            assert_metric(
                &metrics,
                "ai_deals_dispatch_seconds_count",
                &[("venue", venue)],
                1.0,
            );
            assert!(
                metric_value(
                    &metrics,
                    "ai_deals_venue_cooldown_milliseconds",
                    &[("venue", venue)],
                )
                .is_some(),
                "missing venue cooldown metric"
            );
        }
        assert_metric(&metrics, "ai_deals_durable_ready", &[], 1.0);
        assert_metric(&metrics, "ai_deals_durable_completed_total", &[], 1.0);
        assert_metric(&metrics, "ai_deals_durable_failed_total", &[], 1.0);
        for family in [
            "ai_deals_dispatches",
            "ai_deals_dispatch_seconds",
            "ai_deals_durable_ready",
            "ai_deals_durable_completed",
            "ai_deals_durable_failed",
            "ai_deals_venue_cooldown_milliseconds",
        ] {
            assert_type_once(&metrics, family);
        }
        let message = format!("hi {SURPLUS} {UNUSED}");
        let serialized = trace.to_string();
        for sensitive in [
            SURPLUS,
            UNUSED,
            "untrusted-id",
            "private-root",
            upstream_session.as_str(),
            message.as_str(),
            "hi **redacted** **redacted**",
        ] {
            assert!(
                !serialized.contains(sensitive),
                "diagnostic redaction failed"
            );
            assert!(!metrics.contains(sensitive), "metrics redaction failed");
        }
    })
    .await;
    let calls = calls.lock();
    assert_eq!(calls.len(), 2);
    verify(&calls[0], true, UNUSED);
    verify(&calls[1], false, SURPLUS);
}

#[tokio::test]
async fn surplus_retry_after_does_not_delay_lower_scoring_luna_on_unused() {
    let calls = request(
        SURPLUS,
        "auto",
        (surplus(MODEL, 3000), StatusCode::TOO_MANY_REQUESTS),
        (unused(LUNA), StatusCode::OK),
        StatusCode::OK,
        "unused_market/gpt-5.6-luna@u1",
        Some("private-session"),
    )
    .await;
    assert_eq!(calls.len(), 2);
    verify(&calls[0], false, SURPLUS);
    verify_model(&calls[1], true, UNUSED, LUNA);
}

#[tokio::test]
async fn unused_auth_failure_retries_same_model_on_surplus() {
    let calls = exercise(UNUSED, true, StatusCode::UNAUTHORIZED, StatusCode::OK).await;
    assert_eq!(calls.len(), 2);
    verify(&calls[0], true, UNUSED);
    verify(&calls[1], false, SURPLUS);
}

#[tokio::test]
async fn configured_credentials_are_scrubbed_when_both_venues_fail() {
    let calls = request(
        UNUSED,
        "only/glm-5.4",
        (surplus(MODEL, 1000), StatusCode::UNAUTHORIZED),
        (unused(MODEL), StatusCode::UNAUTHORIZED),
        StatusCode::UNAUTHORIZED,
        "",
        None,
    )
    .await;
    assert_eq!(calls.len(), 2);
    verify(&calls[0], true, UNUSED);
    verify(&calls[1], false, SURPLUS);
}

#[tokio::test]
async fn unrelated_clients_cannot_spend_stored_credentials() {
    for (key, unused) in [("unrelated", false), ("unsd_unrelated", true)] {
        let calls = exercise(
            key,
            unused,
            StatusCode::UNAUTHORIZED,
            StatusCode::UNAUTHORIZED,
        )
        .await;
        assert_eq!(calls.len(), 1);
        verify(&calls[0], unused, key);
    }
}

fn synthetic_main_key() -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let nonce = NEXT.fetch_add(1, Ordering::Relaxed);
    let digest = blake3::hash(
        format!("billion-token-router-test-{}-{nonce}", std::process::id()).as_bytes(),
    );
    let key = format!("btr-main-{digest}");
    assert_eq!(key.len(), 73);
    assert!(
        key.as_bytes()[9..]
            .iter()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(b))
    );
    key
}

async fn main_turn(
    router: Router,
    key: &str,
    model: &str,
    session: &str,
    role_claims: bool,
) -> (StatusCode, HeaderMap, Value) {
    let body = json!({"model":model,"messages":[{"role":"user","content":format!("hi {SURPLUS} {UNUSED}")}],"max_tokens":50,
        "provider":["unexpected"],"provider_order":["unexpected"],"si_route":{"objective":"speed"}});
    let request = Request::post("/v1/chat/completions")
        .header(header::AUTHORIZATION, format!("Bearer {key}"))
        .header(header::CONTENT_TYPE, "application/json")
        .header("x-session-id", "untrusted-id")
        .header("x-ai-deals-root", "private-root")
        .header("x-ai-deals-session", session);
    let request = if role_claims {
        request
            .header("x-ai-deals-role", "main")
            .header("x-ai-deals-lane", "main")
            .header("x-ai-deals-capability", "main")
            .header("x-ai-deals-capabilities", "main,premium")
    } else {
        request
    };
    let response = router
        .oneshot(request.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let (parts, body) = response.into_parts();
    let body = axum::body::to_bytes(body, 64 * 1024).await.unwrap();
    let reply = serde_json::from_slice(&body).unwrap();
    (parts.status, parts.headers, reply)
}

fn assert_cheap_reply(status: StatusCode, headers: &HeaderMap, reply: &Value) {
    assert_eq!(status, StatusCode::OK, "{reply}");
    assert_eq!(
        reply["choices"][0]["message"]["content"],
        "hello **redacted** **redacted**"
    );
    let route = headers["x-ai-deals-route"].to_str().unwrap();
    assert!(
        route == format!("surplus/{MODEL}@s1") || route == format!("unused_market/{MODEL}@u1"),
        "{route}"
    );
}

fn assert_no_main_capability_forwarded(call: &Call, main_key: &str) {
    for (name, value) in &call.headers {
        let name = name.as_str();
        assert!(!name.contains("capabil"), "forwarded header {name}");
        assert!(
            !matches!(name, "x-ai-deals-role" | "x-ai-deals-lane"),
            "forwarded header {name}"
        );
        assert!(!value.to_str().unwrap_or_default().contains(main_key));
    }
    assert!(!call.body.to_string().contains(main_key));
    for name in call.body.as_object().unwrap().keys() {
        assert!(!name.contains("capabil"), "forwarded field {name}");
        assert!(
            !matches!(
                name.as_str(),
                "role" | "ai_deals_role" | "lane" | "ai_deals_lane"
            ),
            "forwarded field {name}"
        );
    }
}

fn premium_markets(calls: Calls) -> (Router, Router) {
    let books = surplus_book_with_direct(&[
        (MODEL, 1000, &["s1"], 500_000),
        (ASTRA, 400_000, &["s1"], 2_000_000),
    ]);
    (
        market(books, false, StatusCode::OK, calls.clone()),
        market(unused(MODEL), true, StatusCode::OK, calls),
    )
}

#[tokio::test]
async fn matching_main_key_unlocks_premium_main_but_btr_auto_is_forbidden() {
    let calls = Calls::default();
    let (si, um) = premium_markets(calls.clone());
    let main_key = synthetic_main_key();
    let client_key = main_key.clone();
    let wrong_key = synthetic_main_key();
    run_venues_with_main(si, um, Some(main_key), async |router, _client, _broker| {
        let (status, headers, reply) =
            main_turn(router.clone(), &client_key, "main", "premium", true).await;
        assert_eq!(status, StatusCode::OK, "{reply}");
        assert_eq!(headers["x-ai-deals-route"], format!("surplus/{ASTRA}@s1"));
        assert_eq!(
            reply["choices"][0]["message"]["content"],
            "hello **redacted** **redacted**"
        );

        let response = router
            .clone()
            .oneshot(Request::get("/status.json").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .unwrap();
        let status: Value = serde_json::from_slice(&body).unwrap();
        let contains_premium = |plan: &Value| {
            plan.as_array()
                .unwrap()
                .iter()
                .any(|route| route["model"].as_str() == Some(ASTRA))
        };
        assert!(contains_premium(&status["main_plan"]), "{status}");
        assert!(!contains_premium(&status["plan"]), "{status}");

        let response = router
            .clone()
            .oneshot(Request::get("/status").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .unwrap();
        let text = String::from_utf8(body.to_vec()).unwrap();
        assert!(text.contains(ASTRA), "{text}");

        for (key, session) in [
            (client_key.as_str(), "auto-with-main-key"),
            (wrong_key.as_str(), "auto-with-wrong-main-key"),
        ] {
            let (status, _, reply) = main_turn(router.clone(), key, "auto", session, false).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{reply}");
        }

        let (status, headers, reply) =
            main_turn(router, SURPLUS, "auto", "ordinary-auto", false).await;
        assert_cheap_reply(status, &headers, &reply);
    })
    .await;

    let calls = calls.lock();
    assert_eq!(calls.len(), 2, "forbidden auto requests reached a venue");
    verify_model(&calls[0], false, SURPLUS, ASTRA);
    verify_model(
        &calls[1],
        calls[1].unused,
        if calls[1].unused { UNUSED } else { SURPLUS },
        MODEL,
    );
    for call in calls.iter() {
        assert_no_main_capability_forwarded(call, &client_key);
        assert_no_main_capability_forwarded(call, &wrong_key);
    }
}

#[tokio::test]
async fn main_forbids_ordinary_wrong_and_role_claimed_bearers_without_upstream() {
    let calls = Calls::default();
    let (si, um) = premium_markets(calls.clone());
    let main_key = synthetic_main_key();
    let wrong_key = synthetic_main_key();
    run_venues_with_main(si, um, Some(main_key), async |router, _client, _broker| {
        for (key, session, claims) in [
            (SURPLUS, "ordinary-bearer", false),
            (SURPLUS, "role-claims", true),
            (wrong_key.as_str(), "wrong-main-key", true),
        ] {
            let (status, _, reply) = main_turn(router.clone(), key, "main", session, claims).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{reply}");
        }
    })
    .await;

    assert!(
        calls.lock().is_empty(),
        "forbidden main requests reached a venue"
    );
}
