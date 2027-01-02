use ai_deals_core::{
    book::{Heartbeat, Market, Speeds},
    core::Cause,
    domain::{Millis, ModelId, Score},
};
use anyhow::{Context, Result, bail, ensure};
use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode, header},
};
use billion_token_router::{
    heartbeat::now,
    plan::{Outbound, Tuning},
    serve::{Reply, Upstream, app},
};
use bytes::Bytes;
use futures_util::{StreamExt, future::join_all, stream};
use parking_lot::Mutex;
use serde_json::{Value, json};
use std::{io, sync::Arc, time::Duration};
use tokio::time::Instant;
use tower::ServiceExt;

const REQUESTS: usize = 200;
const COOLDOWN: Duration = Duration::from_secs(2);
fn fastest_gap(prior_successes: usize) -> Duration {
    let rate = (20 + 2 * (prior_successes / 20)).min(1000);
    Duration::from_millis(1000_u64.div_ceil(rate as u64))
}
const RATE_LIMIT_BODY: &[u8] = br#"{"error":{"message":"rate limited"}}"#;
const HEALTHY_BODY: &[u8] = br#"{"choices":[{"message":{"content":"healthy"}}],"usage":{"prompt_tokens":1,"completion_tokens":1,"buyer_cost_micro":0}}"#;

struct Call {
    at: Instant,
    request: String,
    model: String,
    providers: Value,
    order: Value,
}

#[derive(Clone, Default)]
struct ScriptedUpstream(Arc<Mutex<Vec<Call>>>, Option<&'static [u8]>);

impl Upstream for ScriptedUpstream {
    async fn send(&self, outbound: Outbound<'_>) -> Result<Reply, Cause> {
        let bytes = http_body_util::BodyExt::collect(outbound.body)
            .await
            .map_err(|_| Cause::Stream)?
            .to_bytes();
        let mut body: Value = serde_json::from_slice(&bytes).map_err(|_| Cause::Stream)?;
        let mut field = |path: &str| match body.pointer_mut(path).map(Value::take) {
            Some(Value::String(text)) => Ok(text),
            _ => Err(Cause::Stream),
        };
        let call = Call {
            at: Instant::now(),
            request: field("/messages/0/content")?,
            model: field("/model")?,
            providers: body["provider"].take(),
            order: body["provider_order"].take(),
        };
        let first = {
            let mut calls = self.0.lock();
            calls.push(call);
            calls.len() == 1
        };
        if !first && self.1.is_some() {
            tokio::time::sleep(Duration::from_millis(700)).await;
        }
        let (status, bytes, retry_after) = if first {
            match self.1 {
                Some(error) => (
                    StatusCode::SERVICE_UNAVAILABLE,
                    error,
                    Some(Duration::from_secs(30)),
                ),
                None => (
                    StatusCode::TOO_MANY_REQUESTS,
                    RATE_LIMIT_BODY,
                    Some(COOLDOWN),
                ),
            }
        } else {
            (StatusCode::OK, HEALTHY_BODY, None)
        };
        Ok(Reply {
            status,
            content_type: Some(header::HeaderValue::from_static("application/json")),
            seller: if first && self.1 == Some(NAMED_SUPPLY) {
                Some("seller-a".try_into().map_err(|_| Cause::Stream)?)
            } else {
                None
            },
            truncated: None,
            request_id: None,
            stream: stream::iter([Ok(Bytes::from_static(bytes))]).boxed(),
            retry_after,
        })
    }
}

fn market(model: &str, score: f64, seller: &str, at: Millis) -> Result<Market> {
    let offer = serde_json::from_value(json!({
        "provider_id": seller,
        "healthy": true,
        "available": true,
        "pricing_mode": "per_token",
        "direct_input_per_1m": 200_000,
        "direct_output_per_1m": 500_000,
        "effective_input_per_1m": 20_000,
        "effective_output_per_1m": 10_000,
    }))?;
    Market::new(
        ModelId::try_from(model)?,
        Score::try_from(score)?,
        at,
        &[offer],
        &Speeds::new(),
        at,
    )
    .context("seed fresh market")
}

async fn serve(router: &Router, request: Request<Body>, limit: usize) -> Result<Bytes> {
    let response = router.clone().oneshot(request).await?;
    ensure!(response.status() == StatusCode::OK, "{}", response.status());
    Ok(to_bytes(response.into_body(), limit).await?)
}

async fn upload(router: &Router, id: usize) -> Result<()> {
    let body = serde_json::to_vec(&json!({
        "model": "auto",
        "messages": [{"role": "user", "content": format!("request-{id}")}],
        "max_tokens": 1,
    }))?;
    let chunks = stream::once(async move { Ok::<_, io::Error>(Bytes::from(body)) });
    let request = Request::post("/v1/chat/completions")
        .header("x-ai-deals-root", format!("root-{}", id % 15))
        .header("x-ai-deals-session", format!("worker-{id}"))
        .header(header::AUTHORIZATION, "Bearer test-key")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::TRANSFER_ENCODING, "chunked")
        .body(Body::from_stream(chunks))?;
    let reply: Value = serde_json::from_slice(&serve(router, request, 64 * 1024).await?)?;
    ensure!(
        reply
            .pointer("/choices/0/message/content")
            .and_then(Value::as_str)
            == Some("healthy"),
        "request {id} did not receive a healthy reply"
    );
    Ok(())
}

async fn sessions_after(router: &Router, messages: Value, session: Option<&str>) -> Result<u64> {
    let mut request = Request::post("/v1/chat/completions")
        .header(header::AUTHORIZATION, "Bearer test-key")
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(session) = session {
        request = request.header("x-ai-deals-session", session);
    }
    let body = serde_json::to_vec(&json!({"model": "auto", "messages": messages}))?;
    serve(router, request.body(Body::from(body))?, 64 * 1024).await?;
    let request = Request::get("/status.json").body(Body::empty())?;
    let status: Value = serde_json::from_slice(&serve(router, request, 64 * 1024).await?)?;
    status
        .get("sessions")
        .and_then(Value::as_u64)
        .context("missing session count")
}

#[tokio::test(start_paused = true)]
async fn clients_without_session_ids_get_one_session_per_conversation() -> Result<()> {
    let at = now();
    let (router, background, _) = app(
        std::env::temp_dir(),
        reqwest::Client::new(),
        ScriptedUpstream::default(),
        Tuning {
            no_local: true,
            poll: Duration::from_secs(3600),
            ..Tuning::default()
        },
        Some(Heartbeat::new(
            at,
            Score::try_from(24.0)?,
            vec![market("model-a", 50.0, "seller-a", at)?],
        )),
    )?;
    tokio::select! {
        () = background => bail!("background stopped"),
        result = async {
            let first = json!([{"role": "user", "content": "worker 1"}]);
            let second_turn = json!([
                {"role": "user", "content": "worker 1"},
                {"role": "assistant", "content": "done"},
                {"role": "user", "content": "more"},
            ]);
            let other = json!([{"role": "user", "content": "worker 2"}]);
            ensure!(sessions_after(&router, first, None).await? == 1);
            ensure!(sessions_after(&router, second_turn.clone(), None).await? == 1);
            ensure!(sessions_after(&router, other, None).await? == 2);
            ensure!(sessions_after(&router, second_turn.clone(), Some("named")).await? == 3);
            ensure!(sessions_after(&router, second_turn, Some("named")).await? == 3);
            Ok(())
        } => result,
    }
}

fn check_calls(calls: &[Call]) -> Result<()> {
    ensure!(calls.len() == REQUESTS + 1, "one 429 must be retried once");
    let (first, rest) = calls.split_first().context("missing initial attempt")?;
    let mut seen = [false; REQUESTS];
    for call in rest {
        let id = call
            .request
            .strip_prefix("request-")
            .context("unexpected request")?
            .parse::<usize>()?;
        let slot = seen.get_mut(id).context("out-of-range request")?;
        ensure!(!*slot, "duplicate successful attempt for request {id}");
        *slot = true;
    }
    let retry = rest
        .iter()
        .find(|call| call.request == first.request)
        .context("the request that received 429 was not retried")?;
    ensure!(
        retry.at.duration_since(first.at) >= COOLDOWN,
        "retry started before the Retry-After cooldown"
    );
    ensure!(
        rest.iter()
            .all(|call| call.at.duration_since(first.at) >= COOLDOWN),
        "a new upstream attempt bypassed the global cooldown"
    );
    ensure!(
        calls.iter().all(|call| call.model == "model-a"),
        "a shared quota must not eject the best affordable model"
    );
    for (index, (previous, next)) in calls.iter().zip(rest).enumerate() {
        let gap = next.at.duration_since(previous.at);
        ensure!(
            gap >= fastest_gap(index.saturating_sub(26)),
            "upstream burst gap was only {gap:?}"
        );
    }
    Ok(())
}

async fn redacted(router: &Router, path: &str) -> Result<Bytes> {
    let request = Request::get(path).body(Body::empty())?;
    let body = serve(router, request, 256 * 1024).await?;
    let text = std::str::from_utf8(&body)?;
    for sensitive in ["test-key", "request-", "healthy"] {
        ensure!(!text.contains(sensitive), "sensitive data in {path}");
    }
    Ok(body)
}

async fn diagnostics(router: &Router) -> Result<()> {
    let metrics = redacted(router, "/metrics").await?;
    let text = std::str::from_utf8(&metrics)?;
    for metric in [
        "ai_deals_cloud_429_total 1\n",
        "ai_deals_cloud_attempts_total 201\n",
        "ai_deals_response_headers_seconds_count 200\n",
        "ai_deals_waiting 0\n",
    ] {
        ensure!(text.contains(metric), "missing metric: {metric}");
    }
    ensure!(text.ends_with("# EOF\n"), "missing metrics terminator");

    let entries: Vec<Value> = serde_json::from_slice(&redacted(router, "/logs").await?)?;
    let failed = entries
        .iter()
        .find(|e| e.get("event").and_then(Value::as_str) == Some("attempt_failed"))
        .context("missing failed attempt")?;
    ensure!(
        failed.pointer("/cause/Status").and_then(Value::as_u64) == Some(429),
        "not a 429"
    );
    let cooldown = failed
        .get("cooldown_ms")
        .and_then(Value::as_u64)
        .context("missing cooldown")?;
    ensure!(
        Duration::from_millis(cooldown) >= COOLDOWN,
        "short cooldown"
    );
    let id = failed.get("request_id").context("missing request id")?;
    ensure!(
        entries.iter().any(|e| {
            e.get("request_id") == Some(id) && e.get("status").and_then(Value::as_u64) == Some(200)
        }),
        "missing successful retry log"
    );

    let request = Request::get("/status.json").body(Body::empty())?;
    let status: Value = serde_json::from_slice(&serve(router, request, 64 * 1024).await?)?;
    ensure!(
        status.get("no_local") == Some(&Value::Bool(true)),
        "local enabled"
    );
    for (path, value) in [
        ("/rate_limit/responses_429", 1),
        ("/inflight", 0),
        ("/waiting", 0),
        ("/cloud_busy", 0),
        ("/ledger/cloud", 201),
        ("/ledger/local", 0),
        ("/ledger/failovers", 1),
        ("/ledger/spend", 0),
        ("/ledger/overcharges", 0),
    ] {
        ensure!(
            status.pointer(path).and_then(Value::as_u64) == Some(value),
            "wrong status at {path}"
        );
    }
    Ok(())
}

const NAMED_SUPPLY: &[u8] = br#"{"error":{"code":"no_healthy_trusted_sellers"}}"#;

#[tokio::test(start_paused = true)]
async fn named_supply_failure_excludes_only_that_seller_on_retry_and_next_request() -> Result<()> {
    let upstream = ScriptedUpstream(Arc::default(), Some(NAMED_SUPPLY));
    let at = now();
    let mut book = market("model-a", 50.0, "seller-a", at)?;
    book.sellers
        .extend(market("model-a", 50.0, "seller-b", at)?.sellers);
    let (router, background, _) = app(
        std::env::temp_dir(),
        reqwest::Client::new(),
        upstream.clone(),
        Tuning {
            no_local: true,
            poll: Duration::from_secs(3600),
            ..Tuning::default()
        },
        Some(Heartbeat::new(at, Score::try_from(24.0)?, vec![book])),
    )?;
    tokio::select! {
        () = background => bail!("background stopped"),
        result = async {
            upload(&router, 1).await?;
            upload(&router, 2).await?;
            let calls = upstream.0.lock();
            let [first, retry, next] = calls.as_slice() else { bail!("unexpected replay count") };
            ensure!(first.providers == json!(["seller-a", "seller-b"]));
            for call in [retry, next] {
                ensure!(call.model == "model-a");
                ensure!(call.providers == json!(["seller-b"]) && call.order == call.providers);
                ensure!(call.at.duration_since(first.at) < Duration::from_secs(5));
            }
            Ok(())
        } => result,
    }
}

#[tokio::test(start_paused = true)]
async fn supply_hints_pause_only_the_affected_model_but_unknown_hints_pause_everyone() -> Result<()>
{
    let supply: &[u8] = br#"{"error":{"code":"no_healthy_sellers"}}"#;
    let shared: &[u8] = br#"{"error":{"code":"buyer_balance_catching_up"}}"#;
    for (detail, alternative, shared_pause) in [
        (supply, true, false),
        (supply, false, false),
        (shared, true, true),
    ] {
        let upstream = ScriptedUpstream(Arc::default(), Some(detail));
        let at = now();
        let mut markets = vec![market("model-a", 50.0, "seller-a", at)?];
        if alternative {
            markets.push(market("model-b", 40.0, "seller-b", at)?);
        }
        let books = Heartbeat::new(at, Score::try_from(24.0)?, markets);
        let (router, background, _) = app(
            std::env::temp_dir(),
            reqwest::Client::new(),
            upstream.clone(),
            Tuning {
                no_local: true,
                poll: Duration::from_secs(3600),
                ..Tuning::default()
            },
            Some(books),
        )?;
        tokio::select! {
            () = background => bail!("background stopped"),
            result = async {
                let (one, two) = tokio::join!(upload(&router, 1), upload(&router, 2));
                one?;
                two?;
                let status: Value = serde_json::from_slice(&serve(&router, Request::get("/status.json").body(Body::empty())?, 65536).await?)?;
                ensure!(status["rate_limit"]["cooldowns"] == u64::from(shared_pause), "wrong global cooldown count");
                ensure!(status["ledger"]["supply_cooldowns"] == u64::from(!shared_pause), "wrong supply cooldown count");
                let calls = upstream.0.lock();
                let [first, next, last] = calls.as_slice() else { bail!("unexpected replay count") };
                ensure!(first.model == "model-a", "wrong initial route");
                if alternative && !shared_pause {
                    ensure!(next.model == "model-b" && last.model == "model-b", "failed supply retried");
                    ensure!(last.at.duration_since(first.at) < Duration::from_secs(2), "unrelated supply stalled");
                } else {
                    ensure!(next.at.duration_since(first.at) >= Duration::from_secs(30), "early restart");
                    ensure!(next.model == "model-a" && last.model == "model-a", "top model did not recover");
                }
                Ok(())
            } => result?,
        }
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn five_hundred_queued_clients_probe_failed_supply_before_ramping() -> Result<()> {
    let upstream = ScriptedUpstream(
        Arc::default(),
        Some(br#"{"error":{"code":"minimum_discount_supply_cooldown"}}"#),
    );
    let at = now();
    let books = Heartbeat::new(
        at,
        Score::try_from(24.0)?,
        vec![
            market("model-a", 50.0, "seller-a", at)?,
            market("model-b", 40.0, "seller-b", at)?,
        ],
    );
    let (router, background, _) = app(
        std::env::temp_dir(),
        reqwest::Client::new(),
        upstream.clone(),
        Tuning {
            no_local: true,
            poll: Duration::from_secs(3600),
            ..Tuning::default()
        },
        Some(books),
    )?;
    let requests = join_all((0..500).map(|id| upload(&router, id)));
    tokio::pin!(requests);
    tokio::select! {
        () = background => bail!("background stopped"),
        result = async {
            tokio::select! {
                _ = &mut requests => bail!("completed before the first reply"),
                () = tokio::time::sleep(Duration::from_millis(500)) => {}
            }
            let mid: Value = serde_json::from_slice(&serve(&router, Request::get("/status.json").body(Body::empty())?, 65536).await?)?;
            ensure!(mid["inflight"] == 500 && mid["waiting_roots"] == 15, "lost waiting clients");
            ensure!(mid["cloud_busy"] == 1 && mid["ledger"]["cloud"] == 2, "fallback burst before probe completed");
            ensure!(mid["queue"]["reasons"]["supply_probe"] == 499, "missing recovery attribution");
            ensure!(mid["queue"]["p95_ms"].as_u64().is_some_and(|ms| ms >= 400), "queue age not measured");
            let metrics = redacted(&router, "/metrics").await?;
            let text = std::str::from_utf8(&metrics)?;
            for metric in ["ai_deals_supply_cooldowns_total 1", "ai_deals_cooldowns_total 0", "ai_deals_waiting 499", "ai_deals_waiting_roots 15"] {
                ensure!(text.lines().any(|line| line == metric), "missing {metric}");
            }
            let logs: Vec<Value> = serde_json::from_slice(&redacted(&router, "/logs").await?)?;
            ensure!(logs.iter().any(|e| e["event"] == "attempt_failed" && e["cause"]["Status"] == 503 && e["model"] == "model-a"), "missing capacity failure");
            let summary = redacted(&router, "/status").await?;
            ensure!(std::str::from_utf8(&summary)?.contains("Supply: model-a paused"), "missing supply pause");
            for reply in requests.await { reply?; }
            let end: Value = serde_json::from_slice(&serve(&router, Request::get("/status.json").body(Body::empty())?, 65536).await?)?;
            ensure!(end["inflight"] == 0 && end["waiting"] == 0 && end["ledger"]["local"] == 0, "did not drain cloud-only burst");
            let calls = upstream.0.lock();
            let (first, rest) = calls.split_first().context("no calls")?;
            ensure!(first.model == "model-a" && rest.len() == 500, "unexpected retry count");
            ensure!(rest.iter().all(|c| c.model == "model-b" && c.at.duration_since(first.at) < Duration::from_secs(30)), "fallback stalled or retried blocked model");
            ensure!(rest.iter().map(|c| &c.request).collect::<std::collections::BTreeSet<_>>().len() == 500, "duplicate delivery");
            ensure!(calls.windows(2).enumerate().all(|(index,pair)| pair[1].at.duration_since(pair[0].at) >= fastest_gap(index.saturating_sub(1))), "unpaced fallback");
            ensure!(rest.last().context("no fallback")?.at.duration_since(first.at) < Duration::from_secs(20), "backlog never accelerated");
            Ok(())
        } => result,
    }
}

#[tokio::test(start_paused = true)]
async fn simultaneous_cloud_burst_backs_off_globally_and_recovers_without_a_burst() -> Result<()> {
    let upstream = ScriptedUpstream::default();
    let at = now();
    let books = Heartbeat::new(
        at,
        Score::try_from(24.0)?,
        vec![
            market("model-a", 50.0, "seller-a", at)?,
            market("model-b", 40.0, "seller-b", at)?,
        ],
    );
    let (router, background, _drain) = app(
        std::env::temp_dir(),
        reqwest::Client::new(),
        upstream.clone(),
        Tuning {
            no_local: true,
            tick: Duration::from_secs(3_600),
            poll: Duration::from_secs(86_400),
            ..Tuning::default()
        },
        Some(books),
    )?;
    tokio::select! {
        biased;
        () = background => bail!("background stopped during burst"),
        result = async {
            let replies = join_all((0..REQUESTS).map(|id| upload(&router, id))).await;
            ensure!(replies.len() == REQUESTS, "incomplete burst");
            for reply in replies {
                reply?;
            }
            check_calls(&upstream.0.lock())?;
            diagnostics(&router).await
        } => result,
    }
}

#[derive(Clone)]
struct HeldCloud {
    started: Arc<tokio::sync::Semaphore>,
    release: Arc<tokio::sync::Semaphore>,
}

impl Upstream for HeldCloud {
    async fn send(&self, _: Outbound<'_>) -> Result<Reply, Cause> {
        self.started.add_permits(1);
        self.release
            .acquire()
            .await
            .map_err(|_| Cause::Stream)?
            .forget();
        Ok(Reply {
            status: StatusCode::OK,
            content_type: Some(header::HeaderValue::from_static("application/json")),
            seller: None,
            truncated: None,
            request_id: None,
            stream: stream::iter([Ok(Bytes::from_static(HEALTHY_BODY))]).boxed(),
            retry_after: None,
        })
    }
}

#[tokio::test(start_paused = true)]
async fn five_hundred_simultaneous_cloud_requests_hold_slots_then_drain() -> Result<()> {
    let upstream = HeldCloud {
        started: Arc::new(tokio::sync::Semaphore::new(0)),
        release: Arc::new(tokio::sync::Semaphore::new(0)),
    };
    let at = now();
    let (router, background, _drain) = app(
        std::env::temp_dir(),
        reqwest::Client::new(),
        upstream.clone(),
        Tuning {
            no_local: true,
            poll: Duration::from_secs(3600),
            ..Tuning::default()
        },
        Some(Heartbeat::new(
            at,
            Score::try_from(24.0)?,
            vec![market("model-a", 50.0, "seller-a", at)?],
        )),
    )?;
    let requests = join_all((0..501).map(|id| upload(&router, id)));
    tokio::pin!(requests);
    tokio::select! {
        () = background => bail!("background stopped"),
        result = async {
            tokio::select! {
                _ = &mut requests => bail!("unexpected early completion"),
                permit = tokio::time::timeout(Duration::from_secs(30), upstream.started.acquire_many(500)) => permit??.forget(),
            }
            let status: Value = serde_json::from_slice(&serve(&router, Request::get("/status.json").body(Body::empty())?,65536).await?)?;
            ensure!(status["cloud_busy"] == 500 && status["waiting"] == 1 && status["inflight"] == 501, "unexpected admission counts");
            upstream.release.add_permits(501);
            for reply in tokio::time::timeout(Duration::from_secs(5), requests).await? { reply?; }
            ensure!(upstream.started.available_permits() == 1 && upstream.release.available_permits() == 0);
            let status: Value = serde_json::from_slice(&serve(&router, Request::get("/status.json").body(Body::empty())?,65536).await?)?;
            ensure!(status["cloud_busy"] == 0 && status["inflight"] == 0 && status["ledger"]["cloud"] == 501);
            Ok(())
        } => result,
    }
}

#[path = "burst/soak.rs"]
mod soak;
