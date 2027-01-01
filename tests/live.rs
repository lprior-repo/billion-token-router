use anyhow::{Context, Result, bail, ensure};
use billion_token_router::{
    heartbeat, net,
    plan::Tuning,
    serve::{ReqwestUpstream, app},
};
use futures_util::{StreamExt, stream::FuturesUnordered};
use reqwest::{Client, header};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};
use tokio::{
    net::TcpListener,
    time::{Instant, interval, timeout},
};

const CHAT: &str = r#"{"model":"auto","messages":[{"role":"system","content":"Answer with only the integer result."},{"role":"user","content":"4*8"}],"stream":true,"max_tokens":256}"#;

struct Answer {
    id: String,
    elapsed: Duration,
    billed: bool,
    route: String,
}

fn parse(bytes: &[u8]) -> Result<bool> {
    let mut content = String::new();
    let mut finished = false;
    let mut billed = false;
    for line in std::str::from_utf8(bytes)?
        .lines()
        .filter_map(|s| s.strip_prefix("data:"))
    {
        if line.trim() == "[DONE]" {
            finished = true;
            continue;
        }
        let event: Value = serde_json::from_str(line)?;
        ensure!(event["error"].is_null(), "upstream stream error");
        if let Some(text) = event
            .pointer("/choices/0/delta/content")
            .and_then(Value::as_str)
        {
            content.push_str(text);
        }
        billed |= event
            .pointer("/usage/buyer_cost_micro")
            .is_some_and(Value::is_u64);
        finished |= event
            .pointer("/choices/0/finish_reason")
            .is_some_and(Value::is_string);
    }
    ensure!(finished, "incomplete response");
    ensure!(content.trim() == "32", "answer not exactly 32");
    Ok(billed)
}

async fn prompt(client: &Client, base: &str, key: &str, n: usize, worker: usize) -> Result<Answer> {
    let start = Instant::now();
    let response = client
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(key)
        .header(header::CONTENT_TYPE, "application/json")
        .header("x-ai-deals-root", format!("wave-{}", worker % 15))
        .header("x-ai-deals-session", format!("wave-{n}-{worker}"))
        .body(CHAT)
        .send()
        .await?;
    ensure!(response.status().is_success(), "HTTP {}", response.status());
    let field = |name: &'static str| -> Result<String> {
        Ok(response
            .headers()
            .get(name)
            .context("missing response header")?
            .to_str()?
            .to_owned())
    };
    let id = field("x-ai-deals-request-id")?;
    let route = field("x-ai-deals-route")?;
    ensure!(route.starts_with("surplus/"), "non-cloud response");
    let mut bytes = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let data = chunk?;
        ensure!(bytes.len() + data.len() <= 512 * 1024, "oversize response");
        bytes.extend_from_slice(&data);
    }
    Ok(Answer {
        id,
        elapsed: start.elapsed(),
        billed: parse(&bytes)?,
        route,
    })
}

async fn status(client: &Client, base: &str) -> Result<Value> {
    let data = client
        .get(format!("{base}/status.json"))
        .send()
        .await?
        .error_for_status()?
        .bytes()
        .await?;
    Ok(serde_json::from_slice(&data)?)
}

fn count(status: &Value, path: &str) -> Result<u64> {
    status
        .pointer(path)
        .and_then(Value::as_u64)
        .with_context(|| format!("missing {path}"))
}

async fn wave(client: &Client, base: &str, key: &str, n: usize) -> Result<()> {
    let before = status(client, base).await?;
    let start = Instant::now();
    let mut pending = (0..n)
        .map(|i| prompt(client, base, key, n, i))
        .collect::<FuturesUnordered<_>>();
    let mut answers = Vec::with_capacity(n);
    let mut errors = BTreeMap::new();
    let mut sample = interval(Duration::from_millis(250));
    let mut peaks = [0; 4];
    let mut failures = 0;
    while !pending.is_empty() {
        tokio::select! {
            Some(result) = pending.next() => match result {
                Ok(answer) => answers.push(answer),
                Err(e) => {
                    *errors.entry(e.to_string()).or_insert(0usize) += 1;
                    failures += 1;
                    if failures >= 10 { break; }
                }
            },
            _ = sample.tick() => {
                let s = status(client, base).await?;
                for (peak, field) in peaks.iter_mut().zip(["/inflight", "/waiting", "/cloud_busy", "/waiting_roots"]) {
                    *peak = (*peak).max(count(&s,field)?);
                }
                let failed = count(&s,"/ledger/failovers")? - count(&before,"/ledger/failovers")?;
                if (failed >= 10 && answers.is_empty()) || (failed >= 20 && failed > answers.len() as u64) { break; }
            }
        }
    }
    let elapsed = start.elapsed();
    let after = status(client, base).await?;
    answers.sort_unstable_by_key(|a| a.elapsed);
    let percentile = |pct: usize| {
        answers
            .get((answers.len() * pct).div_ceil(100).saturating_sub(1))
            .map(|a| a.elapsed.as_millis())
    };
    let mut routes = BTreeMap::new();
    for a in &answers {
        *routes.entry(&a.route).or_insert(0usize) += 1;
    }
    eprintln!(
        "wave={n} correct={} unfinished={} errors={errors:?} routes={routes:?} elapsed={elapsed:?} billed={} p50/p95/max_ms={:?} peak_inflight/waiting/cloud/roots={peaks:?}",
        answers.len(),
        pending.len(),
        answers.iter().filter(|a| a.billed).count(),
        [percentile(50), percentile(95), percentile(100)]
    );
    for field in [
        "/ledger/arrived",
        "/ledger/cloud",
        "/ledger/local",
        "/ledger/failovers",
        "/ledger/rejected",
        "/ledger/spend",
        "/ledger/overcharges",
        "/rate_limit/responses_429",
        "/rate_limit/cooldowns",
        "/ledger/supply_cooldowns",
    ] {
        eprintln!(
            "{field}: {}",
            count(&after, field)? - count(&before, field)?
        );
    }
    ensure!(pending.is_empty() && failures == 0, "incomplete wave");
    ensure!(
        answers.iter().map(|a| &a.id).collect::<BTreeSet<_>>().len() == n,
        "missing or repeated request ID"
    );
    ensure!(
        count(&after, "/ledger/arrived")? - count(&before, "/ledger/arrived")? == n as u64,
        "wrong arrival count"
    );
    for path in [
        "/ledger/local",
        "/inflight",
        "/waiting",
        "/cloud_busy",
        "/ledger/overcharges",
    ] {
        ensure!(count(&after, path)? == 0, "unexpected {path}");
    }
    Ok(())
}

async fn local_chat(client: &Client, base: &str, gpu: &str) -> Result<()> {
    let reply = client
        .post(format!("{base}/gpu/{gpu}/v1/chat/completions"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(CHAT)
        .send()
        .await?
        .error_for_status()?;
    ensure!(
        reply
            .headers()
            .get("x-ai-deals-route")
            .context("missing pin")?
            .to_str()?
            == format!("local/RTX {gpu}"),
        "wrong card"
    );
    parse(&reply.bytes().await?).with_context(|| format!("RTX {gpu}"))?;
    Ok(())
}

async fn gpu_wave(client: &Client, base: &str) -> Result<()> {
    use ai_deals_core::domain::Gpu;
    let s5090 = u64::from(Gpu::Rtx5090.slots());
    let s3090 = u64::from(Gpu::Rtx3090.slots());
    let mut pending = [("5090", s5090 + 1), ("3090", s3090 + 1)]
        .into_iter()
        .flat_map(|(gpu, count)| (0..count).map(move |_| local_chat(client, base, gpu)))
        .collect::<FuturesUnordered<_>>();
    let mut sample = interval(Duration::from_millis(10));
    let mut saturated = false;
    let start = Instant::now();
    while !pending.is_empty() {
        tokio::select! {
            Some(result) = pending.next() => result?,
            _ = sample.tick() => {
                let state = status(client,base).await?;
                let a = count(&state,"/cards/0/busy")?;
                let b = count(&state,"/cards/1/busy")?;
                ensure!(a <= s5090 && b <= s3090, "oversubscribed: {a}/{b}");
                saturated |= a == s5090 && b == s3090 && count(&state,"/waiting")? == 2;
            }
        }
    }
    ensure!(
        saturated,
        "did not observe both cards saturated with two queued"
    );
    eprintln!(
        "pins: {}/{}; {}/{} answered 32; busy={s5090}+{s3090} waiting=2 elapsed={:?}",
        s5090 + 1,
        s5090 + 1,
        s3090 + 1,
        s3090 + 1,
        start.elapsed()
    );
    for body in [CHAT.to_owned(), CHAT.replace("\"auto\"", "\"local\"")] {
        let resp = client
            .post(format!("{base}/v1/chat/completions"))
            .bearer_auth("isolated-empty-market")
            .header(header::CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await?
            .error_for_status()?;
        ensure!(
            resp.headers()
                .get("x-ai-deals-route")
                .context("missing route")?
                .to_str()?
                .starts_with("local/RTX "),
            "expected local"
        );
        parse(&resp.bytes().await?)?;
    }
    Ok(())
}

async fn disabled(client: &Client, base: &str) -> Result<()> {
    let local = CHAT.replace("\"auto\"", "\"local\"");
    for (path, body, auth, status, code) in [
        ("gpu/5090/v1", CHAT, true, 400, "local_disabled"),
        ("gpu/3090/v1", CHAT, true, 400, "local_disabled"),
        ("v1", local.as_str(), true, 400, "local_disabled"),
        ("v1", CHAT, false, 401, "missing_credentials"),
        ("v1", CHAT, true, 503, "cloud_unavailable"),
    ] {
        let req = client
            .post(format!("{base}/{path}/chat/completions"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(body.to_owned());
        let req = if auth {
            req.bearer_auth("isolated-empty-market")
        } else {
            req
        };
        let reply = req.send().await?;
        ensure!(
            reply.status().as_u16() == status,
            "unexpected status {}",
            reply.status()
        );
        let data: Value = serde_json::from_slice(&reply.bytes().await?)?;
        ensure!(data["error"]["code"] == code, "expected {code}");
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires both real local inference servers"]
async fn live_gpu_pins_and_local_off() -> Result<()> {
    let http = Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(90))
        .build()?;
    for no_local in [true, false] {
        let books = ai_deals_core::book::Heartbeat::new(
            heartbeat::now(),
            ai_deals_core::domain::Score::try_from(24.0)?,
            Vec::new(),
        );
        let (router, _background, _) = app(
            std::path::PathBuf::new(),
            http.clone(),
            ReqwestUpstream(http.clone()),
            Tuning {
                no_local,
                ..Tuning::default()
            },
            Some(books),
        )?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let base = format!("http://{}", listener.local_addr()?);
        let check = async {
            if no_local {
                disabled(&http, &base).await?;
            } else {
                gpu_wave(&http, &base).await?;
            }
            let s = status(&http, &base).await?;
            ensure!(s["no_local"] == no_local, "incorrect mode");
            let local = count(&s, "/ledger/local")?;
            let expected_local = ai_deals_core::domain::Gpu::TOTAL_SLOTS as u64 + 4;
            ensure!(
                local == if no_local { 0 } else { expected_local },
                "unexpected local sends: {local}"
            );
            for field in [
                "/ledger/cloud",
                "/inflight",
                "/waiting",
                "/cards/0/busy",
                "/cards/1/busy",
            ] {
                ensure!(count(&s, field)? == 0, "unexpected {field}");
            }
            eprintln!("no_local={no_local}: local={local} cloud=0 queue=0 cards released");
            Ok::<(), anyhow::Error>(())
        };
        tokio::select! {
            result = axum::serve(listener,router).into_future() => bail!("listener stopped: {result:?}"),
            result = check => result?,
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "billable Surplus inference; explicit opt-in only"]
async fn live_cloud_waves() -> Result<()> {
    let key = std::env::var("SURPLUS_API_KEY").context("no Surplus credential supplied")?;
    ensure!(!key.is_empty(), "missing key");
    let dir = dirs::state_dir()
        .context("no state dir")?
        .join("billion-token-router");
    let http = net::client()
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let tuning = Tuning {
        no_local: true,
        ..Tuning::default()
    };
    let beat = heartbeat::poll(
        &http,
        &dir,
        &mut heartbeat::SpeedCache::default(),
        &tuning.surplus,
    )
    .await?;
    ensure!(
        beat.candidates(heartbeat::now()).next().is_some(),
        "no currently eligible cloud models"
    );
    let (router, background, _) =
        app(dir, http.clone(), ReqwestUpstream(http), tuning, Some(beat))?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let base = format!("http://{}", listener.local_addr()?);
    let client = Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(180))
        .build()?;
    let waves = async {
        for n in [200, 500] {
            timeout(Duration::from_secs(190), wave(&client, &base, &key, n)).await??;
        }
        Ok(())
    };
    tokio::select! {
        () = background => bail!("router stopped"),
        result = axum::serve(listener,router).into_future() => bail!("listener stopped: {result:?}"),
        result = waves => result,
    }
}
