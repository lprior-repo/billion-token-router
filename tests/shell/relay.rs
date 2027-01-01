use super::sim::*;
use anyhow::{Context, Result, bail};
use axum::{
    Router,
    body::{Body, to_bytes},
};
use futures_util::{StreamExt, stream};
use tower::ServiceExt;

const HEAD: &str = "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n";
const USAGE: &str =
    "data: {\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1,\"buyer_cost_micro\":9}}\n\n";

#[derive(Clone, Copy, PartialEq)]
enum Case {
    Cancel,
    Stall,
    Resume,
    ReadError,
    Truncated,
    PrecommitLost,
    PrecommitPending,
    UpstreamPending,
    DonePending,
    Oversized,
    BufferedTimeout,
    Complete,
    LocalError(StatusCode, Option<Duration>),
    LocalConnect,
}

impl Upstream for Case {
    async fn send(&self, outbound: Outbound<'_>) -> Result<Reply, Cause> {
        let mut reply = Reply {
            status: StatusCode::OK,
            retry_after: None,
            content_type: None,
            seller: None,
            truncated: None,
            request_id: None,
            stream: stream::empty().boxed(),
        };
        match self {
            Self::Cancel => {
                reply.stream = stream::iter([Ok(Bytes::from(format!("{HEAD}{USAGE}")))])
                    .chain(stream::pending())
                    .boxed();
            }
            Self::PrecommitLost => {
                reply.stream = stream::iter([
                    Ok(Bytes::from_static(USAGE.as_bytes())),
                    Err(io::Error::other("lost response")),
                ])
                .boxed();
            }
            Self::Oversized => {
                reply.stream = stream::iter([Ok(Bytes::from(oversized()))]).boxed();
            }
            Self::DonePending => {
                reply.stream = stream::iter([
                    Ok(Bytes::from(format!("{HEAD}{USAGE}data: [DO"))),
                    Ok(Bytes::from_static(b"NE]\r\n\r")),
                    Ok(Bytes::from_static(b"\n")),
                ])
                .chain(stream::pending())
                .boxed();
            }
            Self::PrecommitPending | Self::UpstreamPending => {
                let data = if *self == Self::PrecommitPending {
                    USAGE
                } else {
                    HEAD
                };
                reply.stream = stream::iter([Ok(Bytes::from_static(data.as_bytes()))])
                    .chain(stream::pending())
                    .boxed();
            }
            Self::BufferedTimeout => reply.stream = stream::pending().boxed(),
            Self::Stall | Self::Resume | Self::ReadError | Self::Complete | Self::Truncated => {
                let prefix = stream::iter(
                    std::iter::once(Ok(Bytes::from_static(HEAD.as_bytes()))).chain((1..8).map({
                        let complete = *self == Self::Complete;
                        move |i| {
                            Ok(if i == 7 && complete {
                                Bytes::from_static(b"data: [DONE]\n\n")
                            } else {
                                Bytes::from(format!(": {i}\n\n"))
                            })
                        }
                    })),
                );
                let last = match self {
                    Self::Stall => Some(Ok(Bytes::from_static(USAGE.as_bytes()))),
                    Self::Resume => Some(Ok(Bytes::from(format!("{USAGE}data: [DONE]\n\n")))),
                    Self::ReadError => Some(Err(io::Error::other("upstream stopped"))),
                    _ => None,
                };
                reply.stream = prefix.chain(stream::iter(last)).boxed();
            }
            Self::LocalConnect | Self::LocalError(..) => {
                let body = if outbound.url.contains("127.0.0.1:") {
                    tokio::time::sleep(Duration::from_millis(120)).await;
                    let Self::LocalError(status, hint) = *self else {
                        return Err(Cause::Connect);
                    };
                    reply.status = status;
                    reply.retry_after = hint;
                    "local error"
                } else {
                    reply.status = StatusCode::TOO_MANY_REQUESTS;
                    reply.retry_after = Some(Duration::from_secs(15));
                    r#"{"error":"cloud error","usage":{"prompt_tokens":1,"buyer_cost_micro":9}}"#
                };
                reply.stream = stream::iter([Ok(Bytes::from_static(body.as_bytes()))]).boxed();
            }
        }
        Ok(reply)
    }
}

fn oversized() -> String {
    let pad = "x".repeat(ai_deals_core::wire::PRECOMMIT_LIMIT + 10);
    format!("{HEAD}:{pad}\n\n{USAGE}data: [DONE]\n\n")
}

#[tokio::test(start_paused = true)]
async fn oversized_first_chunk_preserves_suffix_and_bill() -> Result<()> {
    let (router, background, _) = app(
        PathBuf::new(),
        reqwest::Client::new(),
        Case::Oversized,
        Tuning::default(),
        Some(books(vec![sol_market()])),
    )?;
    let response = tokio::select! {
        () = background => bail!("router background stopped"),
        reply = router.clone().oneshot(post()?) => reply?,
    };
    let expected = oversized();
    assert_eq!(
        to_bytes(response.into_body(), expected.len()).await?,
        expected
    );
    let status = serde_json::from_slice(&get(&router, "/status.json").await?)?;
    super::assert_u64(&status, "/ledger/spend", 9);
    super::assert_u64(&status, "/inflight", 0);
    Ok(())
}

async fn get(router: &Router, path: &str) -> Result<Bytes> {
    let response = router
        .clone()
        .oneshot(Request::get(path).body(Body::empty())?)
        .await?;
    assert_eq!(response.status(), StatusCode::OK);
    Ok(to_bytes(response.into_body(), 65536).await?)
}

fn post() -> Result<Request<Body>> {
    Ok(Request::post("/v1/chat/completions")
        .header(header::AUTHORIZATION, "Bearer test")
        .body(Body::from(chat_body("auto", true)))?)
}

#[tokio::test(start_paused = true)]
async fn full_relay_preserves_the_prefix_and_one_terminal_result() -> Result<()> {
    for case in [
        Case::Stall,
        Case::Resume,
        Case::ReadError,
        Case::Truncated,
        Case::Complete,
        Case::Cancel,
    ] {
        let (router, background, drain) = app(
            PathBuf::new(),
            reqwest::Client::new(),
            case,
            Tuning {
                no_local: true,
                idle: Duration::from_secs(1),
                poll: Duration::from_secs(3600),
                ..Tuning::default()
            },
            Some(books(vec![sol_market()])),
        )?;
        let response = tokio::select! {
            () = background => bail!("router background stopped"),
            reply = router.clone().oneshot(post()?) => reply?,
        };
        assert_eq!(response.status(), StatusCode::OK);
        let mut stream = Some(response.into_body().into_data_stream());
        if case == Case::Cancel {
            drop(stream.take());
        }
        drain.begin();
        if case == Case::Resume {
            assert!(
                tokio::time::timeout(Duration::from_millis(500), drain.drained())
                    .await
                    .is_err()
            );
            let reader = stream.as_mut().context("resuming reader")?;
            assert_eq!(reader.next().await.context("head")??, HEAD);
        }
        tokio::time::timeout(Duration::from_secs(2), drain.drained()).await?;
        let status: serde_json::Value =
            serde_json::from_slice(&get(&router, "/status.json").await?)?;
        for path in ["/inflight", "/cloud_busy", "/ledger/failovers"] {
            super::assert_u64(&status, path, 0);
        }
        super::assert_u64(&status, "/ledger/cloud", 1);
        let billed = matches!(case, Case::Cancel | Case::Stall | Case::Resume);
        super::assert_u64(&status, "/ledger/spend", if billed { 9 } else { 0 });
        super::assert_u64(&status, "/ledger/overcharges", u64::from(billed));
        let failed = matches!(case, Case::Stall | Case::ReadError | Case::Truncated);
        let metric = format!("ai_deals_stream_errors_total {}", u8::from(failed));
        let metrics = get(&router, "/metrics").await?;
        assert!(
            std::str::from_utf8(&metrics)?
                .lines()
                .any(|line| line == metric)
        );
        let events: Vec<serde_json::Value> = serde_json::from_slice(&get(&router, "/logs").await?)?;
        assert_eq!(
            events
                .iter()
                .filter(|e| e["event"] == "stream_failed")
                .count(),
            usize::from(failed)
        );
        if failed {
            let direction = if case == Case::Stall {
                "downstream"
            } else {
                "upstream"
            };
            assert!(
                events
                    .iter()
                    .any(|e| e["event"] == "stream_failed" && e["direction"] == direction)
            );
        }
        if let Some(mut stream) = stream {
            if case != Case::Resume {
                assert_eq!(stream.next().await.context("head")??, HEAD);
            }
            for i in 1..8 {
                let expected = if case == Case::Complete && i == 7 {
                    "data: [DONE]\n\n".to_owned()
                } else {
                    format!(": {i}\n\n")
                };
                assert_eq!(stream.next().await.context("prefix")??, expected);
            }
            if failed {
                assert!(matches!(stream.next().await, Some(Err(_))));
            } else if case == Case::Resume {
                assert_eq!(
                    stream.next().await.context("ninth chunk")??,
                    format!("{USAGE}data: [DONE]\n\n")
                );
            }
            assert!(stream.next().await.is_none());
        }
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn split_done_finishes_before_transport_eof() -> Result<()> {
    let (router, background, _) = app(
        PathBuf::new(),
        reqwest::Client::new(),
        Case::DonePending,
        Tuning::default(),
        Some(books(vec![sol_market()])),
    )?;
    let response = tokio::select! {
        () = background => bail!("router background stopped"),
        reply = router.clone().oneshot(post()?) => reply?,
    };
    let bytes = tokio::time::timeout(Duration::from_secs(1), to_bytes(response.into_body(), 1024))
        .await??;
    assert_eq!(bytes, format!("{HEAD}{USAGE}data: [DONE]\r\n\r\n"));
    let status = serde_json::from_slice(&get(&router, "/status.json").await?)?;
    for (path, n) in [
        ("/ledger/spend", 9),
        ("/ledger/cloud", 1),
        ("/cloud_busy", 0),
        ("/inflight", 0),
    ] {
        super::assert_u64(&status, path, n);
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn request_deadline_limits_reads_writes_and_uncommitted_spend() -> Result<()> {
    for case in [Case::PrecommitPending, Case::UpstreamPending, Case::Stall] {
        let (router, background, drain) = app(
            PathBuf::new(),
            reqwest::Client::new(),
            case,
            Tuning {
                cloud_first: Duration::from_secs(1800),
                idle: Duration::from_secs(1800),
                poll: Duration::from_secs(3600),
                tick: Duration::from_secs(3600),
                ..Tuning::default()
            },
            Some(books(vec![sol_market()])),
        )?;
        let started = tokio::time::Instant::now();
        let response = tokio::select! {
            () = background => bail!("router background stopped"),
            reply = router.clone().oneshot(post()?) => reply?,
        };
        drain.begin();
        drain.drained().await;
        assert_eq!(started.elapsed(), Duration::from_secs(19 * 60));
        if case == Case::PrecommitPending {
            assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
        } else {
            assert!(to_bytes(response.into_body(), 1024).await.is_err());
            let metrics = get(&router, "/metrics").await?;
            let text = std::str::from_utf8(&metrics)?;
            for (counter, n) in [
                ("stream_deadlines", 1),
                ("upstream_stream_errors", 0),
                ("downstream_stalls", 0),
            ] {
                assert!(text.contains(&format!("ai_deals_{counter}_total {n}\n")));
            }
        }
        let status = serde_json::from_slice(&get(&router, "/status.json").await?)?;
        let spend = if case == Case::UpstreamPending { 0 } else { 9 };
        for (path, n) in [
            ("/ledger/spend", spend),
            ("/ledger/cloud", 1),
            ("/cloud_busy", 0),
            ("/inflight", 0),
            ("/ledger/local", 0),
        ] {
            super::assert_u64(&status, path, n);
        }
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn ambiguous_attempts_never_replay_or_lose_a_received_bill() -> Result<()> {
    for (case, expected, spend) in [
        (Case::PrecommitLost, StatusCode::BAD_GATEWAY, 9),
        (Case::BufferedTimeout, StatusCode::GATEWAY_TIMEOUT, 0),
    ] {
        let (router, background, _) = app(
            PathBuf::new(),
            reqwest::Client::new(),
            case,
            Tuning {
                cloud_first: Duration::from_secs(2),
                local_first: Duration::from_secs(60),
                ..Tuning::default()
            },
            Some(books(vec![sol_market(), glm_market()])),
        )?;
        let request = Request::post("/v1/chat/completions")
            .header(header::AUTHORIZATION, "Bearer test")
            .body(Body::from(chat_body("auto", case == Case::PrecommitLost)))?;
        let started = tokio::time::Instant::now();
        let reply = tokio::select! {
            () = background => bail!("router background stopped"),
            reply = router.clone().oneshot(request) => reply?,
        };
        assert!(started.elapsed() < Duration::from_secs(3));
        assert_eq!(reply.status(), expected);
        let body: serde_json::Value =
            serde_json::from_slice(&to_bytes(reply.into_body(), 1024).await?)?;
        assert_eq!(body["error"]["code"], "outcome_unknown");
        let status = serde_json::from_slice(&get(&router, "/status.json").await?)?;
        for (key, n) in [
            ("/ledger/cloud", 1),
            ("/ledger/local", 0),
            ("/ledger/spend", spend),
            ("/inflight", 0),
        ] {
            super::assert_u64(&status, key, n);
        }
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn retry_after_belongs_to_the_returned_failure() -> Result<()> {
    for case in [
        Case::LocalError(StatusCode::SERVICE_UNAVAILABLE, None),
        Case::LocalError(
            StatusCode::SERVICE_UNAVAILABLE,
            Some(Duration::from_secs(300)),
        ),
        Case::LocalError(
            StatusCode::TOO_MANY_REQUESTS,
            Some(Duration::from_secs(300)),
        ),
        Case::LocalConnect,
    ] {
        let at = now();
        let expiring_sol = Market::new(
            ModelId::try_from("gpt-6.2-sol")?,
            Score::try_from(53.8)?,
            at.after(-(ai_deals_core::book::TTL_MS - 200)),
            &[offer("s1", 200_000, 4_000, 20_000, 400)],
            &Speeds::new(),
            at,
        )?;
        let (router, background, _) = app(
            PathBuf::new(),
            reqwest::Client::new(),
            case,
            Tuning {
                poll: Duration::from_secs(3600),
                ..Tuning::default()
            },
            Some(books(vec![expiring_sol])),
        )?;
        let reply = tokio::select! {
            () = background => bail!("router background stopped"),
            reply = router.clone().oneshot(post()?) => reply?,
        };
        let status: serde_json::Value =
            serde_json::from_slice(&get(&router, "/status.json").await?)?;
        super::assert_u64(&status, "/ledger/local", 2);
        super::assert_u64(&status, "/ledger/cloud", 1);
        super::assert_u64(&status, "/ledger/overcharges", 1);
        super::assert_u64(&status, "/rate_limit/responses_429", 1);
        assert_eq!(status["ejected"], serde_json::json!([]));
        assert!(
            status["rate_limit"]["cooldown_ms"]
                .as_u64()
                .is_some_and(|ms| (1..60_000).contains(&ms))
        );
        if let Case::LocalError(code, _) = case {
            assert_eq!(reply.status(), code);
            assert!(!reply.headers().contains_key(header::RETRY_AFTER));
            assert_eq!(to_bytes(reply.into_body(), 128).await?, "local error");
        } else {
            assert_eq!(reply.status(), StatusCode::TOO_MANY_REQUESTS);
            assert!(
                reply.headers()[header::RETRY_AFTER]
                    .to_str()?
                    .parse::<u64>()?
                    >= 15
            );
            let detail: serde_json::Value =
                serde_json::from_slice(&to_bytes(reply.into_body(), 128).await?)?;
            assert_eq!(detail["error"], "cloud error");
        }
    }
    Ok(())
}
