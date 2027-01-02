use super::*;
use ai_deals_core::{
    book::{Market, Speeds},
    domain::{ModelId, Score},
};
use anyhow::Context;
use futures_util::{poll, stream};
use std::sync::atomic::Ordering;

#[derive(Clone, Default)]
struct Counted(Arc<AtomicU64>, bool);

impl Upstream for Counted {
    async fn send(&self, _: plan::Outbound<'_>) -> Result<Reply, Cause> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(Reply {
            status: if self.1 {
                StatusCode::PAYMENT_REQUIRED
            } else {
                StatusCode::OK
            },
            retry_after: None,
            content_type: None,
            seller: None,
            truncated: None,
            request_id: None,
            stream: if self.1 {
                stream::pending().boxed()
            } else {
                stream::iter([Ok(Bytes::from_static(
                    br#"{"choices":[{"message":{"content":"ok"}}]}"#,
                ))])
                .boxed()
            },
        })
    }
}

fn fixture(stalled_payment: bool, configured: &str) -> anyhow::Result<Shell<Counted>> {
    let hub = new_hub_limited(
        reqwest::Client::new(),
        Counted(Arc::default(), stalled_payment),
        true,
        Limits::default(),
    )?;
    let at = hub.at();
    let offer = serde_json::from_value(serde_json::json!({
        "provider_id":"a", "healthy":true, "available":true, "pricing_mode":"per_token",
        "effective_input_per_1m":100, "effective_output_per_1m":1000,
        "direct_input_per_1m":100000, "direct_output_per_1m":500000
    }))?;
    let market = Market::new(
        ModelId::try_from("model")?,
        Score::try_from(55.0)?,
        at,
        &[offer],
        &Speeds::new(),
        at,
    )
    .context("fresh market")?;
    hub.apply(Input::Books(Heartbeat::new(
        at,
        Score::try_from(24.0)?,
        vec![market],
    )));
    hub.ready.cancel();
    if !stalled_payment {
        hub.with(|l| l.feedback[Venue::Surplus.index()].limited(Some(Duration::from_secs(5)), 429));
    }
    Ok(Shell {
        uploads: ingress::uploads_with(&hub.limits),
        redactor: Redactor::from_env(crate::scrub::Policy::Secrets)?,
        hub,
        tuning: Arc::new(Tuning {
            no_local: true,
            surplus_key: Some(configured.to_owned()),
            ..Tuning::default()
        }),
        main: None,
    })
}

fn grant(hub: &Hub<Counted>) {
    hub.with(|l| {
        assert!(l.core.grant_cloud(hub.at(), &mut l.effects));
        l.flush();
    });
}

async fn request(shell: &Shell<Counted>) -> anyhow::Result<Response> {
    let raw = br#"{"model":"auto","messages":[{"role":"user","content":"hi"}]}"#;
    let body = Request::parse(raw)?;
    let mut headers = HeaderMap::new();
    headers.insert(
        header::AUTHORIZATION,
        HeaderValue::from_static("Bearer test"),
    );
    let active = shell.hub.drain.enter()?;
    Ok(execute(
        shell,
        Lease {
            hub: Arc::clone(&shell.hub),
            id: RequestId::new(1),
            _active: active,
            deadline: Instant::now() + REQUEST_LIMIT,
        },
        None,
        &headers,
        &body,
        raw.len(),
        &shell.redactor,
    )
    .await)
}

#[tokio::test(start_paused = true)]
async fn stalled_payment_body_pauses_only_the_reporting_venue_immediately() -> anyhow::Result<()> {
    for (configured, paused) in [("test", true), ("other", false)] {
        let shell = fixture(true, configured)?;
        let mut response = std::pin::pin!(request(&shell));
        assert!(poll!(&mut response).is_pending());
        grant(&shell.hub);
        let reply = response
            .now_or_never()
            .context("waited for payment body")??;
        assert_eq!(reply.status(), StatusCode::PAYMENT_REQUIRED);
        let body = axum::body::to_bytes(reply.into_body(), 1024).await?;
        let error: serde_json::Value = serde_json::from_slice(&body)?;
        assert_eq!(error["error"]["code"], "insufficient_credits");
        let at = shell.hub.at();
        shell.hub.with(|l| {
            assert_eq!(l.core.credit_paused(Venue::Surplus, at), paused);
            assert!(!l.core.credit_paused(Venue::UnusedMarket, at));
        });
        assert_eq!(
            shell.hub.snapshot(at).router.ledger.credit_pauses,
            u64::from(paused)
        );
        assert_eq!(shell.hub.upstream.0.load(Ordering::Relaxed), 1);
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn status_distinguishes_paused_and_healthy_venues() -> anyhow::Result<()> {
    let shell = fixture(false, "test")?;
    let snapshot = serde_json::to_value(shell.hub.snapshot(shell.hub.at()))?;
    assert_eq!(snapshot["rate_limit"]["responses_429"], 1);
    let venues = &snapshot["venue_rate_limits"];
    assert_eq!(venues["surplus"]["responses_429"], 1);
    assert_eq!(venues["unused_market"]["responses_429"], 0);
    assert_eq!(venues["unused_market"]["cooldown_ms"], 0);
    let text = cloud::status(State(shell)).await;
    assert!(text.contains("Cloud pacing surplus paused"));
    assert!(text.contains("Cloud pacing unused_market normal"));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn revoked_grants_do_not_consume_send_attempts() -> anyhow::Result<()> {
    let shell = fixture(false, "test")?;
    let mut response = std::pin::pin!(request(&shell));
    assert!(poll!(&mut response).is_pending());
    for _ in 0..32 {
        grant(&shell.hub);
        assert!(poll!(&mut response).is_pending());
    }
    assert_eq!(shell.hub.upstream.0.load(Ordering::Relaxed), 0);
    tokio::time::advance(Duration::from_secs(10)).await;
    grant(&shell.hub);
    assert_eq!(response.await?.status(), StatusCode::OK);
    let status = shell.hub.snapshot(shell.hub.at()).router;
    assert_eq!(shell.hub.upstream.0.load(Ordering::Relaxed), 1);
    assert_eq!(
        (
            status.ledger.cloud,
            status.ledger.failovers,
            status.inflight
        ),
        (1, 0, 0)
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn denied_start_keeps_the_original_receive_deadline() -> anyhow::Result<()> {
    let shell = fixture(false, "test")?;
    let mut response = std::pin::pin!(request(&shell));
    assert!(poll!(&mut response).is_pending());
    tokio::time::advance(Duration::from_secs(3)).await;
    grant(&shell.hub);
    assert!(poll!(&mut response).is_pending());
    tokio::time::advance(plan::recv_wait() - Duration::from_secs(3)).await;
    let reply = tokio::time::timeout(Duration::from_millis(1), response).await??;
    assert_eq!(reply.status(), StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(shell.hub.upstream.0.load(Ordering::Relaxed), 0);
    assert_eq!(shell.hub.snapshot(shell.hub.at()).router.inflight, 0);
    Ok(())
}
