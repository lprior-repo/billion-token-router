use ai_deals_core::{
    book::{Heartbeat, Market, Speeds},
    core::{Arrival, Attempt, Core, Effect, Input, Lane, MAX_CLOUD, MAX_WAITING, Refusal, Usage},
    domain::{CAP, Millis, ModelId, RequestId, Score, SessionId, Spend, Tokens, Venue},
};
use std::collections::BTreeSet;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn books(at: Millis) -> Result<Input> {
    let offer = serde_json::from_value(serde_json::json!({
        "provider_id":"seller", "healthy":true, "available":true, "pricing_mode":"per_token",
        "effective_input_per_1m":1000,"effective_output_per_1m":10000,
        "direct_input_per_1m":100000,"direct_output_per_1m":500000
    }))?;
    let market = Market::new(
        ModelId::try_from("model")?,
        Score::try_from(50.0)?,
        at,
        &[offer],
        &Speeds::new(),
        at,
    )?;
    let mut second = market.clone();
    second.venue = Venue::UnusedMarket;
    Ok(Input::Books(Heartbeat::new(
        at,
        Score::try_from(24.0)?,
        vec![market, second],
    )))
}

fn arrive(n: usize) -> Result<Input> {
    let session = SessionId::try_from(format!("agent-{}", n % MAX_CLOUD))?;
    Ok(Input::Arrive(Arrival {
        id: RequestId::new(n as u64),
        root: Some(session.clone()),
        session: Some(session),
        lane: Lane::Auto,
        blocked_venues: 0,
        independent_credits: 0,
        only: None,
        context: Tokens::new(4096),
        requested: Tokens::new(1024),
    }))
}

fn start(core: &mut Core, now: Millis, mask: u8, out: &mut Vec<Effect>) -> Result<RequestId> {
    assert!(out.is_empty());
    assert!(core.grant_cloud_ready(now, mask, out));
    let Some(Effect::Dispatch { id, dispatch }) = out.pop() else {
        return Err("missing grant".into());
    };
    let Attempt::Cloud(route) = dispatch.attempt else {
        return Err("unexpected local fallback".into());
    };
    assert_ne!(mask & route.venue.bit(), 0);
    assert!(route.output <= CAP);
    assert!(core.start_cloud(now, id));
    core.step(now, Input::Committed { id, seller: None }, out);
    Ok(id)
}

fn finish(core: &mut Core, now: Millis, id: RequestId, out: &mut Vec<Effect>) {
    assert!(core.committed_to(id));
    core.step(
        now,
        Input::Finished {
            id,
            usage: Some(Usage {
                prompt: Tokens::new(4096),
                completion: Tokens::new(1024),
                charged: Some(Spend::new(1)),
            }),
        },
        out,
    );
    assert!(!core.holds(id));
    assert!(out.is_empty());
}

#[cfg(target_os = "linux")]
fn rss_kib() -> Result<u64> {
    let text = std::fs::read_to_string("/proc/self/status")?;
    Ok(text
        .lines()
        .find_map(|s| s.strip_prefix("VmRSS:"))
        .and_then(|s| s.split_whitespace().next())
        .ok_or("missing RSS")?
        .parse()?)
}

#[test]
#[ignore = "24 hours of virtual time; make soak"]
fn day_of_continuous_sessions() -> Result<()> {
    let mut core = Core::paced(true);
    let mut out = Vec::new();
    let mut active = [RequestId::new(0); MAX_CLOUD];
    let turns = 24 * 60 * MAX_CLOUD;
    #[cfg(target_os = "linux")]
    let mut warm = None;
    let mut now = Millis::new(0);
    for n in 0..turns {
        now = Millis::new((n as i64 + 1) * 120);
        if n % 250 == 0 {
            core.step(now, books(now)?, &mut out);
            core.step(now, Input::Tick, &mut out);
            core.check()?;
        }
        #[cfg(target_os = "linux")]
        if (n + 1) % (60 * MAX_CLOUD) == 0 {
            let rss = rss_kib()?;
            let initial = *warm.get_or_insert(rss);
            assert!(
                rss <= initial + 32 * 1024,
                "RSS grew from {initial} to {rss} KiB"
            );
        }
        let slot = &mut active[n % MAX_CLOUD];
        if n >= MAX_CLOUD {
            finish(&mut core, now, *slot, &mut out);
        }
        core.step(now, arrive(n)?, &mut out);
        *slot = start(&mut core, now, Venue::ALL[n % 2].bit(), &mut out)?;
        assert_eq!(slot.get(), n as u64);
        if (n + 1) % MAX_CLOUD == 0 {
            let status = core.status(now);
            assert_eq!(
                (status.cloud_busy, status.sessions, status.waiting),
                (500, 500, 0)
            );
        }
    }
    assert_eq!(now.get(), 86_400_000);
    for id in active {
        finish(&mut core, now, id, &mut out);
    }
    core.check()?;
    let status = core.status(now);
    assert_eq!(status.ledger.spend.get(), turns as u64);
    assert_eq!(status.ledger.cloud, turns as u64);
    assert_eq!(
        (
            status.inflight,
            status.ledger.overcharges,
            status.ledger.rejected
        ),
        (0, 0, 0)
    );
    Ok(())
}

#[test]
fn two_thousand_burst_then_full_queue_outage_and_recovery() -> Result<()> {
    let mut core = Core::paced(true);
    let mut out = Vec::new();
    let at = Millis::new(1_000);
    core.step(at, books(at)?, &mut out);
    core.pause_cloud(at, 5000, &mut out);
    for n in 0..MAX_WAITING {
        core.step(at, arrive(n)?, &mut out);
        if n == 1999 {
            assert_eq!(core.status(at).waiting, 2000);
        }
    }
    assert!(out.is_empty());
    core.step(at, arrive(MAX_WAITING)?, &mut out);
    assert!(matches!(
        out.pop(),
        Some(Effect::Reject {
            refusal: Refusal::Busy,
            ..
        })
    ));
    let pressure = core.pressure(at.after(4999), u8::MAX);
    assert_eq!(pressure.reasons.get("cooldown"), Some(&MAX_WAITING));
    assert_eq!(
        (
            pressure.p50_ms,
            pressure.p95_ms,
            pressure.p99_ms,
            pressure.oldest_ms
        ),
        (4999, 4999, 4999, 4999)
    );
    assert!(!core.grant_cloud(at.after(4999), &mut out));
    let mut seen = BTreeSet::new();
    let mut now = at.after(5000);
    for batch in 0..MAX_WAITING / MAX_CLOUD {
        let mut active = Vec::new();
        for i in 0..MAX_CLOUD {
            if i % 250 == 0 {
                core.step(now, books(now)?, &mut out);
            }
            let id = start(&mut core, now, Venue::ALL[i % 2].bit(), &mut out)?;
            assert!(seen.insert(id));
            assert_eq!(id.get() as usize / MAX_CLOUD, batch);
            active.push(id);
            now = now.after(25);
        }
        core.check()?;
        assert!(!core.grant_cloud(now, &mut out));
        if batch == 0 {
            assert_eq!(
                core.pressure(now, u8::MAX).reasons.get("cloud_capacity"),
                Some(&(MAX_WAITING - MAX_CLOUD))
            );
        }
        for id in active {
            finish(&mut core, now, id, &mut out);
        }
    }
    assert_eq!(seen.len(), MAX_WAITING);
    let status = core.status(now);
    assert_eq!(
        (status.waiting, status.inflight, status.ledger.rejected),
        (0, 0, 1)
    );
    assert_eq!(status.ledger.spend.get(), MAX_WAITING as u64);
    core.check()?;
    Ok(())
}
