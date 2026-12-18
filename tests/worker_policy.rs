use ai_deals::{
    Assignment, Failure, Heartbeat, LUNA, OCTOBER, Router, Sale, failure, reply_budget, tier,
};
use serde_json::Value;

const START: i64 = 1_797_629_721_197;

fn offer(id: &str, seller: &str, score: f64, price: u64, now: i64) -> Sale {
    Sale {
        model: id.into(),
        provider_id: seller.into(),
        score,
        output_micro: price,
        book_ms: now,
        since_ms: now,
    }
}

fn turn(router: &Router, worker: &mut Assignment, now: i64) -> Option<Value> {
    router
        .current(worker, now as f64)
        .map(|s| serde_json::from_str(&s).unwrap())
}

#[test]
fn native_heartbeat_roundtrip_preserves_seller_and_never_reopens_after_expiry() {
    let mut router = Router::create();
    let first = Heartbeat::choose(vec![offer(LUNA, "first", 27.86, 550, START)], START, 24.71);
    router.refresh(&serde_json::to_vec(&first).unwrap());
    assert!(router.spawn("auto", START as f64).local());
    assert!(router.spawn("local", START as f64).local());
    let mut active = router.spawn("bulk", START as f64);
    let saved = active.saved().unwrap();
    let now = START + 60_000;
    let mut offers = vec![
        offer(LUNA, "first", 27.86, 700, now),
        offer(OCTOBER, "winner", 32.4, 500, now),
    ];
    first.renewals(&mut offers, now);
    let next = Heartbeat::choose(offers, now, 24.71);
    let bytes = serde_json::to_vec(&next).unwrap();
    router.refresh(&bytes);
    let mut resumed = Assignment::restore("bulk", &saved);
    for worker in [&mut active, &mut resumed] {
        let route = turn(&router, worker, now).unwrap();
        assert_eq!(route["seller"], "first");
        assert_eq!(route["price"], 700);
        assert_eq!(route["url"], "https://api.surplusintelligence.ai/min99/v1");
    }
    let mut new = router.spawn("bulk", now as f64);
    assert_eq!(turn(&router, &mut new, now).unwrap()["seller"], "winner");
    assert!(turn(&router, &mut active, now + 89_999).is_some());
    assert!(turn(&router, &mut active, now + 90_000).is_none());
    let later = now + 91_000;
    router.refresh(
        &serde_json::to_vec(&Heartbeat::choose(
            vec![offer(LUNA, "first", 27.86, 1, later)],
            later,
            24.71,
        ))
        .unwrap(),
    );
    assert!(turn(&router, &mut active, later).is_none());
    assert!(turn(&router, &mut resumed, later).is_none());
    assert!(!router.spawn("bulk", later as f64).local());
}

#[test]
fn malformed_state_and_unapproved_routes_cannot_authorize_cloud() {
    let mut router = Router::create();
    let mut book = Heartbeat::choose(vec![offer(LUNA, "seller", 27.86, 550, START)], START, 24.71);
    let bytes = serde_json::to_vec(&book).unwrap();
    router.refresh(&bytes);
    let mut worker = router.spawn("bulk", START as f64);
    assert!(!worker.local());
    for bad in [
        "",
        "{",
        "null",
        "[]",
        r#"{"id":"gpt-6-luna","seller":"seller"}"#,
    ] {
        assert!(Assignment::restore("bulk", bad).local());
    }
    let saved = worker.saved().unwrap();
    for lane in ["local", "auto", "unknown"] {
        assert!(turn(&router, &mut Assignment::restore(lane, &saved), START).is_none());
    }
    router.refresh(b"{");
    assert!(turn(&router, &mut worker, START).is_none());
    router.refresh(&bytes);
    assert!(worker.local());
    for seller in ["", "a/b", "\n", &"x".repeat(161)] {
        book.bulk.as_mut().unwrap().provider_id = seller.into();
        router.refresh(&serde_json::to_vec(&book).unwrap());
        assert!(router.spawn("bulk", START as f64).local());
    }
}

#[test]
fn rejection_does_not_poison_a_replacement_seller_or_a_later_heartbeat() {
    let mut router = Router::create();
    let load = |router: &mut Router, seller, now| {
        let beat = Heartbeat::choose(vec![offer(LUNA, seller, 27.86, 50, now)], now, 24.71);
        router.refresh(&serde_json::to_vec(&beat).unwrap());
    };
    load(&mut router, "a", START);
    let mut worker = router.spawn("bulk", START as f64);
    let mut sibling = router.spawn("bulk", START as f64);
    router.reject(&mut worker, START as f64);
    assert!(router.spawn("bulk", START as f64).local());
    assert_eq!(turn(&router, &mut sibling, START).unwrap()["seller"], "a");
    load(&mut router, "b", START);
    assert!(!router.spawn("bulk", START as f64).local());
    load(&mut router, "a", START + 1);
    assert!(!router.spawn("bulk", (START + 1) as f64).local());
    assert!(turn(&router, &mut worker, START + 1).is_none());
}

#[test]
fn failure_only_allows_replay_before_output_with_a_remaining_target() {
    for last in [true, false] {
        for committed in [true, false] {
            assert_eq!(failure(true, committed, last), Failure::Abort);
            assert_eq!(
                failure(false, committed, last),
                if committed || last {
                    Failure::Stop
                } else {
                    Failure::Retry
                }
            );
        }
    }
}

#[test]
fn all_context_sizes_respect_the_shared_limits() {
    for used in 0..=131_073 {
        let budget = reply_budget(used as f64, 1_050_000.0, 128_000.0);
        if used > 125_952 {
            assert_eq!(budget, 0);
        } else {
            assert_eq!(budget, 16_384.min(126_976 - used));
        }
    }
}

#[test]
fn bulk_from_first_worker_except_quality_overrides() {
    for agent in ["task", "scout", "sonic"] {
        assert!(tier(agent, "auto"));
        assert!(!tier(agent, "quality"));
    }
    assert!(!tier("reviewer", "auto"));
    assert!(!tier("unknown", "auto"));
}

#[test]
fn less_capable_or_unmeasured_workers_never_leave_the_machine() {
    for (local, score, expected) in [
        (19.0, 19.99, false),
        (19.0, 20.0, true),
        (24.71, 20.11, false),
        (24.71, 24.71, false),
        (24.71, 24.72, true),
        (0.0, 27.86, false),
    ] {
        let book = Heartbeat::choose(vec![offer(LUNA, "seller", score, 100, START)], START, local);
        assert_eq!(book.bulk.is_some(), expected);
    }
    let mut router = Router::create();
    let mut book = Heartbeat::choose(vec![offer(LUNA, "seller", 27.86, 550, START)], START, 24.71);
    router.refresh(&serde_json::to_vec(&book).unwrap());
    let mut worker = router.spawn("bulk", START as f64);
    assert!(!worker.local());
    book.local_score = Some(27.86);
    router.refresh(&serde_json::to_vec(&book).unwrap());
    assert!(turn(&router, &mut worker, START).is_none());
    book.local_score = None;
    router.refresh(&serde_json::to_vec(&book).unwrap());
    assert!(router.spawn("bulk", START as f64).local());
}

#[test]
fn optional_capacity_requires_keys_public_consent_and_exact_model_pairs() {
    use ai_deals::{FREE_GLM, HUB, MART, NIM};
    let mut router = Router::create();
    let book = Heartbeat::choose(
        vec![
            offer(MART, "deals-mart", 27.86, 688, START),
            offer(FREE_GLM, "openrouter", 31.55, 0, START),
            offer(NIM, "deals-nim", 46.55, 0, START),
            offer(HUB, "deals-hub", 41.68, 0, START),
            offer(MART, "deals-mart", 27.86, 1001, START),
            offer(HUB, "deals-hub", 42.0, 1, START),
            offer(NIM, "wrong", 99.0, 0, START),
        ],
        START,
        24.71,
    );
    assert_eq!(book.retained.len(), 4);
    router.refresh(&serde_json::to_vec(&book).unwrap());
    let pick = |r: &Router, lane: &str| {
        turn(r, &mut r.spawn(lane, START as f64), START)
            .map(|v| v["id"].as_str().unwrap().to_string())
    };
    router.access("openrouter", false, true);
    router.access("deals-nim", true, false);
    assert_eq!(pick(&router, "bulk"), None);
    router.access("deals-mart", true, false);
    assert_eq!(pick(&router, "bulk").as_deref(), Some(MART));
    let mut pinned = router.spawn("bulk", START as f64);
    router.access("openrouter", true, true);
    assert_eq!(pick(&router, "bulk").as_deref(), Some(FREE_GLM));
    assert_eq!(pick(&router, "auto"), None);
    router.access("deals-hub", true, true);
    assert_eq!(pick(&router, "auto").as_deref(), Some(HUB));
    router.access("deals-nim", true, true);
    assert_eq!(pick(&router, "auto").as_deref(), Some(NIM));
    assert_eq!(turn(&router, &mut pinned, START).unwrap()["id"], MART);
    let mut exhausted = router.spawn("auto", START as f64);
    router.reject(&mut exhausted, START as f64);
    assert!(exhausted.local());
    assert_eq!(pick(&router, "auto").as_deref(), Some(HUB));
    assert_eq!(pick(&router, "local"), None);
}
