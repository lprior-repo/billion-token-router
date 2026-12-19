use ai_deals::{
    Assignment, Failure, Heartbeat, LUNA, MAX_OUTPUT, OCTOBER, Router, Sale, failure, reply_budget,
};
use serde_json::Value;

const START: i64 = 1_797_629_721_197;
const LOCAL: f64 = 24.71;

fn offer(id: &str, seller: &str, score: f64, price: u64, now: i64) -> Sale {
    Sale {
        model: id.into(),
        provider_id: seller.into(),
        score,
        output_micro: price,
        book_ms: now,
        since_ms: now,
        floor: 99,
    }
}

fn load(router: &mut Router, offers: Vec<Sale>, now: i64) {
    let beat = Heartbeat::choose(offers, now, LOCAL);
    router.refresh(&serde_json::to_vec(&beat).unwrap());
}

fn turn(router: &Router, worker: &mut Assignment, now: i64) -> Option<Value> {
    router
        .current(worker, now as f64)
        .map(|s| serde_json::from_str(&s).unwrap())
}

fn seller(route: Option<Value>) -> Option<String> {
    route.map(|v| v["seller"].as_str().unwrap().to_string())
}

#[test]
fn a_pin_survives_outbidding_and_floor_slips_but_never_spans_an_interruption() {
    let mut router = Router::create();
    let first = Heartbeat::choose(vec![offer(LUNA, "first", 27.86, 550, START)], START, LOCAL);
    router.refresh(&serde_json::to_vec(&first).unwrap());
    assert!(router.spawn("local", START as f64).local());
    let mut active = router.spawn("auto", START as f64);
    let saved = active.saved().unwrap();
    let now = START + 60_000;
    let mut offers = vec![
        Sale {
            floor: 98,
            ..offer(LUNA, "first", 27.86, 700, now)
        },
        offer(OCTOBER, "winner", 32.4, 500, now),
    ];
    first.renewals(&mut offers, now);
    router.refresh(&serde_json::to_vec(&Heartbeat::choose(offers, now, LOCAL)).unwrap());
    let mut resumed = Assignment::restore("auto", &saved);
    for worker in [&mut active, &mut resumed] {
        let route = turn(&router, worker, now).unwrap();
        assert_eq!(route["seller"], "first");
        assert_eq!(route["price"], 700);
        assert_eq!(route["floor"], 98);
        assert_eq!(route["provider"], "surplus");
        assert_eq!(route["url"], "https://api.surplusintelligence.ai/min98/v1");
    }
    let mut fresh = router.spawn("auto", now as f64);
    assert_eq!(
        seller(turn(&router, &mut fresh, now)).as_deref(),
        Some("winner")
    );

    // Every book expires: no cloud route, and nothing is replayed from the old lease.
    assert!(turn(&router, &mut active, now + 89_999).is_some());
    assert!(turn(&router, &mut active, now + 90_000).is_none());
    assert!(active.local());

    // The seller returns after the gap with a new lease; the idle worker re-pins to it.
    let later = now + 91_000;
    load(
        &mut router,
        vec![offer(LUNA, "first", 27.86, 1, later)],
        later,
    );
    let route = turn(&router, &mut active, later).unwrap();
    assert_eq!(route["seller"], "first");
    assert_eq!(route["since"], later);
    // A restored pin from before the gap no longer matches; it re-pins to the current winner.
    assert_eq!(
        route["since"],
        turn(&router, &mut resumed, later).unwrap()["since"]
    );
}

#[test]
fn a_lost_lease_moves_to_the_next_smartest_offer_under_the_cap_not_to_local() {
    let mut router = Router::create();
    let both = |now| {
        vec![
            offer("gpt-6.2-sol", "top", 57.26, 9_000, now),
            offer("glm-5.4", "next", 41.68, 2_000, now),
        ]
    };
    load(&mut router, both(START), START);
    let mut worker = router.spawn("auto", START as f64);
    let route = turn(&router, &mut worker, START).unwrap();
    assert_eq!(
        (route["id"].as_str(), route["seller"].as_str()),
        (Some("gpt-6.2-sol"), Some("top"))
    );
    let before = worker.saved().unwrap();

    // The top seller's ask rises over the cap; the same worker steps down in intelligence only.
    let now = START + 30_000;
    let mut offers = vec![
        offer("gpt-6.2-sol", "top", 57.26, MAX_OUTPUT + 1, now),
        offer("glm-5.4", "next", 41.68, 2_000, now),
    ];
    Heartbeat::choose(both(START), START, LOCAL).renewals(&mut offers, now);
    load(&mut router, offers, now);
    let route = turn(&router, &mut worker, now).unwrap();
    assert_eq!(
        (route["id"].as_str(), route["seller"].as_str()),
        (Some("glm-5.4"), Some("next"))
    );
    assert_ne!(
        worker.saved().unwrap(),
        before,
        "the new pin must be persistable"
    );
    assert!(
        Assignment::restore("auto", &worker.saved().unwrap())
            .saved()
            .is_some()
    );
}

#[test]
fn the_price_cap_is_inclusive_and_checked_on_every_request() {
    for (price, routed) in [(0, true), (MAX_OUTPUT, true), (MAX_OUTPUT + 1, false)] {
        let mut router = Router::create();
        load(
            &mut router,
            vec![offer("gpt-6-sol", "s", 44.1, price, START)],
            START,
        );
        assert_eq!(
            !router.spawn("auto", START as f64).local(),
            routed,
            "price {price}"
        );
    }
    // A sale smuggled into the heartbeat above the cap is still refused at request time.
    let mut router = Router::create();
    let mut beat = Heartbeat::choose(
        vec![offer("gpt-6-sol", "s", 44.1, 5_000, START)],
        START,
        LOCAL,
    );
    router.refresh(&serde_json::to_vec(&beat).unwrap());
    let mut worker = router.spawn("auto", START as f64);
    assert!(turn(&router, &mut worker, START).is_some());
    beat.sale.as_mut().unwrap().output_micro = MAX_OUTPUT + 1;
    router.refresh(&serde_json::to_vec(&beat).unwrap());
    assert!(turn(&router, &mut worker, START).is_none());
}

#[test]
fn floors_outside_the_allowed_range_are_never_routed() {
    for (floor, routed) in [
        (89, false),
        (90, true),
        (99, true),
        (100, false),
        (0, false),
    ] {
        let mut router = Router::create();
        let sale = Sale {
            floor,
            ..offer("glm-5.4", "s", 41.68, 100, START)
        };
        let beat = Heartbeat {
            at_ms: START,
            local_score: Some(LOCAL),
            sale: Some(sale),
            retained: vec![],
        };
        router.refresh(&serde_json::to_vec(&beat).unwrap());
        assert_eq!(
            !router.spawn("auto", START as f64).local(),
            routed,
            "floor {floor}"
        );
    }
}

#[test]
fn malformed_state_and_unapproved_routes_cannot_authorize_cloud() {
    let mut router = Router::create();
    let mut book = Heartbeat::choose(vec![offer(LUNA, "seller", 27.86, 550, START)], START, LOCAL);
    let bytes = serde_json::to_vec(&book).unwrap();
    router.refresh(&bytes);
    let mut worker = router.spawn("auto", START as f64);
    assert!(!worker.local());
    for bad in [
        "",
        "{",
        "null",
        "[]",
        r#"{"id":"gpt-6-luna","seller":"seller"}"#,
    ] {
        assert!(Assignment::restore("auto", bad).local());
    }
    let saved = worker.saved().unwrap();
    for lane in ["local", "bulk", "unknown"] {
        assert!(turn(&router, &mut Assignment::restore(lane, &saved), START).is_none());
        assert!(router.spawn(lane, START as f64).local());
    }
    router.refresh(b"{");
    assert!(turn(&router, &mut worker, START).is_none());
    router.refresh(&bytes);
    assert!(worker.local());
    for seller in ["", "a/b", "\n", &"x".repeat(161)] {
        book.sale.as_mut().unwrap().provider_id = seller.into();
        router.refresh(&serde_json::to_vec(&book).unwrap());
        assert!(router.spawn("auto", START as f64).local());
    }
    let mut unknown = Heartbeat::choose(
        vec![offer("not-approved", "s", 99.0, 1, START)],
        START,
        LOCAL,
    );
    assert!(unknown.sale.is_none());
    unknown.sale = Some(offer("not-approved", "s", 99.0, 1, START));
    router.refresh(&serde_json::to_vec(&unknown).unwrap());
    assert!(router.spawn("auto", START as f64).local());
}

#[test]
fn rejection_moves_only_that_worker_to_a_replacement_seller() {
    let mut router = Router::create();
    load(&mut router, vec![offer(LUNA, "a", 27.86, 50, START)], START);
    let mut worker = router.spawn("auto", START as f64);
    let mut sibling = router.spawn("auto", START as f64);
    router.reject(&mut worker, START as f64);
    assert!(worker.local());
    // The failed seller is not offered again within the same heartbeat.
    assert!(router.spawn("auto", START as f64).local());
    assert!(turn(&router, &mut worker, START).is_none());
    assert_eq!(
        seller(turn(&router, &mut sibling, START)).as_deref(),
        Some("a")
    );

    // A replacement seller is picked up by the rejected worker as soon as it exists.
    load(
        &mut router,
        vec![
            offer(LUNA, "a", 27.86, 50, START),
            offer(LUNA, "b", 27.86, 60, START),
        ],
        START,
    );
    assert_eq!(
        seller(turn(&router, &mut worker, START)).as_deref(),
        Some("b")
    );
    // The same seller is eligible again only from a later heartbeat.
    load(
        &mut router,
        vec![offer(LUNA, "a", 27.86, 50, START + 1)],
        START + 1,
    );
    assert!(!router.spawn("auto", (START + 1) as f64).local());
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
        assert_eq!(book.sale.is_some(), expected);
    }
    let mut router = Router::create();
    let mut book = Heartbeat::choose(vec![offer(LUNA, "seller", 27.86, 550, START)], START, LOCAL);
    router.refresh(&serde_json::to_vec(&book).unwrap());
    let mut worker = router.spawn("auto", START as f64);
    assert!(!worker.local());
    book.local_score = Some(27.86);
    router.refresh(&serde_json::to_vec(&book).unwrap());
    assert!(turn(&router, &mut worker, START).is_none());
    book.local_score = None;
    router.refresh(&serde_json::to_vec(&book).unwrap());
    assert!(router.spawn("auto", START as f64).local());
}

#[test]
fn optional_capacity_requires_keys_public_consent_and_exact_model_pairs() {
    use ai_deals::{FREE_GLM, HUB, MART, NIM};
    let mut router = Router::create();
    let sourced = |model: &str, seller: &str, score, price| Sale {
        floor: 0,
        ..offer(model, seller, score, price, START)
    };
    let book = Heartbeat::choose(
        vec![
            sourced(MART, "deals-mart", 27.86, 688),
            sourced(FREE_GLM, "openrouter", 31.55, 0),
            sourced(NIM, "deals-nim", 46.55, 0),
            sourced(HUB, "deals-hub", 41.68, 0),
            sourced(MART, "deals-mart", 27.86, 1001),
            sourced(HUB, "deals-hub", 42.0, 1),
            sourced(NIM, "wrong", 99.0, 0),
        ],
        START,
        LOCAL,
    );
    assert_eq!(book.retained.len(), 4);
    router.refresh(&serde_json::to_vec(&book).unwrap());
    let pick = |r: &Router, lane: &str| {
        turn(r, &mut r.spawn(lane, START as f64), START)
            .map(|v| v["id"].as_str().unwrap().to_string())
    };
    router.access("openrouter", false, true);
    router.access("deals-nim", true, false);
    assert_eq!(pick(&router, "auto"), None);
    router.access("deals-mart", true, false);
    assert_eq!(pick(&router, "auto").as_deref(), Some(MART));
    let mut pinned = router.spawn("auto", START as f64);
    router.access("openrouter", true, true);
    assert_eq!(pick(&router, "auto").as_deref(), Some(FREE_GLM));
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
