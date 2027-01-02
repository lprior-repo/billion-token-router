use ai_deals_core::{
    book::{Heartbeat, MAX_SELLERS, Market, Offer, Pick, Route, Seller, Speeds, TTL_MS, speeds},
    core::{
        Arrival, Attempt, Cause, Core, Dispatch, Effect, Input, Lane, MAX_TRIED, MIN_ROOM, REPLY,
        Refusal, TEMPLATE_MARGIN, Usage, WINDOW, reply_budget,
    },
    domain::{
        CAP, Discount, Exposure, Floor, Gpu, Invalid, LOCAL_MODEL, Micro, Millis, ModelId,
        RequestId, Score, SellerId, SessionId, Spend, Tokens, Tps, Venue,
    },
    wire::{Body, PRECOMMIT_LIMIT, Precommit, TAIL, Tail, Verdict, classify, mend_escapes, usage},
};
use proptest::{collection, option::of, prelude::*};
use serde_json::{Map, Number, Value, json};
use std::collections::{BTreeMap, VecDeque};

const BASE: i64 = 1_000_000;

fn name() -> impl Strategy<Value = String> {
    prop_oneof!["p[0-3]", "[A-Za-z0-9._-]{1,40}"]
}

fn rid() -> impl Strategy<Value = RequestId> {
    prop_oneof![0..(Gpu::TOTAL_SLOTS as u64 + 4), any::<u64>()].prop_map(RequestId::new)
}

fn tokens(admissible: u32) -> impl Strategy<Value = Tokens> {
    prop_oneof![3 => 0..=admissible, 1 => any::<u32>()].prop_map(Tokens::new)
}

fn seller_id() -> impl Strategy<Value = SellerId> {
    name().prop_map(|s| SellerId::try_from(s).unwrap())
}

fn price() -> impl Strategy<Value = Option<Number>> {
    prop_oneof![
        Just(None),
        (0..CAP.get()).prop_map(|n| Some(Number::from(n))),
        any::<u64>().prop_map(|n| Some(Number::from(n))),
        (0.0f64..999_999.0f64).prop_map(|f| Some(Number::from_f64(f).unwrap())),
    ]
}

fn offer() -> impl Strategy<Value = Offer> {
    (
        of(name()),
        price(),
        price(),
        price(),
        price(),
        price(),
        any::<bool>(),
        any::<bool>(),
        prop_oneof![
            Just(None),
            Just(Some("per_token".to_string())),
            Just(Some("flat".to_string())),
            Just(Some(String::new())),
        ],
        prop_oneof![
            Just(None),
            (0..1_000u64).prop_map(|n| Some(Number::from(n))),
            any::<u64>().prop_map(|n| Some(Number::from(n))),
        ],
    )
        .prop_map(
            |(
                provider_id,
                eff_in,
                eff_out,
                dir_in,
                dir_out,
                cache_write,
                healthy,
                available,
                mode,
                cap,
            )| Offer {
                provider_id,
                effective_input_per_1m: eff_in,
                effective_output_per_1m: eff_out,
                direct_input_per_1m: dir_in,
                direct_output_per_1m: dir_out,
                cache_write_per_1m: cache_write,
                healthy,
                available,
                pricing_mode: mode,
                cap_remaining: cap,
            },
        )
}

fn tps() -> impl Strategy<Value = Tps> {
    (0.0f64..999_999.0f64).prop_map(|p| Tps::measured(p, 100).unwrap())
}

fn score() -> impl Strategy<Value = Score> {
    (0.0f64..=100.0f64).prop_map(|s| Score::try_from(s).unwrap())
}

fn market() -> impl Strategy<Value = Market> {
    (
        prop_oneof![4 => name(), 1 => Just("gpt-6.3-astra".to_owned())],
        score(),
        collection::vec(offer(), 0..6),
        collection::btree_map(
            name().prop_map(|s| SellerId::try_from(s).unwrap()),
            tps(),
            0..4,
        ),
        0..TTL_MS,
    )
        .prop_map(|(model, score, offers, speeds, delta)| {
            let model = ModelId::try_from(model).unwrap();
            Market::new(
                model,
                score,
                Millis::new(BASE),
                &offers,
                &speeds,
                Millis::new(BASE + delta),
            )
            .unwrap()
        })
}

fn route() -> impl Strategy<Value = Route> {
    (
        name(),
        score(),
        1..=99u8,
        collection::vec(seller_id(), 1..=8),
        any::<u64>(),
        any::<u64>(),
    )
        .prop_map(|(model, score, floor, sellers, input, output)| Route {
            venue: ai_deals_core::domain::Venue::Surplus,
            model: ModelId::try_from(model).unwrap(),
            score,
            floor: Floor::try_from(floor).unwrap(),
            sellers: sellers
                .into_iter()
                .map(|id| Pick {
                    id,
                    input: Micro::new(input),
                })
                .collect(),
            output: Micro::new(output),
        })
}

fn arrival() -> impl Strategy<Value = Input> {
    (
        rid(),
        of(name()),
        prop_oneof![
            Just(Lane::Auto),
            Just(Lane::Local),
            Just(Lane::Pinned(Gpu::Rtx5090)),
            Just(Lane::Pinned(Gpu::Rtx3090))
        ],
        tokens(126_000),
        tokens(8_192),
    )
        .prop_map(|(id, session, lane, context, requested)| {
            Input::Arrive(Arrival {
                blocked_venues: 0,
                independent_credits: 0,
                only: None,
                root: session.as_deref().and_then(|s| SessionId::try_from(s).ok()),
                id,
                session: session.map(|s| SessionId::try_from(s).unwrap()),
                lane,
                context,
                requested,
            })
        })
}

fn core_input() -> impl Strategy<Value = Input> {
    prop_oneof![
        market().prop_map(|m| Input::Books(Heartbeat::new(
            Millis::new(BASE),
            Score::try_from(10.0).unwrap(),
            vec![m],
        ))),
        arrival(),
        name().prop_map(|s| Input::SessionEnded(SessionId::try_from(s).unwrap())),
        (
            rid(),
            of(seller_id()),
            any::<u32>(),
            any::<u32>(),
            any::<u64>()
        )
            .prop_map(|(id, seller, prompt, completion, charged)| Input::Billed {
                id,
                seller,
                usage: Usage {
                    prompt: Tokens::new(prompt),
                    completion: Tokens::new(completion),
                    charged: Some(Spend::new(charged))
                },
            }),
        (
            rid(),
            prop_oneof![
                Just(Cause::Connect),
                Just(Cause::Timeout),
                Just(Cause::Status(429)),
                Just(Cause::Status(500)),
                Just(Cause::Stream),
            ],
            of(seller_id())
        )
            .prop_map(|(id, cause, seller)| Input::Failed { id, cause, seller }),
        (rid(), of(seller_id())).prop_map(|(id, seller)| Input::Committed { id, seller }),
        (rid(), of((any::<u32>(), any::<u32>(), of(any::<u64>())))).prop_map(|(id, u)| {
            Input::Finished {
                id,
                usage: u.map(|(p, c, cost)| Usage {
                    prompt: Tokens::new(p),
                    completion: Tokens::new(c),
                    charged: cost.map(Spend::new),
                }),
            }
        }),
        rid().prop_map(|id| Input::Cancelled { id }),
        Just(Input::Tick),
    ]
}

fn priced_book(now: Millis, output: u64) -> Result<Input, TestCaseError> {
    let offer = Offer {
        provider_id: Some("seller".into()),
        effective_input_per_1m: Some(1.into()),
        effective_output_per_1m: Some(output.into()),
        direct_input_per_1m: Some(10.into()),
        direct_output_per_1m: Some((10 * output).into()),
        healthy: true,
        available: true,
        pricing_mode: Some("per_token".into()),
        ..Offer::default()
    };
    let market = Market::new(
        ModelId::try_from("cloud")?,
        Score::try_from(50.0)?,
        now,
        &[offer],
        &Speeds::new(),
        now,
    )?;
    Ok(Input::Books(Heartbeat::new(
        now,
        Score::try_from(10.0)?,
        vec![market],
    )))
}

fn unpermitted_step(
    core: &mut Core,
    now: Millis,
    input: Input,
    effects: &mut Vec<Effect>,
) -> Result<(), TestCaseError> {
    let before = effects.len();
    core.step(now, input, effects);
    core.check()?;
    prop_assert_eq!(effects.len(), before);
    Ok(())
}

fn paced_grant(
    core: &mut Core,
    now: Millis,
    effects: &mut Vec<Effect>,
    next: Option<RequestId>,
    output: u64,
) -> Result<(), TestCaseError> {
    let before = effects.len();
    prop_assert_eq!(core.grant_cloud(now, effects), next.is_some());
    core.check()?;
    prop_assert_eq!(effects.len(), before + usize::from(next.is_some()));
    let Some(id) = next else {
        return Ok(());
    };
    let Some(Effect::Dispatch { id: sent, dispatch }) = effects.last() else {
        return Err(TestCaseError::fail("missing granted dispatch"));
    };
    prop_assert_eq!(*sent, id);
    prop_assert_eq!(dispatch.max_tokens, Tokens::new(128));
    let Attempt::Cloud(route) = &dispatch.attempt else {
        return Err(TestCaseError::fail("local dispatch on a cloud-only grant"));
    };
    prop_assert_eq!(route.output, Micro::new(output));
    prop_assert_eq!(route.model.as_str(), "cloud");
    prop_assert!(core.start_cloud(now, id));
    prop_assert!(!core.start_cloud(now, id));
    Ok(())
}

fn paced_failure(
    core: &mut Core,
    now: Millis,
    effects: &mut Vec<Effect>,
    id: RequestId,
    cause: Cause,
    exhausted: bool,
) -> Result<(), TestCaseError> {
    let failed = Input::Failed {
        id,
        cause,
        seller: None,
    };
    let before = effects.len();
    core.step(now, failed, effects);
    core.check()?;
    prop_assert_eq!(core.holds(id), !exhausted);
    prop_assert_eq!(effects.len(), before + usize::from(exhausted));
    if exhausted {
        let refusal = Effect::Reject {
            id,
            refusal: Refusal::Exhausted,
        };
        prop_assert_eq!(effects.last(), Some(&refusal));
    }
    Ok(())
}

fn paced_trace(
    requests: u64,
    output: u64,
    outcomes: &[Option<Cause>],
) -> Result<Vec<Effect>, TestCaseError> {
    let mut core = Core::paced(true);
    let mut now = Millis::new(BASE);
    let mut effects = Vec::new();
    let mut waiting = VecDeque::new();
    unpermitted_step(&mut core, now, priced_book(now, output)?, &mut effects)?;
    for n in 0..requests {
        let id = RequestId::new(n);
        let arrival = Arrival {
            blocked_venues: 0,
            independent_credits: 0,
            only: None,
            id,
            root: None,
            session: None,
            lane: Lane::Auto,
            context: Tokens::new(100),
            requested: Tokens::new(128),
        };
        unpermitted_step(&mut core, now, Input::Arrive(arrival), &mut effects)?;
        waiting.push_back((id, 0usize, 0usize));
    }
    let mut streaming = 0;
    for &outcome in outcomes {
        now = now.after(1_000);
        unpermitted_step(&mut core, now, Input::Tick, &mut effects)?;
        let next = waiting.pop_front();
        paced_grant(&mut core, now, &mut effects, next.map(|job| job.0), output)?;
        let Some((id, failures, throttles)) = next else {
            break;
        };
        prop_assert!(failures + throttles < MAX_TRIED);
        let (cause, exhausted) = match outcome {
            None => {
                let commit = Input::Committed { id, seller: None };
                unpermitted_step(&mut core, now, commit, &mut effects)?;
                streaming += 1;
                (Cause::Status(429), false)
            }
            Some(Cause::Status(429)) if throttles < 5 => {
                waiting.push_back((id, failures, throttles + 1));
                (Cause::Status(429), false)
            }
            Some(Cause::Status(500)) if failures == 0 => {
                waiting.push_back((id, 1, throttles));
                (Cause::Status(500), false)
            }
            Some(cause) => (cause, true),
        };
        paced_failure(&mut core, now, &mut effects, id, cause, exhausted)?;
        prop_assert_eq!(core.committed_to(id), outcome.is_none());
        let status = core.status(now);
        prop_assert_eq!(status.waiting, waiting.len());
        prop_assert_eq!(status.cloud_busy, streaming);
        prop_assert!(status.cloud_busy <= status.cloud_limit);
        prop_assert!(status.ejected.is_empty());
    }
    Ok(effects)
}

fn rank_le(a: &Seller, b: &Seller) -> bool {
    match (a.tps, b.tps) {
        (Some(x), Some(y)) if x != y => return x > y,
        (None, Some(_)) => return false,
        (Some(_), None) => return true,
        _ => {}
    }
    if a.output != b.output {
        return a.output < b.output;
    }
    if a.input != b.input {
        return a.input < b.input;
    }
    a.id <= b.id
}

fn hb_le(a: &Market, b: &Market) -> bool {
    let ra = a.route(None).unwrap();
    let rb = b.route(None).unwrap();
    let (sa, ma) = a.reach(&ra);
    let (sb, mb) = b.reach(&rb);
    (
        a.model.as_str() != "gpt-6.3-astra",
        std::cmp::Reverse(a.score),
        a.venue != Venue::UnusedMarket,
        ra.output,
        std::cmp::Reverse(sa),
        ma,
        &a.model,
        a.venue,
    ) <= (
        b.model.as_str() != "gpt-6.3-astra",
        std::cmp::Reverse(b.score),
        b.venue != Venue::UnusedMarket,
        rb.output,
        std::cmp::Reverse(sb),
        mb,
        &b.model,
        b.venue,
    )
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 1024, ..Default::default() })]
    #[test]
    fn spend_of_is_monotone_and_matches_ceil_reference(tokens in any::<u32>(), tokens2 in any::<u32>(), price in any::<u64>(), price2 in any::<u64>()) {
        let t1 = Tokens::new(tokens);
        let t2 = Tokens::new(tokens.max(tokens2));
        let p1 = Micro::new(price);
        let p2 = Micro::new(price.max(price2));
        let base = Spend::of(t1, p1);
        prop_assert!(Spend::of(t2, p1) >= base);
        prop_assert!(Spend::of(t1, p2) >= base);
        let reference = {
            let scaled = u128::from(t1.get()) * u128::from(p1.get());
            let ceil = scaled.div_ceil(1_000_000);
            Spend::new(u64::try_from(ceil).unwrap_or(u64::MAX))
        };
        prop_assert_eq!(base, reference);
    }

    #[test]
    fn spend_plus_is_commutative_associative_and_saturating(a in any::<u64>(), b in any::<u64>(), c in any::<u64>()) {
        let (a, b, c) = (Spend::new(a), Spend::new(b), Spend::new(c));
        prop_assert_eq!(a.plus(b), b.plus(a));
        prop_assert_eq!(a.plus(b).plus(c), a.plus(b.plus(c)));
        prop_assert!(a.plus(b).get() <= a.get().saturating_add(b.get()));
    }

    #[test]
    fn discount_between_matches_its_definition(list in any::<u64>(), ask in any::<u64>()) {
        let (list, ask) = (Micro::new(list), Micro::new(ask));
        match Discount::between(list, ask) {
            None => prop_assert!(list.get() == 0),
            Some(d) => {
                prop_assert!(d.get() <= 100);
                let expected = (u128::from(list.get()).saturating_sub(u128::from(ask.get())) * 100 / u128::from(list.get())) as u8;
                prop_assert_eq!(d.get(), expected);
            }
        }
        if list.get() != 0 {
            let d_eq = Discount::between(list, list).unwrap();
            prop_assert_eq!(d_eq.get(), 0);
            let d_zero = Discount::between(list, Micro::new(0)).unwrap();
            prop_assert_eq!(d_zero.get(), 100);
            let d_lo = Discount::between(list, Micro::new(list.get() / 2)).unwrap();
            let d_hi = Discount::between(list, Micro::new(list.get() - list.get() / 4)).unwrap();
            prop_assert!(d_lo >= d_hi);
        }
    }

    #[test]
    fn floor_accepts_exactly_one_to_ninety_nine(n in 0..=100u8) {
        match Floor::try_from(n) {
            Ok(f) => prop_assert!((1..=99).contains(&f.get())),
            Err(Invalid::Floor) => prop_assert!(n == 0 || n > 99),
            Err(other) => prop_assert!(false, "{other:?}"),
        }
        let d = Discount::between(Micro::new(100_000), Micro::new(100_000 - u64::from(n) * 1_000)).unwrap();
        prop_assert_eq!(d.get(), n);
        match Floor::try_from(d) {
            Ok(f) => {
                prop_assert!(n >= 1);
                prop_assert_eq!(f.get(), n.min(99));
            }
            Err(Invalid::Floor) => prop_assert_eq!(n, 0),
            Err(other) => prop_assert!(false, "{other:?}"),
        }
    }

    #[test]
    fn exposure_worst_is_a_lattice_and_admits_is_monotone_in_floor(
        a in prop_oneof![Just(Exposure::Clear), (0..=99u8).prop_map(Exposure::Upto), Just(Exposure::Total)],
        b in prop_oneof![Just(Exposure::Clear), (0..=99u8).prop_map(Exposure::Upto), Just(Exposure::Total)],
        c in prop_oneof![Just(Exposure::Clear), (0..=99u8).prop_map(Exposure::Upto), Just(Exposure::Total)],
        f1 in 1..=99u8,
        f2 in 1..=99u8,
    ) {
        prop_assert_eq!(a.worst(b), b.worst(a));
        prop_assert_eq!(a.worst(a), a);
        prop_assert_eq!(a.worst(b.worst(c)), a.worst(b).worst(c));
        let (low, high) = (Floor::try_from(f1.min(f2)).unwrap(), Floor::try_from(f1.max(f2)).unwrap());
        if a.admits(high) {
            prop_assert!(a.admits(low));
        }
        prop_assert_eq!(Exposure::Total.admits(low), true);
        prop_assert_eq!(Exposure::Clear.admits(low), false);
    }

    #[test]
    fn score_conversion_accepts_exactly_finite_zero_to_hundred(v in prop_oneof![any::<f64>(), 0.0f64..=100.0f64]) {
        match Score::try_from(v) {
            Ok(s) => {
                prop_assert!(v.is_finite() && (0.0..=100.0).contains(&v));
                prop_assert_eq!(s.tenths(), (v * 10.0).floor() as u16);
                prop_assert_eq!(s.to_string(), format!("{}.{}", s.tenths() / 10, s.tenths() % 10));
            }
            Err(Invalid::Score) => prop_assert!(!v.is_finite() || !(0.0..=100.0).contains(&v)),
            Err(other) => prop_assert!(false, "{other:?}"),
        }
    }

    #[test]
    fn tps_measured_accepts_exactly_its_documented_window(p50 in prop_oneof![any::<f64>(), 0.0f64..999_999.0f64], samples in any::<u64>()) {
        match Tps::measured(p50, samples) {
            Some(t) => {
                prop_assert!(samples >= Tps::MIN_SAMPLES && p50.is_finite() && (0.0..1_000_000.0).contains(&p50));
                prop_assert_eq!(t.tenths(), (p50 * 10.0).floor() as u32);
            }
            None => prop_assert!(samples < Tps::MIN_SAMPLES || !p50.is_finite() || !(0.0..1_000_000.0).contains(&p50)),
        }
    }

    #[test]
    fn millis_after_and_since_round_trip(a in -1_000_000_000_000i64..1_000_000_000_000i64, delta in 0..1_000_000_000i64) {
        let a = Millis::new(a);
        prop_assert_eq!(a.since(a), 0);
        prop_assert_eq!(a.after(delta).get(), a.get() + delta);
        prop_assert_eq!(a.after(delta).since(a), delta);
        prop_assert!(a.after(delta) > a);
    }

}

fn offer_json(offer: &Offer) -> Value {
    let mut map = Map::new();
    if let Some(p) = &offer.provider_id {
        map.insert("provider_id".into(), Value::String(p.clone()));
    }
    for (key, value) in [
        ("effective_input_per_1m", &offer.effective_input_per_1m),
        ("effective_output_per_1m", &offer.effective_output_per_1m),
        ("direct_input_per_1m", &offer.direct_input_per_1m),
        ("direct_output_per_1m", &offer.direct_output_per_1m),
        ("cache_write_per_1m", &offer.cache_write_per_1m),
    ] {
        if let Some(n) = value {
            map.insert((*key).into(), Value::Number(n.clone()));
        }
    }
    map.insert("healthy".into(), Value::Bool(offer.healthy));
    map.insert("available".into(), Value::Bool(offer.available));
    if let Some(mode) = &offer.pricing_mode {
        map.insert("pricing_mode".into(), Value::String(mode.clone()));
    }
    if let Some(cap) = &offer.cap_remaining {
        map.insert("cap_remaining".into(), Value::Number(cap.clone()));
    }
    Value::Object(map)
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 1024, ..Default::default() })]
    #[test]
    fn market_never_lists_a_seller_above_the_cap_and_keeps_its_sort(
        offers in collection::vec(offer(), 0..8),
        speeds in collection::btree_map(name().prop_map(|s| SellerId::try_from(s).unwrap()), tps(), 0..4),
        delta in 0..TTL_MS,
    ) {
        let model = ModelId::try_from("gpt-6-luna").unwrap();
        let score = Score::try_from(30.0).unwrap();
        let now = Millis::new(BASE + delta);
        let market = Market::new(model, score, Millis::new(BASE), &offers, &speeds, now).unwrap();
        let mut ids = std::collections::BTreeSet::new();
        for window in market.sellers.windows(2) {
            prop_assert!(rank_le(&window[0], &window[1]));
        }
        for seller in &market.sellers {
            prop_assert!(seller.output <= CAP);
            prop_assert!(!seller.exposure.admits(seller.floor));
            prop_assert!(ids.insert(seller.id.clone()));
            prop_assert_eq!(speeds.get(&seller.id).copied(), seller.tps);
        }
        prop_assert!(market.fresh(now));
    }

    #[test]
    fn market_staleness_boundary_is_exact(delta in -5_000i64..95_000i64) {
        let model = ModelId::try_from("gpt-6-luna").unwrap();
        let score = Score::try_from(30.0).unwrap();
        let now = Millis::new(BASE + delta);
        let built = Market::new(model, score, Millis::new(BASE), &[], &Speeds::new(), now);
        let fresh = (0..TTL_MS).contains(&now.since(Millis::new(BASE)));
        prop_assert_eq!(built.is_ok(), fresh);
        if fresh {
            prop_assert!(built.unwrap().sellers.is_empty());
        }
    }

    #[test]
    fn route_respects_cap_floor_exposure_and_affinity(
        market in market(),
        affinity in of(name()),
    ) {
        let affinity_id = affinity.as_ref().and_then(|s| SellerId::try_from(s.as_str()).ok());
        let route = market.route(affinity_id.as_ref());
        let Some(route) = route else { return Ok(()) };
        prop_assert!(!route.sellers.is_empty());
        prop_assert!(route.sellers.len() <= MAX_SELLERS);
        prop_assert!(route.output <= CAP);
        prop_assert_eq!(&route.model, &market.model);
        prop_assert_eq!(route.score, market.score);
        let mut unique = std::collections::BTreeSet::new();
        let mut chosen: Vec<&Seller> = Vec::new();
        for pick in &route.sellers {
            let id = &pick.id;
            prop_assert!(unique.insert(id.clone()));
            let seller = market.sellers.iter().find(|s| &s.id == id).unwrap();
            chosen.push(seller);
            prop_assert_eq!(pick.input, seller.input_at(route.floor));
            prop_assert!(seller.floor >= route.floor);
            prop_assert!(!seller.exposure.admits(route.floor));
        }
        let upper = chosen.iter().map(|s| s.input_at(route.floor)).max();
        prop_assert_eq!(Some(route.max_input()), upper);
        prop_assert_eq!(Some(route.input_of(None)), upper);
        prop_assert_eq!(route.output, chosen.iter().map(|s| s.output).max().unwrap());
        let mut expected: Vec<SellerId> = market
            .sellers
            .iter()
            .map(|s| s.id.clone())
            .filter(|id| unique.contains(id))
            .collect();
        if let Some(a) = &affinity_id
            && let Some(pos) = expected.iter().position(|id| id == a) {
                let a = expected.remove(pos);
                expected.insert(0, a);
            }
        prop_assert_eq!(route.ids().cloned().collect::<Vec<SellerId>>(), expected);
    }

    #[test]
    fn heartbeat_keeps_better_markets_in_rank_order(
        markets in collection::vec((market(), any::<bool>(), any::<bool>()).prop_map(|(mut m, unused, tied)| {
            if unused {
                m.venue = Venue::UnusedMarket;
            }
            if tied {
                m.score = Score::try_from(50.0).unwrap();
            }
            m
        }), 0..5),
        local in score(),
        delta in 0..TTL_MS,
    ) {
        let at = Millis::new(BASE);
        let beat = Heartbeat::new(at, local, markets);
        for market in beat.markets() {
            prop_assert!(market.score.qualifies(local));
            prop_assert!(!market.sellers.is_empty());
        }
        for window in beat.markets().windows(2) {
            prop_assert!(hb_le(&window[0], &window[1]));
        }
        let now = Millis::new(BASE + delta);
        for market in beat.candidates(now) {
            prop_assert!((0..TTL_MS).contains(&now.since(market.book)));
        }
    }

    #[test]
    fn market_parse_matches_new_and_never_panics(
        offers in collection::vec(offer(), 0..6),
        speeds_map in collection::btree_map(name(), tps(), 0..4),
        delta in -5_000i64..95_000i64,
        garbage in collection::vec(any::<u8>(), 0..256),
    ) {
        let model = ModelId::try_from("gpt-6-luna").unwrap();
        let score = Score::try_from(30.0).unwrap();
        let now = Millis::new(BASE + delta);
        let page = json!({
            "model": model.as_str(),
            "book_as_of": BASE,
            "offers": offers.iter().map(offer_json).collect::<Vec<_>>(),
        });
        let speeds_map: Speeds = speeds_map
            .into_iter()
            .map(|(k, v)| (SellerId::try_from(k.as_str()).unwrap(), v))
            .collect();
        let parsed = Market::parse(model.clone(), score, page.to_string().as_bytes(), &speeds_map, now);
        let built = Market::new(model.clone(), score, Millis::new(BASE), &offers, &speeds_map, now);
        prop_assert_eq!(parsed.as_ref().map(|m| m.sellers.clone()), built.as_ref().map(|m| m.sellers.clone()));
        let _ = Market::parse(model, score, &garbage, &speeds_map, now);
        let _ = speeds(&garbage);
    }

    #[test]
    fn speeds_round_trips_valid_providers(
        providers in collection::vec((name(), of(0.0f64..999_999.0f64), of(any::<u64>())), 0..5),
        garbage in collection::vec(any::<u8>(), 0..256),
    ) {
        let items: Vec<Value> = providers
            .iter()
            .map(|(name, p50, samples)| {
                let mut map = Map::new();
                map.insert("provider".into(), Value::String(name.clone()));
                if let Some(p) = p50 {
                    map.insert("tps_p50".into(), Value::Number(Number::from_f64(*p).unwrap()));
                }
                if let Some(s) = samples {
                    map.insert("tps_samples".into(), Value::Number((*s).into()));
                }
                Value::Object(map)
            })
            .collect();
        let json = json!({"providers": items}).to_string();
        let parsed = speeds(json.as_bytes()).unwrap();
        let mut expected: BTreeMap<SellerId, Tps> = BTreeMap::new();
        for (name, p50, samples) in providers {
            if let Some(tps) = Tps::measured(p50.unwrap_or(f64::NAN), samples.unwrap_or(0)) {
                expected.insert(SellerId::try_from(name.as_str()).unwrap(), tps);
            }
        }
        prop_assert_eq!(parsed, expected);
        let _ = speeds(&garbage);
    }

    #[test]
    fn reply_budget_matches_its_documented_room_rule(context in any::<u32>(), requested in any::<u32>()) {
        let room = WINDOW.saturating_sub(context).saturating_sub(TEMPLATE_MARGIN);
        match reply_budget(Tokens::new(context), Tokens::new(requested)) {
            None => prop_assert!(room < MIN_ROOM),
            Some(budget) => {
                prop_assert!(budget.get() >= 1);
                prop_assert!(budget.get() <= REPLY);
                prop_assert!(budget.get() <= requested.max(1));
                prop_assert!(context + budget.get() + TEMPLATE_MARGIN <= WINDOW);
                prop_assert_eq!(budget.get(), room.min(REPLY).min(requested.max(1)));
            }
        }
    }

    #[test]
    fn paced_grants_and_throttle_retries_replay_exactly(
        requests in 2..=6u64,
        output in 1..=CAP.get(),
        outcomes in collection::vec(prop_oneof![
            6 => Just(Some(Cause::Status(429))),
            2 => Just(Some(Cause::Status(500))),
            1 => Just(None),
        ], 12..=48),
    ) {
        let effects = paced_trace(requests, output, &outcomes)?;
        prop_assert_eq!(effects, paced_trace(requests, output, &outcomes)?);
    }

    #[test]
    fn core_survives_random_traffic_without_violations(inputs in collection::vec(core_input(), 10..=60)) {
        let mut core = Core::default();
        let mut now = Millis::new(BASE);
        let mut pins = BTreeMap::new();
        for input in inputs {
            if let Input::Arrive(a) = &input && !core.holds(a.id) {
                pins.remove(&a.id);
                if let Lane::Pinned(gpu) = a.lane {
                    pins.insert(a.id, gpu);
                }
            }
            now = now.after(1_000);
            let mut effects = Vec::new();
            core.step(now, input, &mut effects);
            if let Err(violation) = core.check() {
                prop_assert!(false, "{violation:?}");
            }
            let status = core.status(now);
            for effect in effects {
                match effect {
                    Effect::Dispatch { id, dispatch } => {
                        if let Some(gpu) = pins.get(&id) {
                            prop_assert_eq!(&dispatch.attempt, &Attempt::Local(*gpu));
                        }
                        prop_assert!((1..=REPLY).contains(&dispatch.max_tokens.get()));
                        if let Attempt::Cloud(route) = &dispatch.attempt {
                            prop_assert!(route.output <= CAP);
                            prop_assert!(!status.ejected.iter().any(|(m, _)| *m == route.model));
                            prop_assert!(route.floor.get() >= 80);
                        }
                    }
                    Effect::Overcharge { model, charged, limit, .. } => {
                        prop_assert!(!status.ejected.iter().any(|(m, _)| *m == model));
                        prop_assert!(charged > limit);
                    }
                    Effect::Reject { .. } => {}
                }
            }
        }
        let mut effects = Vec::new();
        core.step(now.after(1_000), Input::Tick, &mut effects);
        prop_assert!(core.check().is_ok());
    }
}

fn request_bytes() -> impl Strategy<Value = Vec<u8>> {
    (
        of(name()),
        of(any::<bool>()),
        of(1..=u32::MAX),
        collection::btree_map("[a-z ]{1,8}", of(any::<u64>()), 0..4),
        of(any::<u64>()),
        prop_oneof![
            Just(Value::Array(vec![json!({"role": "user", "content": "hi"})])),
            Just(Value::Array(vec![
                json!({"role": "system", "content": "be terse"}),
                json!({"role": "user", "content": "x"}),
            ])),
        ],
    )
        .prop_map(
            |(model, stream, max_tokens, kwargs, passthrough, messages)| {
                let mut map = Map::new();
                if let Some(model) = model {
                    map.insert("model".into(), Value::String(model));
                }
                if let Some(stream) = stream {
                    map.insert("stream".into(), Value::Bool(stream));
                }
                if let Some(max_tokens) = max_tokens {
                    map.insert("max_tokens".into(), Value::Number(max_tokens.into()));
                }
                if !kwargs.is_empty() {
                    let mut kwargs_map = Map::new();
                    for (key, value) in kwargs {
                        kwargs_map.insert(key, Value::Number(value.unwrap_or(1).into()));
                    }
                    map.insert("chat_template_kwargs".into(), Value::Object(kwargs_map));
                }
                if let Some(passthrough) = passthrough {
                    map.insert("temperature".into(), Value::Number(passthrough.into()));
                }
                map.insert("messages".into(), messages);
                Value::Object(map).to_string().into_bytes()
            },
        )
}

fn sse_stream() -> impl Strategy<Value = Vec<u8>> {
    collection::vec(
        prop_oneof![
            Just(b": keep-alive\n".to_vec()),
            Just(br#"data: {"choices":[{"delta":{"role":"assistant"}}]}"#.to_vec()),
            Just(b"data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n".to_vec()),
            Just(b"data: {\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n".to_vec()),
            Just(b"data: {\"choices\":[{\"delta\":{\"finish_reason\":\"stop\"}}]}\n".to_vec()),
            Just(b"data: {\"error\":{\"code\":500}}\n".to_vec()),
            Just(b"data: [DONE]\n".to_vec()),
            any::<u8>().prop_map(|b| vec![b]),
        ],
        1..=40,
    )
    .prop_map(|lines| lines.concat())
}

fn tail_stream() -> impl Strategy<Value = Vec<u8>> {
    (
        collection::vec(any::<u8>(), 0..512),
        any::<u32>(),
        any::<u32>(),
        of(any::<u64>()),
    )
        .prop_map(|(noise, prompt, completion, cost)| {
            let mut stream = noise;
            stream.extend_from_slice(b"\ndata: {\"choices\":[],\"usage\":{");
            stream.extend_from_slice(
                format!("\"prompt_tokens\":{prompt},\"completion_tokens\":{completion}").as_bytes(),
            );
            if let Some(cost) = cost {
                stream.extend_from_slice(format!(",\"buyer_cost_micro\":{cost}").as_bytes());
            }
            stream.extend_from_slice(b"}}\n\ndata: [DONE]\n");
            stream
        })
}

fn split<'a>(stream: &'a [u8], cuts: &[usize]) -> Vec<&'a [u8]> {
    let mut points: Vec<usize> = cuts.iter().map(|c| c % (stream.len() + 1)).collect();
    points.sort_unstable();
    points.dedup();
    let mut pieces = Vec::with_capacity(points.len() + 1);
    let mut start = 0;
    for cut in points {
        pieces.push(&stream[start..cut]);
        start = cut;
    }
    pieces.push(&stream[start..]);
    pieces
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 2048, ..Default::default() })]
    #[test]
    fn body_parse_survives_arbitrary_bytes(garbage in prop_oneof![
        collection::vec(any::<u8>(), 0..512),
        "\\{[^\\x00]{0,200}\\}".prop_map(|s: String| s.into_bytes()),
    ]) {
        let _ = Body::parse(&garbage);
    }

    #[test]
    fn classify_never_panics(data in prop_oneof![
        collection::vec(any::<u8>(), 0..256),
        sse_stream(),
    ]) {
        let _ = classify(&data);
        prop_assert_eq!(classify(b"[DONE]"), ai_deals_core::wire::Event::Visible);
    }

    #[test]
    fn render_matches_dispatch_and_preserves_messages(
        request in request_bytes(),
        route in route(),
        gpu in prop_oneof![Just(Gpu::Rtx5090), Just(Gpu::Rtx3090)],
        budget in any::<u32>(),
    ) {
        let body = Body::parse(&request).unwrap();
        let original: Value = serde_json::from_slice(&request).unwrap();
        let dispatch = Dispatch {
            attempt: if budget % 2 == 0 {
                ai_deals_core::core::Attempt::Cloud(route.into())
            } else {
                ai_deals_core::core::Attempt::Local(gpu)
            },
            max_tokens: Tokens::new(budget),
        };
        let mut out = Vec::new();
        body.render(&dispatch, &mut out);
        let rendered: Value = serde_json::from_slice(&out).unwrap();
        prop_assert_eq!(&rendered["max_tokens"], &Value::from(budget));
        match &dispatch.attempt {
            ai_deals_core::core::Attempt::Cloud(route) => {
                prop_assert_eq!(&rendered["model"], &Value::from(route.model.as_str()));
                prop_assert_eq!(&rendered["si_route"]["objective"], &Value::from("price"));
                let sellers: Vec<Value> = route.ids().map(|s| Value::from(s.as_str())).collect();
                prop_assert_eq!(&rendered["provider"], &Value::Array(sellers.clone()));
                prop_assert_eq!(&rendered["provider_order"], &Value::Array(sellers));
            }
            ai_deals_core::core::Attempt::Local(_) => {
                prop_assert_eq!(&rendered["model"], &Value::from(LOCAL_MODEL));
                prop_assert!(rendered.get("si_route").is_none());
            }
        }
        prop_assert_eq!(&rendered["reasoning_effort"], &Value::from("medium"));
        prop_assert_eq!(rendered.get("stream_options").is_some(), body.stream);
        if let Some(messages) = original.get("messages") {
            prop_assert_eq!(&rendered["messages"], messages);
        }
        let mut expected_kwargs: Map<String, Value> = match original.get("chat_template_kwargs") {
            Some(Value::Object(map)) => map.clone(),
            _ => Map::new(),
        };
        for key in ["enable_thinking", "reasoning_effort", "thinking"] {
            expected_kwargs.remove(key);
        }
        if let ai_deals_core::core::Attempt::Local(_) = &dispatch.attempt {
            expected_kwargs.insert("enable_thinking".into(), Value::Bool(true));
            expected_kwargs.insert("reasoning_effort".into(), Value::from("medium"));
        }
        if expected_kwargs.is_empty() {
            prop_assert!(rendered.get("chat_template_kwargs").is_none());
        } else {
            prop_assert_eq!(&rendered["chat_template_kwargs"], &Value::Object(expected_kwargs));
        }
    }

    #[test]
    fn precommit_verdict_is_split_invariant(stream in sse_stream(), cuts in collection::vec(any::<usize>(), 0..=6)) {
        prop_assert!(stream.len() <= PRECOMMIT_LIMIT);
        let mut whole = Precommit::default();
        let whole_verdict = whole.push(&stream);
        let mut split_precommit = Precommit::default();
        let mut first: Option<Verdict> = None;
        let mut start = 0;
        let mut ends: Vec<usize> = Vec::with_capacity(cuts.len() + 2);
        let mut acc = 0;
        for piece in split(&stream, &cuts) {
            acc += piece.len();
            ends.push(acc);
        }
        ends.push(stream.len());
        prop_assert!(ends.windows(2).all(|w| w[0] <= w[1]), "ends={ends:?} stream_len={}", stream.len());
        for end in ends {
            let verdict = split_precommit.push(&stream[start..end]);
            if verdict != Verdict::Pending && first.is_none() {
                first = Some(verdict);
            }
            start = end;
        }
        prop_assert_eq!(first.unwrap_or(Verdict::Pending), whole_verdict);
        prop_assert_eq!(split_precommit.into_bytes().len(), stream.len());
    }

    #[test]
    fn precommit_verdict_is_split_invariant_past_the_limit(
        pad in (PRECOMMIT_LIMIT - 4_096)..(PRECOMMIT_LIMIT + 512),
        line in 1usize..2_048,
        stream in sse_stream(),
        cuts in collection::vec(any::<usize>(), 0..=8),
        near in 0usize..256,
    ) {
        let mut full = Vec::with_capacity(pad + stream.len() + line);
        while full.len() < pad {
            let n = line.min(pad - full.len()).max(2);
            full.extend_from_slice(b":");
            full.resize(full.len() + n - 2, b'k');
            full.push(b'\n');
        }
        full.extend_from_slice(&stream);
        let whole = Precommit::default().push(&full);
        let mut chunked = Precommit::default();
        let mut first = Verdict::Pending;
        let mut start = 0;
        let mut ends: Vec<usize> = cuts.iter().map(|c| c % (full.len() + 1)).collect();
        ends.push((PRECOMMIT_LIMIT + 1 + near).min(full.len()));
        ends.push(full.len());
        ends.sort_unstable();
        for end in ends {
            let v = chunked.push(&full[start..end]);
            if first == Verdict::Pending {
                first = v;
            }
            start = end;
        }
        prop_assert_eq!(first, whole);
    }

    #[test]
    fn mended_bodies_are_strict_json_and_untouched_when_already_valid(
        pieces in collection::vec(
            prop_oneof![
                "[a-z ]{0,8}",
                Just("\\\\".to_owned()),
                Just("\\\\u".to_owned()),
                Just("\\n".to_owned()),
                (0xD800u16..=0xDFFF).prop_map(|c| format!("\\u{c:04x}")),
                (0xD800u16..=0xDBFF, 0xDC00u16..=0xDFFF).prop_map(|(h, l)| format!("\\u{h:04X}\\u{l:04x}")),
                (0u16..0xD800).prop_map(|c| format!("\\u{c:04x}")),
                Just("\\x".to_owned()),
                Just("\\u12".to_owned()),
                Just("\\u\"\"".to_owned()),
            ],
            0..24,
        ),
    ) {
        let text = format!("{{\"model\":\"auto\",\"messages\":[{{\"role\":\"user\",\"content\":\"{}\"}}]}}", pieces.concat());
        let strict = serde_json::from_str::<Value>(&text).is_ok();
        match mend_escapes(text.as_bytes()) {
            Ok(mended) => {
                prop_assert_eq!(mended.len(), text.len());
                prop_assert!(serde_json::from_slice::<Value>(&mended).is_ok(), "{}", String::from_utf8_lossy(&mended));
                if strict {
                    prop_assert_eq!(mended.as_ref(), text.as_bytes());
                }
            }
            Err(_) => prop_assert!(!strict),
        }
        if let Ok(body) = Body::parse(text.as_bytes()) {
            let mut out = Vec::new();
            body.render(&Dispatch { attempt: Attempt::Local(Gpu::Rtx5090), max_tokens: Tokens::new(7) }, &mut out);
            prop_assert!(serde_json::from_slice::<Value>(&out).is_ok(), "{}", String::from_utf8_lossy(&out));
        }
    }

    #[test]
    fn tail_usage_is_split_invariant_past_the_window(
        before in 0usize..(3 * TAIL),
        after in 0usize..(2 * TAIL),
        filler in 1usize..512,
        cuts in collection::vec(any::<usize>(), 0..=12),
    ) {
        let pad = |n: usize, out: &mut Vec<u8>| {
            let goal = out.len() + n;
            while out.len() < goal {
                let k = filler.min(goal - out.len());
                out.extend_from_slice(&b"data: {\"id\":\"x\"}"[..k.min(16)]);
                out.resize(out.len() + k.saturating_sub(16), b'p');
                out.push(b'\n');
            }
        };
        let mut full = Vec::new();
        pad(before, &mut full);
        let line = full.len();
        full.extend_from_slice(b"data: {\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":20}}\n");
        pad(after, &mut full);
        let mut whole = Tail::default();
        whole.push(&full);
        let mut ends: Vec<usize> = cuts.iter().map(|c| c % (full.len() + 1)).collect();
        ends.push(full.len());
        ends.sort_unstable();
        let mut chunked = Tail::default();
        let mut start = 0;
        for end in ends {
            chunked.push(&full[start..end]);
            start = end;
        }
        prop_assert_eq!(whole.usage().is_some(), full.len() - line <= TAIL);
        prop_assert_eq!(whole.usage(), chunked.usage());
    }

    #[test]
    fn tail_usage_is_split_invariant_and_bounded(stream in tail_stream(), cuts in collection::vec(any::<usize>(), 0..=6)) {
        prop_assert!(stream.len() <= TAIL);
        let mut whole = Tail::default();
        whole.push(&stream);
        let whole_usage = whole.usage();
        let mut split_tail = Tail::default();
        let mut start = 0;
        let mut ends: Vec<usize> = Vec::with_capacity(cuts.len() + 2);
        let mut acc = 0;
        for piece in split(&stream, &cuts) {
            acc += piece.len();
            ends.push(acc);
        }
        ends.push(stream.len());
        for end in ends {
            split_tail.push(&stream[start..end]);
            start = end;
        }
        prop_assert_eq!(split_tail.usage(), whole_usage);
    }

    #[test]
    fn usage_round_trips_the_objects_it_is_given(prompt in any::<u32>(), completion in any::<u32>(), cost in of(any::<u64>()), garbage in collection::vec(any::<u8>(), 0..256)) {
        let body = json!({"usage": {"prompt_tokens": prompt, "completion_tokens": completion, "buyer_cost_micro": cost}});
        let parsed = usage(body.to_string().as_bytes());
        prop_assert_eq!(parsed, Some(Usage {
            prompt: Tokens::new(prompt),
            completion: Tokens::new(completion),
            charged: cost.map(Spend::new),
        }));
        let negative = json!({"usage": {"prompt_tokens": -1i64}});
        prop_assert_eq!(usage(negative.to_string().as_bytes()), None);
        let _ = usage(&garbage);
    }
}

mod exchange_props {
    use ai_deals_core::exchange::{Event, Exchange, Step};
    use proptest::{collection, prelude::*};

    const LINES: [&[u8]; 6] = [
        b"data: {\"choices\":[]}\n",
        b"data: {\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n",
        b"data: {\"error\":{\"message\":\"boom\"}}\n",
        b"data: {\"usage\":{\"prompt_tokens\":7,\"completion_tokens\":9,\"buyer_cost_micro\":11}}\n",
        b": keep-alive\n",
        b"\n",
    ];
    const BODIES: [&[u8]; 4] = [
        br#"{"choices":[{"message":{"content":"hi"}}],"usage":{"prompt_tokens":1,"completion_tokens":2,"buyer_cost_micro":3}}"#,
        br#"{"choices":[]}"#,
        br#"{"error":{"message":"boom"},"usage":{"prompt_tokens":1,"completion_tokens":2}}"#,
        b"not json",
    ];

    #[derive(Debug, PartialEq)]
    struct Seen {
        verdict: Option<String>,
        relayed: Vec<u8>,
        finish: Option<Step>,
    }

    // An error reply is read whole, so its body and bill never depend on the
    // split. A stream that fails mid-scan stops at the chunk with the bad
    // line, so only its cause is split-proof: usage in a later chunk is lost.
    fn verdict(f: &ai_deals_core::exchange::Failure) -> String {
        match f.cause {
            ai_deals_core::core::Cause::Status(_) => format!("{f:?}"),
            cause => format!("{cause:?}"),
        }
    }

    // Feed one reply as the given pieces and record what came out.
    fn drive(stream: bool, status: u16, body: &[u8], cuts: &[usize]) -> Seen {
        let mut ex = Exchange::new(stream);
        ex.feed(Event::Head { status });
        let mut seen = Seen {
            verdict: None,
            relayed: Vec::new(),
            finish: None,
        };
        let mut start = 0;
        let ends = cuts.iter().map(|&c| c % (body.len() + 1));
        let mut ends: Vec<usize> = ends.chain([body.len()]).collect();
        ends.sort_unstable();
        for end in ends {
            let piece = &body[start..end];
            start = end;
            match ex.feed(Event::Chunk(piece)) {
                Step::Wait => (),
                Step::Commit { head, leftover } => {
                    assert!(seen.verdict.is_none());
                    assert_eq!(leftover, 0, "a short reply fits the scan window");
                    seen.verdict = Some("commit".into());
                    seen.relayed.extend_from_slice(&head);
                }
                Step::Relay => seen.relayed.extend_from_slice(piece),
                Step::Fail(f) => {
                    assert!(seen.verdict.is_none(), "failed after commit");
                    seen.verdict = Some(verdict(&f));
                }
                Step::Finish(_) => unreachable!("a chunk cannot finish"),
            }
        }
        match ex.feed(Event::End) {
            Step::Commit { head, .. } => {
                seen.verdict = Some("commit".into());
                seen.relayed.extend_from_slice(&head);
                seen.finish = Some(Step::Finish(ex.finish()));
            }
            Step::Fail(f) => seen.verdict = Some(verdict(&f)),
            Step::Finish(usage) => seen.finish = Some(Step::Finish(usage)),
            Step::Wait | Step::Relay => (),
        }
        seen
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(2_000))]

        #[test]
        fn how_a_reply_is_split_never_changes_what_the_client_or_the_bill_sees(
            stream in any::<bool>(),
            status in prop_oneof![4 => Just(200u16), 1 => Just(429u16), 1 => Just(503u16)],
            lines in collection::vec(0..LINES.len(), 0..12),
            body in 0..BODIES.len(),
            cuts in collection::vec(any::<usize>(), 0..8),
        ) {
            let bytes: Vec<u8> = if stream {
                lines.iter().flat_map(|&i| LINES[i].iter().copied()).collect()
            } else {
                BODIES[body].to_vec()
            };
            let whole = drive(stream, status, &bytes, &[]);
            let split = drive(stream, status, &bytes, &cuts);
            prop_assert_eq!(&split, &whole);
            if whole.verdict.as_deref() == Some("commit") {
                prop_assert_eq!(&whole.relayed, &bytes, "the client gets every byte once");
                prop_assert!(whole.finish.is_some());
            }
        }
    }
}
