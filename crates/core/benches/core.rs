use ai_deals_core::{
    book::{Heartbeat, Market, Offer, Speeds},
    core::{Arrival, Cause, Core, Effect, Input, Lane, Usage},
    domain::{Gpu, Millis, ModelId, RequestId, Score, SellerId, SessionId, Spend, Tokens, Tps},
    wire::{Body, Precommit, Tail, Verdict},
};
use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use serde_json::{Number, json};
use std::hint::black_box;

const NOW: Millis = Millis::new(1_800_000_000_000);
const MODELS: [(&str, f64); 6] = [
    ("gpt-6.3-astra", 61.0),
    ("gpt-6.2-sol", 53.8),
    ("kimi-k3", 47.0),
    ("glm-5.4", 37.2),
    ("gpt-6-luna", 36.0),
    ("deepseek-v4.1-flash-1214", 35.0),
];

fn offers(n: usize) -> Vec<Offer> {
    (0..n)
        .map(|i| Offer {
            provider_id: Some(format!("seller-{}", i % 24)),
            effective_input_per_1m: Some(Number::from(100 + (i as u64 * 7) % 900)),
            effective_output_per_1m: Some(Number::from(500 + (i as u64 * 131) % 30_000)),
            direct_input_per_1m: Some(Number::from(200_000u64)),
            direct_output_per_1m: Some(Number::from(800_000u64)),
            cache_write_per_1m: None,
            healthy: i % 11 != 0,
            available: true,
            pricing_mode: Some("per_token".into()),
            cap_remaining: None,
        })
        .collect()
}

fn speeds() -> Speeds {
    (0..24)
        .filter_map(|i| {
            Some((
                SellerId::try_from(format!("seller-{i}")).ok()?,
                Tps::measured(20.0 + f64::from(i) * 3.0, 100)?,
            ))
        })
        .collect()
}

fn heartbeat() -> Heartbeat {
    heartbeat_from(&offers(64))
}

fn arrival(id: u64, lane: Lane) -> Input {
    Input::Arrive(Arrival {
        blocked_venues: 0,
        independent_credits: 0,
        only: None,
        root: None,
        id: RequestId::new(id),
        session: SessionId::try_from(format!("session-{}", id % 64)).ok(),
        lane,
        context: Tokens::new(40_000),
        requested: Tokens::new(32_000),
    })
}

fn chat_body(messages: usize) -> Vec<u8> {
    let turns: Vec<_> = (0..messages)
        .map(|i| match i % 3 {
            0 => json!({"role":"user","content":"x".repeat(2_000)}),
            1 => json!({"role":"assistant","content":null,"tool_calls":[{"id":format!("call_{i}"),"type":"function","function":{"name":"read","arguments":"{\"path\":\"src/core.rs\"}"}}]}),
            _ => json!({"role":"tool","tool_call_id":format!("call_{}", i - 1),"content":"y".repeat(4_000)}),
        })
        .collect();
    serde_json::to_vec(&json!({"model":"auto","stream":true,"max_tokens":32000,"messages":turns,
        "tools":[{"type":"function","function":{"name":"read","parameters":{"type":"object"}}}],"reasoning_effort":"max"}))
    .unwrap()
}

fn sse() -> Vec<u8> {
    let mut s = Vec::new();
    for _ in 0..400 {
        s.extend_from_slice(br#"data: {"choices":[{"index":0,"delta":{"reasoning_content":"thinking about the slot accounting"}}]}"#);
        s.extend_from_slice(b"\n\n");
    }
    s.extend_from_slice(br#"data: {"choices":[{"index":0,"delta":{"content":"Here"}}]}"#);
    s.extend_from_slice(b"\n\n");
    s
}

fn surrogate_body() -> Vec<u8> {
    let mut body = Vec::with_capacity(64 * 1024);
    body.extend_from_slice(br#"{"model":"auto","stream":true,"max_tokens":16000,"messages":["#);
    for i in 0..50 {
        if i > 0 {
            body.push(b',');
        }
        body.extend_from_slice(br#"{"role":"user","content":""#);
        body.resize(body.len() + 200, b'x');
        body.extend_from_slice(br#"\ud800"}"#);
    }
    body.extend_from_slice(b"]}");
    body
}

fn retry_benches(c: &mut Criterion) {
    let beat = heartbeat();
    let body = chat_body(30);
    let mut g = c.benchmark_group("retry");
    g.throughput(Throughput::Elements(1));
    // One arrival, then the full MAX_TRIED-style walk: every failed attempt
    // re-renders the outbound body for the next seller.
    g.bench_function("failed_attempt_render_walk", |b| {
        let parsed = Body::parse(&body).unwrap();
        let mut out = Vec::with_capacity(16);
        let mut retry = Vec::with_capacity(256);
        let mut rendered = Vec::with_capacity(body.len() + 1024);
        let mut id = 2_000_000u64;
        let mut core = core_for(&beat);
        b.iter(|| {
            id += 1;
            let rid = RequestId::new(id);
            out.clear();
            core.step(NOW, arrival(id, Lane::Auto), &mut out);
            let mut attempts = 0usize;
            for _ in 0..16u32 {
                retry.clear();
                core.step(
                    NOW,
                    Input::Failed {
                        id: rid,
                        cause: Cause::Status(503),
                        seller: None,
                    },
                    &mut retry,
                );
                match retry.first() {
                    Some(Effect::Dispatch { dispatch, .. }) => {
                        rendered.clear();
                        parsed.render(dispatch, &mut rendered);
                        attempts += 1;
                    }
                    _ => break,
                }
            }
            retry.clear();
            core.step(NOW, Input::Cancelled { id: rid }, &mut retry);
            black_box((attempts, rendered.len()))
        });
    });
    g.finish();
}

fn core_for(beat: &Heartbeat) -> Core {
    let mut core = Core::default();
    let mut out = Vec::with_capacity(16);
    core.step(NOW, Input::Books(beat.clone()), &mut out);
    core
}

fn queue_benches(c: &mut Criterion) {
    let mut g = c.benchmark_group("queue");
    g.throughput(Throughput::Elements(1));
    // Client cancellation across a waiting local queue: cancel a spread of
    // queued requests and wake the survivors.
    g.bench_function("cancel_queued_requests", |b| {
        b.iter_batched(
            || {
                let mut core = Core::default();
                let mut out = Vec::with_capacity(64);
                (0..64).for_each(|i| core.step(NOW, arrival(i, Lane::Local), &mut out));
                (core, out)
            },
            |(mut core, mut out)| {
                out.clear();
                for i in (0..64).step_by(4) {
                    core.step(
                        NOW,
                        Input::Cancelled {
                            id: RequestId::new(i),
                        },
                        &mut out,
                    );
                }
                black_box(out.len())
            },
            BatchSize::SmallInput,
        );
    });
    g.finish();
}

fn refresh_benches(c: &mut Criterion) {
    let mut g = c.benchmark_group("refresh");
    let book = offers(4096);
    g.throughput(Throughput::Elements((book.len() * MODELS.len()) as u64));
    g.bench_function("heartbeat_build_4096_offers", |b| {
        b.iter(|| black_box(heartbeat_from(&book)))
    });
    g.throughput(Throughput::Elements(1));
    // Market refresh while requests are inflight: the Books swap cost the
    // scheduler pays every 30s beat.
    g.bench_function("books_swap_inflight", |b| {
        let mut core = Core::default();
        let mut out = Vec::with_capacity(256);
        core.step(NOW, Input::Books(heartbeat()), &mut out);
        (0..200).for_each(|i| core.step(NOW, arrival(i, Lane::Auto), &mut out));
        let beat = heartbeat_from(&book);
        b.iter_batched(
            || beat.clone(),
            |fresh| {
                out.clear();
                black_box(core.replace_books(NOW, fresh, &mut out))
            },
            BatchSize::SmallInput,
        );
    });
    // Status/plan rendering on a populated scheduler after the refresh.
    g.bench_function("status_populated_plan", |b| {
        let mut core = Core::default();
        let mut out = Vec::with_capacity(256);
        core.step(NOW, Input::Books(heartbeat_from(&book)), &mut out);
        (0..200).for_each(|i| core.step(NOW, arrival(i, Lane::Auto), &mut out));
        b.iter(|| black_box(core.status(NOW).plan.len()));
    });
    g.finish();
}

fn heartbeat_from(book: &[Offer]) -> Heartbeat {
    let speeds = speeds();
    let markets = MODELS
        .iter()
        .map(|(m, s)| {
            Market::new(
                ModelId::try_from(*m).unwrap(),
                Score::try_from(*s).unwrap(),
                NOW,
                book,
                &speeds,
                NOW,
            )
            .unwrap()
        })
        .collect();
    Heartbeat::new(NOW, Score::try_from(24.0).unwrap(), markets)
}

fn core_benches(c: &mut Criterion) {
    let beat = heartbeat();
    let mut g = c.benchmark_group("core");
    g.throughput(Throughput::Elements(1));
    g.bench_function("cloud_request_lifecycle", |b| {
        let mut core = Core::default();
        let mut out = Vec::with_capacity(16);
        core.step(NOW, Input::Books(beat.clone()), &mut out);
        let mut id = 0u64;
        b.iter(|| {
            id += 1;
            let rid = RequestId::new(id);
            out.clear();
            core.step(NOW, arrival(id, Lane::Auto), &mut out);
            core.step(
                NOW,
                Input::Committed {
                    id: rid,
                    seller: SellerId::try_from("seller-23").ok(),
                },
                &mut out,
            );
            let usage = Usage {
                prompt: Tokens::new(40_000),
                completion: Tokens::new(2_000),
                charged: Some(Spend::new(5)),
            };
            core.step(
                NOW,
                Input::Finished {
                    id: rid,
                    usage: Some(usage),
                },
                &mut out,
            );
            black_box(out.len())
        });
    });
    g.bench_function("local_queue_wake", |b| {
        b.iter_batched(
            || {
                let mut core = Core::default();
                let mut out = Vec::with_capacity(64);
                (0..40).for_each(|i| core.step(NOW, arrival(i, Lane::Local), &mut out));
                (core, out)
            },
            |(mut core, mut out)| {
                out.clear();
                for i in 0..8 {
                    core.step(
                        NOW,
                        Input::Finished {
                            id: RequestId::new(i),
                            usage: None,
                        },
                        &mut out,
                    );
                }
                black_box(out.len())
            },
            BatchSize::SmallInput,
        );
    });
    for n in [16u64, 256, 4096] {
        g.bench_function(format!("wake_blocked/{n}"), |b| {
            b.iter_batched(
                || {
                    let mut core = Core::default();
                    let mut out = Vec::with_capacity(n as usize + 4);
                    for i in 0..ai_deals_core::domain::Gpu::Rtx5090.slots() {
                        core.step(
                            NOW,
                            arrival(
                                10_000 + u64::from(i),
                                Lane::Pinned(ai_deals_core::domain::Gpu::Rtx5090),
                            ),
                            &mut out,
                        );
                    }
                    for i in 0..n {
                        out.clear();
                        let mut input = arrival(
                            100_000 + i,
                            Lane::Pinned(ai_deals_core::domain::Gpu::Rtx5090),
                        );
                        if let Input::Arrive(a) = &mut input {
                            a.root = SessionId::try_from("blocked").ok();
                        }
                        core.step(NOW, input, &mut out);
                    }
                    assert_eq!(core.status(NOW).waiting, n as usize);
                    (core, out)
                },
                |(mut core, mut out)| {
                    out.clear();
                    core.step(NOW, Input::Tick, &mut out);
                    assert!(out.is_empty());
                    black_box(out.len())
                },
                BatchSize::SmallInput,
            )
        });
        g.bench_function(format!("wake_multigrant/{n}"), |b| {
            b.iter_batched(
                || {
                    let mut core = Core::default().with_cloud_cap(10_000);
                    let mut out = Vec::with_capacity(n as usize + 64);
                    core.step(NOW, Input::Books(beat.clone()), &mut out);
                    for i in 0..ai_deals_core::domain::Gpu::Rtx3090.slots() {
                        core.step(
                            NOW,
                            arrival(
                                20_000 + u64::from(i),
                                Lane::Pinned(ai_deals_core::domain::Gpu::Rtx3090),
                            ),
                            &mut out,
                        );
                    }
                    for i in 0..ai_deals_core::domain::Gpu::Rtx5090.slots() {
                        core.step(
                            NOW,
                            arrival(
                                30_000 + u64::from(i),
                                Lane::Pinned(ai_deals_core::domain::Gpu::Rtx5090),
                            ),
                            &mut out,
                        );
                    }
                    core.pause_cloud(NOW, 1_000, &mut out);
                    for i in 0..n {
                        out.clear();
                        let mut input = arrival(
                            100_000 + i,
                            Lane::Pinned(ai_deals_core::domain::Gpu::Rtx5090),
                        );
                        if let Input::Arrive(a) = &mut input {
                            a.root = SessionId::try_from("blocked").ok();
                        }
                        core.step(NOW, input, &mut out);
                    }
                    for i in 0..64 {
                        out.clear();
                        let mut input = arrival(200_000 + i, Lane::Auto);
                        if let Input::Arrive(a) = &mut input {
                            a.root = SessionId::try_from("eligible").ok();
                        }
                        core.step(NOW, input, &mut out);
                    }
                    assert_eq!(core.status(NOW).waiting, n as usize + 64);
                    (core, out)
                },
                |(mut core, mut out)| {
                    out.clear();
                    core.step(NOW.after(1_001), Input::Tick, &mut out);
                    assert_eq!(out.len(), 64);
                    black_box(out.len())
                },
                BatchSize::SmallInput,
            )
        });
    }

    g.bench_function("failover_walk", |b| {
        let mut core = Core::default();
        let mut out = Vec::with_capacity(16);
        core.step(NOW, Input::Books(beat.clone()), &mut out);
        let mut id = 1_000_000u64;
        b.iter(|| {
            id += 1;
            let rid = RequestId::new(id);
            out.clear();
            core.step(NOW, arrival(id, Lane::Auto), &mut out);
            core.step(
                NOW,
                Input::Failed {
                    id: rid,
                    cause: ai_deals_core::core::Cause::Status(400),
                    seller: None,
                },
                &mut out,
            );
            core.step(NOW, Input::Cancelled { id: rid }, &mut out);
            black_box(matches!(out.first(), Some(Effect::Dispatch { .. })))
        });
    });
    // A full queue pinned to one card must not slow a freed slot on the other.
    let blocked = || {
        let mut core = Core::default();
        let mut out = Vec::with_capacity(64);
        let total = Gpu::TOTAL_SLOTS as u64;
        (0..total).for_each(|i| core.step(NOW, arrival(i, Lane::Local), &mut out));
        (total..total + 10_000)
            .for_each(|i| core.step(NOW, arrival(i, Lane::Pinned(Gpu::Rtx3090)), &mut out));
        (core, out)
    };
    g.bench_function("wake_with_10k_blocked_waiters", |b| {
        let (mut core, mut out) = blocked();
        let mut held = 0u64;
        let mut next = 20_000u64;
        b.iter(|| {
            out.clear();
            let id = RequestId::new(held);
            core.step(NOW, Input::Finished { id, usage: None }, &mut out);
            core.step(NOW, arrival(next, Lane::Local), &mut out);
            held = next;
            next += 1;
            black_box(out.len())
        });
    });
    g.bench_function("tick_with_10k_blocked_waiters", |b| {
        let (mut core, mut out) = blocked();
        let id = RequestId::new(0);
        core.step(NOW, Input::Finished { id, usage: None }, &mut out);
        b.iter(|| {
            out.clear();
            core.step(NOW, Input::Tick, &mut out);
            black_box(out.len())
        });
    });
    g.bench_function("status", |b| {
        let mut core = Core::default();
        let mut out = Vec::new();
        core.step(NOW, Input::Books(beat.clone()), &mut out);
        b.iter(|| black_box(core.status(NOW).plan.len()));
    });
    g.finish();
}

fn book_benches(c: &mut Criterion) {
    let speeds = speeds();
    let book = offers(256);
    let mut g = c.benchmark_group("book");
    g.throughput(Throughput::Elements(book.len() as u64));
    g.bench_function("market_new_256_offers", |b| {
        b.iter(|| {
            black_box(
                Market::new(
                    ModelId::try_from("glm-5.4").unwrap(),
                    Score::try_from(37.2).unwrap(),
                    NOW,
                    &book,
                    &speeds,
                    NOW,
                )
                .unwrap(),
            )
        });
    });
    let market = Market::new(
        ModelId::try_from("glm-5.4").unwrap(),
        Score::try_from(37.2).unwrap(),
        NOW,
        &book,
        &speeds,
        NOW,
    )
    .unwrap();
    let affinity = SellerId::try_from("seller-3").unwrap();
    g.throughput(Throughput::Elements(1));
    g.bench_function("route", |b| {
        b.iter(|| black_box(market.route(Some(&affinity))))
    });
    g.finish();
}

fn wire_benches(c: &mut Criterion) {
    let body = chat_body(300);
    let beat = heartbeat();
    let route = beat.candidates(NOW).next().unwrap().route(None).unwrap();
    let dispatch = ai_deals_core::core::Dispatch {
        attempt: ai_deals_core::core::Attempt::Cloud(route.into()),
        max_tokens: Tokens::new(16_384),
    };
    let mut g = c.benchmark_group("wire");
    for size in [
        1024,
        16384,
        65536,
        262144,
        1 << 20,
        4 << 20,
        16 << 20,
        64 << 20,
    ] {
        g.throughput(Throughput::Bytes(size as u64));
        g.bench_with_input(
            criterion::BenchmarkId::new("parse", size),
            &size,
            |b, &size| {
                let mut payload = br#"{"messages":[{"role":"user","content":""#.to_vec();
                payload.resize(size - 4, b'x');
                payload.extend_from_slice(br#""}]}"#);
                assert!(Body::parse(&payload).is_ok());
                b.iter(|| Body::parse(black_box(&payload)));
            },
        );
    }
    g.throughput(Throughput::Bytes(body.len() as u64));
    g.bench_function("parse_render_chat_body", |b| {
        let mut out = Vec::with_capacity(body.len() + 1024);
        b.iter(|| {
            let parsed = Body::parse(black_box(&body)).unwrap();
            parsed.render(&dispatch, &mut out);
            black_box(out.len())
        });
    });
    let mut turns = vec![
        json!({"role":"system","content":"line of a system prompt\n".repeat(1_400)}),
        json!({"role":"user","content":"worker task"}),
    ];
    for _ in 0..100 {
        turns.push(json!({"role":"assistant","content":"reading"}));
        turns.push(json!({"role":"tool","content":"y".repeat(2_000)}));
    }
    let agent = serde_json::to_vec(&json!({"model":"auto","messages":turns})).unwrap();
    g.throughput(Throughput::Bytes(agent.len() as u64));
    g.bench_function("parse_agent_body", |b| {
        b.iter(|| Body::parse(black_box(&agent)));
    });
    g.bench_function("opening_agent_body", |b| {
        let parsed = Body::parse(&agent).unwrap();
        assert!(parsed.opening().is_some());
        b.iter(|| black_box(&parsed).opening());
    });
    let stream = sse();
    g.throughput(Throughput::Bytes(stream.len() as u64));
    g.bench_function("precommit_until_visible", |b| {
        b.iter(|| {
            let mut p = Precommit::default();
            let mut verdict = Verdict::Pending;
            for chunk in stream.chunks(1_400) {
                verdict = p.push(chunk);
                if verdict != Verdict::Pending {
                    break;
                }
            }
            black_box(verdict)
        });
    });
    let surrogate = surrogate_body();
    g.throughput(Throughput::Bytes(surrogate.len() as u64));
    g.bench_function("parse_render_lone_surrogate", |b| {
        let mut out = Vec::with_capacity(surrogate.len() + 1024);
        b.iter(|| {
            let parsed = Body::parse(black_box(&surrogate)).unwrap();
            parsed.render(&dispatch, &mut out);
            black_box(out.len())
        });
    });
    let mut tail_stream = stream;
    tail_stream.extend_from_slice(br#"data: {"choices":[],"usage":{"prompt_tokens":40000,"completion_tokens":2000,"cost":0.000005}}"#);
    tail_stream.extend_from_slice(b"\n\ndata: [DONE]\n\n");
    g.throughput(Throughput::Bytes(tail_stream.len() as u64));
    g.bench_function("tail_usage", |b| {
        b.iter(|| {
            let mut t = Tail::default();
            tail_stream.chunks(1_400).for_each(|c| t.push(c));
            black_box(t.usage())
        });
    });
    g.finish();
}

criterion_group!(
    benches,
    core_benches,
    retry_benches,
    queue_benches,
    refresh_benches,
    book_benches,
    wire_benches
);
criterion_main!(benches);
