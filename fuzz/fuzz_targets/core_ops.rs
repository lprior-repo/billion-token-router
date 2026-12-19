#![no_main]
use ai_deals_core::{
    book::{Heartbeat, Market, Offer, Speeds},
    core::{Arrival, Attempt, Cause, Core, Effect, Input, Lane, Usage},
    domain::{
        CAP, Gpu, Millis, ModelId, RequestId, Score, SellerId, SessionId, Spend, Tokens, Tps,
    },
};
use libfuzzer_sys::fuzz_target;
use serde_json::Number;

const NOW: i64 = 1_000_000_000;
const SLOTS: u8 = 32;
const MODELS: [&str; 3] = ["glm-5.4", "deepseek-v4.1-flash-1214", "gpt-6-luna"];
const SELLERS: [&str; 4] = ["prov-a", "prov-b", "prov-c", "prov-d"];
const MAX_OPS: usize = 512;

struct Reader<'a> {
    data: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn byte(&mut self) -> u8 {
        let b = self.data.get(self.at).copied().unwrap_or(0);
        self.at += 1;
        b
    }
    fn u16le(&mut self) -> u16 {
        u16::from_le_bytes([self.byte(), self.byte()])
    }
    fn u32le(&mut self) -> u32 {
        u32::from_le_bytes([self.byte(), self.byte(), self.byte(), self.byte()])
    }
    fn u64le(&mut self) -> u64 {
        u64::from_le_bytes([
            self.byte(),
            self.byte(),
            self.byte(),
            self.byte(),
            self.byte(),
            self.byte(),
            self.byte(),
            self.byte(),
        ])
    }
    fn done(&self) -> bool {
        self.at >= self.data.len()
    }
}

#[derive(Debug)]
struct RawOffer {
    eff_in: u32,
    eff_out: u32,
    list_in: u32,
    list_out: u32,
    write: u32,
    flags: u8,
}

#[derive(Debug)]
enum Op {
    End(u8),
    Bill {
        slot: u8,
        charged: u64,
    },
    Arrive {
        slot: u8,
        lane: u8,
        session: u8,
        context: u32,
        requested: u32,
    },
    Failed {
        slot: u8,
        cause: u16,
    },
    Committed {
        slot: u8,
        seller: u8,
    },
    Finished {
        slot: u8,
        prompt: u32,
        completion: u32,
        charged: u64,
        has_charged: bool,
    },
    Cancelled {
        slot: u8,
    },
    Tick,
    Books {
        model: u8,
        score_tenths: u16,
        age: u32,
        offers: Vec<RawOffer>,
    },
}

fn decode(data: &[u8]) -> Vec<(i64, Op)> {
    let mut r = Reader { data, at: 0 };
    let count = (r.u16le() as usize).min(MAX_OPS);
    let mut ops = Vec::new();
    for _ in 0..count {
        if r.done() {
            break;
        }
        let delta = (r.u64le() % 700_001) as i64;
        let op = match r.byte() {
            1 => Op::Arrive {
                slot: r.byte() % SLOTS,
                lane: r.byte(),
                session: r.byte(),
                context: r.u32le(),
                requested: r.u32le(),
            },
            2 => Op::Failed {
                slot: r.byte() % SLOTS,
                cause: r.u16le(),
            },
            3 => Op::Committed {
                slot: r.byte() % SLOTS,
                seller: r.byte(),
            },
            4 => Op::Finished {
                slot: r.byte() % SLOTS,
                prompt: r.u32le(),
                completion: r.u32le(),
                has_charged: r.byte() != 0,
                charged: r.u64le(),
            },
            5 => Op::Cancelled {
                slot: r.byte() % SLOTS,
            },
            6 => Op::Tick,
            8 => Op::End(r.byte() % 4),
            9 => Op::Bill {
                slot: r.byte() % SLOTS,
                charged: r.u64le(),
            },
            7 => {
                let n = r.byte() % 6;
                let mut offers = Vec::with_capacity(n as usize);
                for _ in 0..n {
                    offers.push(RawOffer {
                        eff_in: r.u32le(),
                        eff_out: r.u32le(),
                        list_in: r.u32le(),
                        list_out: r.u32le(),
                        write: r.u32le(),
                        flags: r.byte(),
                    });
                }
                Op::Books {
                    model: r.byte(),
                    score_tenths: r.u16le(),
                    age: r.u32le(),
                    offers,
                }
            }
            _ => Op::Tick,
        };
        ops.push((delta, op));
    }
    ops
}

fuzz_target!(|data| {
    let mut core = Core::default();
    let mut now = Millis::new(NOW);
    let mut lane = [Lane::Auto; SLOTS as usize];
    let mut tried: [Vec<ModelId>; SLOTS as usize] = Default::default();

    for (idx, (delta, op)) in decode(data).into_iter().enumerate() {
        now = now.after(delta);
        let mut out = Vec::new();
        match op {
            Op::End(session) => core.step(
                now,
                Input::SessionEnded(SessionId::try_from(format!("s{session}")).unwrap()),
                &mut out,
            ),
            Op::Bill { slot, charged } => core.step(
                now,
                Input::Billed {
                    id: RequestId::new(slot as u64 + 1),
                    seller: None,
                    usage: Usage {
                        prompt: Tokens::new(1),
                        completion: Tokens::new(1),
                        charged: Some(Spend::new(charged)),
                    },
                },
                &mut out,
            ),
            Op::Arrive {
                slot,
                lane: lane_b,
                session,
                context,
                requested,
            } => {
                let arriving = match lane_b % 4 {
                    0 => Lane::Auto,
                    1 => Lane::Local,
                    2 => Lane::Pinned(Gpu::Rtx5090),
                    _ => Lane::Pinned(Gpu::Rtx3090),
                };
                if !core.holds(RequestId::new(slot as u64 + 1)) {
                    tried[slot as usize].clear();
                    lane[slot as usize] = arriving;
                }
                core.step(
                    now,
                    Input::Arrive(Arrival {
                        root: SessionId::try_from(format!("root{}", session % 3)).ok(),
                        id: RequestId::new(slot as u64 + 1),
                        session: (session != 0xFF)
                            .then(|| SessionId::try_from(format!("s{}", session % 4)).unwrap()),
                        lane: arriving,
                        context: Tokens::new(context),
                        requested: Tokens::new(requested),
                    }),
                    &mut out,
                );
            }
            Op::Failed { slot, cause } => {
                let cause = match cause {
                    0 => Cause::Connect,
                    1 => Cause::Timeout,
                    2 => Cause::Stream,
                    c => Cause::Status(c),
                };
                core.step(
                    now,
                    Input::Failed {
                        id: RequestId::new(slot as u64 + 1),
                        seller: None,
                        cause,
                    },
                    &mut out,
                );
            }
            Op::Committed { slot, seller } => {
                let seller = (seller != 0xFF)
                    .then(|| SellerId::try_from(SELLERS[(seller % 4) as usize]).unwrap());
                core.step(
                    now,
                    Input::Committed {
                        id: RequestId::new(slot as u64 + 1),
                        seller,
                    },
                    &mut out,
                );
            }
            Op::Finished {
                slot,
                prompt,
                completion,
                charged,
                has_charged,
            } => {
                core.step(
                    now,
                    Input::Finished {
                        id: RequestId::new(slot as u64 + 1),
                        usage: Some(Usage {
                            prompt: Tokens::new(prompt),
                            completion: Tokens::new(completion),
                            charged: has_charged.then(|| Spend::new(charged)),
                        }),
                    },
                    &mut out,
                );
            }
            Op::Cancelled { slot } => {
                core.step(
                    now,
                    Input::Cancelled {
                        id: RequestId::new(slot as u64 + 1),
                    },
                    &mut out,
                );
            }
            Op::Tick => core.step(now, Input::Tick, &mut out),
            Op::Books {
                model,
                score_tenths,
                age,
                offers,
            } => {
                let market_score = Score::try_from((score_tenths % 1_000) as f64 / 10.0).unwrap();
                let model_id = ModelId::try_from(MODELS[model as usize % MODELS.len()]).unwrap();
                let mut speeds = Speeds::new();
                for offer in &offers {
                    if offer.flags & 1 != 0 {
                        if let Some(tps) =
                            Tps::measured((offer.eff_out % 10_000) as f64 / 10.0, 100)
                        {
                            if let Ok(id) = SellerId::try_from(SELLERS[(offer.flags % 4) as usize])
                            {
                                speeds.insert(id, tps);
                            }
                        }
                    }
                }
                let built: Vec<Offer> = offers
                    .iter()
                    .map(|o| Offer {
                        provider_id: Some(SELLERS[(o.flags % 4) as usize].to_string()),
                        effective_input_per_1m: Some(Number::from(o.eff_in as u64)),
                        effective_output_per_1m: Some(Number::from(o.eff_out as u64)),
                        direct_input_per_1m: Some(Number::from(o.list_in as u64)),
                        direct_output_per_1m: Some(Number::from(o.list_out as u64)),
                        cache_write_per_1m: Some(Number::from(o.write as u64)),
                        healthy: o.flags & 1 != 0,
                        available: o.flags & 2 != 0,
                        pricing_mode: Some(
                            if o.flags & 4 != 0 {
                                "per_token"
                            } else {
                                "flat"
                            }
                            .to_string(),
                        ),
                        cap_remaining: if o.flags & 8 != 0 {
                            Some(Number::from(0u64))
                        } else {
                            None
                        },
                    })
                    .collect();
                let book_at = now.after(-((age % 200_000) as i64));
                let markets = Market::new(model_id, market_score, book_at, &built, &speeds, now)
                    .into_iter()
                    .collect();
                core.step(
                    now,
                    Input::Books(Heartbeat::new(now, Score::try_from(24.0).unwrap(), markets)),
                    &mut out,
                );
            }
        }
        core.check()
            .unwrap_or_else(|v| panic!("core violation {v:?} at now {}", now.get()));
        let status = core.status(now);
        for effect in &out {
            match effect {
                Effect::Dispatch { id, dispatch } => {
                    let slot = (id.get() - 1) as usize;
                    assert!(
                        !core.committed_to(*id),
                        "dispatch for already-streaming request {} at op {} now {}",
                        id.get(),
                        idx,
                        now.get()
                    );
                    if let Lane::Pinned(gpu) = lane[slot] {
                        assert_eq!(dispatch.attempt, Attempt::Local(gpu));
                    }
                    if lane[slot] == Lane::Local {
                        assert!(
                            matches!(dispatch.attempt, Attempt::Local(_)),
                            "local-lane request got cloud dispatch"
                        );
                    }
                    if let Attempt::Cloud(route) = &dispatch.attempt {
                        assert!(
                            route.output <= CAP,
                            "cloud route output {} exceeds CAP {}",
                            route.output.get(),
                            CAP.get()
                        );
                        let prior = tried[slot].iter().filter(|m| **m == route.model).count();
                        assert!(
                            prior == 0 || (prior == 1 && tried[slot].last() == Some(&route.model))
                        );
                        assert!(tried[slot].len() < ai_deals_core::core::MAX_TRIED);
                        tried[slot].push(route.model.clone());
                        assert!(!status.ejected.iter().any(|(m, _)| *m == route.model));
                        assert!(route.floor.get() >= 80);
                    }
                    assert!(dispatch.max_tokens.get() >= 1);
                }
                Effect::Overcharge {
                    model,
                    charged,
                    limit,
                    ..
                } => {
                    assert!(status.ejected.iter().any(|(m, _)| m == model));
                    assert!(charged > limit);
                }
                Effect::Reject { .. } => {}
            }
        }
        for route in status.plan {
            assert!(
                route.output <= CAP,
                "status plan output {} exceeds CAP {}",
                route.output.get(),
                CAP.get()
            );
        }
    }
});
