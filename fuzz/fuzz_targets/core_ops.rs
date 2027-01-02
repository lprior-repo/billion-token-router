#![no_main]
use ai_deals_core::{
    book::{Heartbeat, Market, Offer, Speeds},
    core::{Arrival, Attempt, Cause, Core, Effect, Input, Lane, MAX_TRIED, REPLY, Usage},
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
    Grant,
    Revoke(i64),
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
            10 => Op::Grant,
            13 => Op::Revoke(i64::from(r.u32le() % 700_001)),
            11 => Op::Failed {
                slot: r.byte() % SLOTS,
                cause: 429,
            },
            12 => Op::Books {
                model: r.byte(),
                score_tenths: 500,
                age: 0,
                offers: vec![RawOffer {
                    eff_in: 1,
                    eff_out: 1,
                    list_in: 10,
                    list_out: 10,
                    write: 0,
                    flags: 7,
                }],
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

enum Flight {
    Idle,
    Local,
    Cloud(ModelId),
    Committed,
}

struct Slot {
    lane: Lane,
    tried: Vec<ModelId>,
    throttled: usize,
    flight: Flight,
}

impl Slot {
    const fn new(lane: Lane) -> Self {
        Self {
            lane,
            tried: Vec::new(),
            throttled: 0,
            flight: Flight::Idle,
        }
    }

    fn fail(&mut self, cause: u16) {
        if matches!(self.flight, Flight::Committed) {
            return;
        }
        if let Flight::Cloud(model) = std::mem::replace(&mut self.flight, Flight::Idle) {
            if cause == 429 {
                self.throttled += 1;
            } else {
                self.tried.push(model);
            }
        }
    }
}

fn state(slots: &mut [Slot], slot: u8) -> Result<&mut Slot, &'static str> {
    slots
        .get_mut(usize::from(slot))
        .ok_or("invalid request slot")
}

fn exercise(data: &[u8]) -> Result<(), Box<dyn std::error::Error>> {
    let ops = decode(data);
    let paced = ops
        .iter()
        .any(|(_, op)| matches!(op, Op::Grant | Op::Revoke(_)));
    let mut core = if paced {
        Core::paced(false)
    } else {
        Core::default()
    };
    let mut now = Millis::new(NOW);
    let mut slots = [const { Slot::new(Lane::Auto) }; SLOTS as usize];
    let mut out = Vec::new();

    for (idx, (delta, op)) in ops.into_iter().enumerate() {
        now = now.after(delta);
        out.clear();
        let mut granted = false;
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
                    let request = state(&mut slots, slot)?;
                    request.tried.clear();
                    request.throttled = 0;
                    request.flight = Flight::Idle;
                    request.lane = arriving;
                }
                core.step(
                    now,
                    Input::Arrive(Arrival {
                        independent_credits: 0,
                        blocked_venues: 0,
                        only: None,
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
                state(&mut slots, slot)?.fail(cause);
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
                let request = state(&mut slots, slot)?;
                if matches!(request.flight, Flight::Cloud(_) | Flight::Local) {
                    request.flight = Flight::Committed;
                }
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
                state(&mut slots, slot)?.flight = Flight::Idle;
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
                state(&mut slots, slot)?.flight = Flight::Idle;
                core.step(
                    now,
                    Input::Cancelled {
                        id: RequestId::new(slot as u64 + 1),
                    },
                    &mut out,
                );
            }
            Op::Tick => core.step(now, Input::Tick, &mut out),
            Op::Grant => granted = core.grant_cloud(now, &mut out),
            Op::Revoke(delay) => {
                let before = core.status(now);
                if core.grant_cloud(now, &mut out) {
                    let Some(Effect::Dispatch { id, dispatch }) = out.pop() else {
                        return Err("grant missing cloud dispatch".into());
                    };
                    assert!(matches!(dispatch.attempt, Attempt::Cloud(_)));
                    core.check()?;
                    now = now.after(delay);
                    core.revoke_cloud(now, id, &mut out);
                    assert!(!core.start_cloud(now, id));
                    let after = core.status(now);
                    assert_eq!(before.ledger.cloud, after.ledger.cloud);
                    assert_eq!(before.ledger.failovers, after.ledger.failovers);
                    assert_eq!(before.cloud_busy, after.cloud_busy);
                }
            }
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
        core.check()?;
        let status = core.status(now);
        assert!(status.cloud_busy <= status.cloud_limit);
        let mut cloud_dispatches = 0;
        for effect in &out {
            match effect {
                Effect::Dispatch { id, dispatch } => {
                    let slot = u8::try_from(id.get().checked_sub(1).ok_or("zero request id")?)?;
                    let request = state(&mut slots, slot)?;
                    assert!(matches!(request.flight, Flight::Idle));
                    assert!(
                        !core.committed_to(*id),
                        "dispatch for already-streaming request {} at op {} now {}",
                        id.get(),
                        idx,
                        now.get()
                    );
                    if let Lane::Pinned(gpu) = request.lane {
                        assert_eq!(dispatch.attempt, Attempt::Local(gpu));
                    }
                    if request.lane == Lane::Local {
                        assert!(
                            matches!(dispatch.attempt, Attempt::Local(_)),
                            "local-lane request got cloud dispatch"
                        );
                    }
                    if let Attempt::Cloud(route) = &dispatch.attempt {
                        cloud_dispatches += 1;
                        if paced {
                            assert!(core.start_cloud(now, *id));
                        }
                        assert!(
                            route.output <= CAP,
                            "cloud route output {} exceeds CAP {}",
                            route.output.get(),
                            CAP.get()
                        );
                        let tried = &request.tried;
                        let prior = tried.iter().filter(|m| **m == route.model).count();
                        assert!(prior == 0 || (prior == 1 && tried.last() == Some(&route.model)));
                        assert!(request.throttled <= 5);
                        assert!(tried.len() + request.throttled < MAX_TRIED);
                        request.flight = Flight::Cloud(route.model.clone());
                        assert!(!status.ejected.iter().any(|(m, _)| *m == route.model));
                        assert!(route.floor.get() >= 80);
                    } else {
                        request.flight = Flight::Local;
                    }
                    assert!((1..=REPLY).contains(&dispatch.max_tokens.get()));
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
        if paced {
            assert_eq!(cloud_dispatches, usize::from(granted), "at op {idx}");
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
    Ok(())
}

fuzz_target!(|data| {
    let result = exercise(data);
    assert!(result.is_ok(), "{result:?}");
});
