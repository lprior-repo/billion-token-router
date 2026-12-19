#![allow(
    clippy::disallowed_methods,
    clippy::disallowed_macros,
    clippy::print_stderr
)]

use ai_deals_core::{
    book::{Heartbeat, MAX_SELLERS, Market, Offer, Speeds, TTL_MS},
    core::{
        Arrival, Attempt, Cause, Core, Dispatch, EJECT_MAX_MS, Effect, GPU_DOWN_MS, Input, Lane,
        MAX_WAITING, REPLY, Refusal, Usage, WAIT_LIMIT_MS, reply_budget,
    },
    domain::{CAP, Gpu, Millis, ModelId, RequestId, SellerId, SessionId, Spend, Tokens, Tps},
    exchange::{Event as Wire, Exchange, Step},
};
use rand::{Rng as _, RngCore, SeedableRng};
use rand_chacha::ChaCha8Rng;
use serde_json::Number;
use std::{
    collections::BTreeMap,
    hash::{DefaultHasher, Hash, Hasher},
};

const MODELS: [&str; 6] = [
    "gpt-6.3-astra",
    "gpt-6.2-sol",
    "glm-5.4",
    "gpt-6-luna",
    "kimi-k3",
    "deepseek-v4.1-flash-1214",
];
const SELLERS: [&str; 6] = ["alpha", "bravo", "charlie", "delta", "echo", "foxtrot"];
const SESSIONS: u64 = 12;
const STEPS: usize = 4_000;
const START: Millis = Millis::new(1_800_000_000_000);

struct Rng(ChaCha8Rng);

impl Rng {
    fn seeded(seed: u64) -> Self {
        Self(ChaCha8Rng::seed_from_u64(seed))
    }

    fn below(&mut self, n: u64) -> u64 {
        self.0.random_range(0..n.max(1))
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.0.next_u32() % 100 < percent as u32
    }

    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len() as u64) as usize]
    }
}

const MARATHON_MS: u64 = 900_000;

#[derive(Debug, Clone, Copy)]
struct Swarm {
    cloud_fail: u64,
    local_fail: u64,
    breaks: u64,
    overcharge: u64,
    cancel: u64,
    local_lane: u64,
    burst: u64,
    healthy: u64,
    marathon: u64,
}

impl Swarm {
    fn draw(rng: &mut Rng) -> Self {
        Self {
            cloud_fail: rng.below(80),
            local_fail: rng.below(50),
            breaks: rng.below(30),
            overcharge: rng.below(20),
            cancel: rng.below(25),
            local_lane: rng.below(101),
            burst: rng.below(60),
            healthy: 40 + rng.below(61),
            marathon: rng.below(8),
        }
    }
}

#[derive(Debug, Clone)]
enum Event {
    Arrive,
    Duplicate,
    Books,
    Tick,
    Fail {
        id: RequestId,
        attempt: u32,
        cause: Cause,
    },
    Commit {
        id: RequestId,
        attempt: u32,
        seller: Option<SellerId>,
    },
    Break {
        id: RequestId,
        attempt: u32,
    },
    Finish {
        id: RequestId,
        attempt: u32,
    },
    Cancel {
        id: RequestId,
    },
    Stray,
}

#[derive(Debug, Clone)]
struct Live {
    lane: Lane,
    session: Option<SessionId>,
    context: Tokens,
    attempt: u32,
    current: Option<Dispatch>,
    committed: Option<Option<SellerId>>,
    tried: Vec<ModelId>,
    gpus: u8,
    // The reply being relayed, driven through the same exchange as the shell.
    wire: Option<Exchange>,
}

#[derive(Debug, Default, Clone)]
struct Affinity {
    gpu: Option<Gpu>,
    model: Option<ModelId>,
    seller: Option<SellerId>,
}

struct World {
    rng: Rng,
    swarm: Swarm,
    now: Millis,
    seq: u64,
    queue: BTreeMap<(Millis, u64), Event>,
    core: Core,
    effects: Vec<Effect>,
    live: BTreeMap<RequestId, Live>,
    next_id: u64,
    beat: Option<Heartbeat>,
    busy: [u8; 2],
    down: [Millis; 2],
    fined: BTreeMap<ModelId, Millis>,
    affinity: BTreeMap<SessionId, Affinity>,
    pristine: bool,
    faults: bool,
    trace: DefaultHasher,
    stats: Stats,
    armed: Option<Millis>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct Stats {
    arrived: u64,
    cloud: u64,
    local: u64,
    finished: u64,
    rejected: [u64; 4],
    cancelled: u64,
    overcharges: u64,
    failovers: u64,
    duplicates: u64,
}

fn num(n: u64) -> Option<Number> {
    Some(Number::from(n))
}

impl World {
    fn new(seed: u64) -> Self {
        let mut rng = Rng::seeded(seed);
        let swarm = Swarm::draw(&mut rng);
        let mut w = Self {
            rng,
            swarm,
            now: START,
            seq: 0,
            queue: BTreeMap::new(),
            core: Core::default(),
            effects: Vec::with_capacity(64),
            live: BTreeMap::new(),
            next_id: 1,
            beat: None,
            busy: [0; 2],
            down: [Millis::new(0); 2],
            fined: BTreeMap::new(),
            affinity: BTreeMap::new(),
            pristine: true,
            faults: true,
            trace: DefaultHasher::new(),
            stats: Stats::default(),
            armed: None,
        };
        w.schedule(0, Event::Books);
        w.schedule(0, Event::Arrive);
        w
    }

    fn schedule(&mut self, delay: i64, event: Event) {
        self.seq += 1;
        self.queue.insert((self.now.after(delay), self.seq), event);
    }

    fn market(&mut self, model: &str) -> Option<Market> {
        let score = 200 + self.rng.below(400);
        let book = self
            .now
            .after(-(self.rng.below(TTL_MS as u64 + 20_000) as i64));
        let offers: Vec<Offer> = (0..self.rng.below(7))
            .map(|_| {
                let list_out = 100_000 + self.rng.below(900_000);
                let list_in = 50_000 + self.rng.below(450_000);
                let output = match self.rng.below(4) {
                    0 => CAP.get() + 1 + self.rng.below(400_000),
                    1 => CAP.get(),
                    _ => 1 + self.rng.below(CAP.get()),
                };
                let input = if self.rng.chance(10) {
                    list_in
                } else {
                    self.rng.below(list_in / 10 + 1)
                };
                Offer {
                    provider_id: Some(self.rng.pick(&SELLERS).to_string()),
                    effective_input_per_1m: num(input),
                    effective_output_per_1m: num(output),
                    direct_input_per_1m: num(list_in),
                    direct_output_per_1m: num(list_out),
                    cache_write_per_1m: self
                        .rng
                        .chance(20)
                        .then(|| Number::from(self.rng.below(list_in))),
                    healthy: self.rng.chance(self.swarm.healthy),
                    available: self.rng.chance(self.swarm.healthy),
                    pricing_mode: Some(
                        if self.rng.chance(95) {
                            "per_token"
                        } else {
                            "flat"
                        }
                        .into(),
                    ),
                    cap_remaining: self.rng.chance(10).then(|| Number::from(0u64)),
                }
            })
            .collect();
        let mut speeds = Speeds::new();
        for s in SELLERS {
            let p50 = 10.0 + self.rng.below(200) as f64;
            let samples = 50 + self.rng.below(500);
            if let (true, Some(tps)) = (self.rng.chance(60), Tps::measured(p50, samples)) {
                speeds.insert(SellerId::try_from(s).unwrap(), tps);
            }
        }
        let score = ai_deals_core::domain::Score::try_from(score as f64 / 10.0).ok()?;
        Market::new(
            ModelId::try_from(model).ok()?,
            score,
            book,
            &offers,
            &speeds,
            self.now,
        )
        .ok()
    }

    fn books(&mut self) {
        let models: Vec<&str> = MODELS
            .iter()
            .copied()
            .filter(|_| self.rng.chance(70))
            .collect();
        let markets = models.iter().filter_map(|m| self.market(m)).collect();
        let local =
            ai_deals_core::domain::Score::try_from(24.0 + self.rng.below(100) as f64 / 10.0)
                .unwrap();
        let beat = Heartbeat::new(self.now, local, markets);
        for m in beat.markets() {
            if self
                .fined
                .get(&m.model)
                .is_some_and(|&u| beat.at.since(u) > -EJECT_MAX_MS)
            {
                self.fined.remove(&m.model);
            }
        }
        self.beat = Some(beat.clone());
        self.step(Input::Books(beat));
    }

    fn arrive(&mut self) {
        let id = RequestId::new(self.next_id);
        self.next_id += 1;
        let lane = if self.rng.chance(12) {
            Lane::Pinned(*self.rng.pick(&Gpu::ALL))
        } else if self.rng.chance(self.swarm.local_lane) {
            Lane::Local
        } else {
            Lane::Auto
        };
        let session = self
            .rng
            .chance(90)
            .then(|| SessionId::try_from(format!("s{}", self.rng.below(SESSIONS))).unwrap());
        let context = Tokens::new(match self.rng.below(20) {
            0 => 126_000 + self.rng.below(10_000) as u32,
            _ => self.rng.below(120_000) as u32,
        });
        let requested = Tokens::new(self.rng.below(40_000) as u32);
        self.live.insert(
            id,
            Live {
                lane,
                session: session.clone(),
                context,
                attempt: 0,
                current: None,
                committed: None,
                tried: Vec::new(),
                gpus: 0,
                wire: None,
            },
        );
        self.stats.arrived += 1;
        self.step(Input::Arrive(Arrival {
            root: SessionId::try_from(format!("root{}", id.get() % 15)).ok(),
            id,
            session,
            lane,
            context,
            requested,
        }));
        let touched = self.effects.iter().any(|e| matches!(e, Effect::Dispatch { id: x, .. } | Effect::Reject { id: x, .. } if *x == id));
        assert!(touched || self.core.holds(id), "arrival {id:?} vanished");
        if reply_budget(context, requested).is_none() {
            assert!(
                matches!(
                    self.effects.as_slice(),
                    [Effect::Reject {
                        refusal: Refusal::Context,
                        ..
                    }]
                ),
                "context overflow admitted"
            );
        }
    }

    fn step(&mut self, input: Input) {
        format!("{:?}{input:?}", self.now).hash(&mut self.trace);
        let mut out = std::mem::take(&mut self.effects);
        out.clear();
        self.core.step(self.now, input, &mut out);
        self.core
            .check()
            .unwrap_or_else(|v| panic!("core invariant: {v}"));
        for e in &out {
            format!("{e:?}").hash(&mut self.trace);
            self.observe(e);
        }
        assert_eq!(
            self.core.cards().map(|c| c.busy),
            self.busy,
            "slot accounting diverged"
        );
        assert!(self.busy.iter().all(|&b| b <= Gpu::SLOTS));
        let status = self.core.status(self.now);
        assert_eq!(
            status.sessions,
            self.affinity.len(),
            "ended session resurrected"
        );
        for route in status.plan {
            assert!(route.output <= CAP, "status plans over cap");
        }
        self.effects = out;
        if let Some(at) = self.core.alarm()
            && self.armed != Some(at)
        {
            self.armed = Some(at);
            self.schedule(at.since(self.now).max(0), Event::Tick);
        }
    }

    fn usable(&self, l: &Live, g: Gpu) -> bool {
        l.gpus & g.bit() == 0
            && self.down[g.index()] <= self.now
            && self.busy[g.index()] < Gpu::SLOTS
    }

    fn check_cloud(&self, l: &Live, d: &Dispatch, route: &ai_deals_core::book::Route) {
        assert_eq!(l.lane, Lane::Auto, "local lane sent to cloud");
        assert!(
            route.output <= CAP && !route.sellers.is_empty() && route.sellers.len() <= MAX_SELLERS
        );
        let prior = l.tried.iter().filter(|m| **m == route.model).count();
        assert!(
            prior == 0 || (prior == 1 && l.tried.last() == Some(&route.model)),
            "only one immediate retry is allowed per model"
        );
        assert!(l.tried.len() < ai_deals_core::core::MAX_TRIED);
        let beat = self.beat.as_ref().expect("cloud without books");
        assert!(
            route.score > beat.local,
            "cloud model not smarter than local"
        );
        let market = beat
            .markets()
            .iter()
            .find(|m| m.model == route.model)
            .expect("route outside books");
        assert!(market.fresh(self.now), "stale book routed");
        assert!(
            self.fined.get(&route.model).is_none_or(|&u| self.now >= u),
            "fined model routed"
        );
        for p in &route.sellers {
            let s = &p.id;
            let seller = market
                .sellers
                .iter()
                .find(|x| &x.id == s)
                .expect("seller outside book");
            assert!(
                seller.output <= CAP && seller.output <= route.output && seller.input == p.input
            );
            assert!(seller.floor >= route.floor, "seller below route floor");
            assert!(
                !seller.exposure.admits(route.floor),
                "floor admits an over-cap ask"
            );
        }
        if let Some(a) = l
            .session
            .as_ref()
            .and_then(|s| self.affinity.get(s))
            .filter(|a| a.model.as_ref() == Some(&route.model))
            .and_then(|a| a.seller.as_ref())
            && route.serves(a)
            && prior == 0
        {
            assert_eq!(&route.sellers[0].id, a, "session seller not first");
        }
        if self.pristine && l.tried.is_empty() {
            let cached = l
                .session
                .as_ref()
                .and_then(|s| self.affinity.get(s))
                .and_then(|a| a.model.as_ref());
            let expected = beat
                .candidates(self.now)
                .find(|m| Some(&m.model) == cached)
                .map(|m| m.score)
                .or_else(|| beat.candidates(self.now).map(|m| m.score).max())
                .expect("fresh market");
            assert_eq!(route.score, expected, "wrong session market");
        }
        assert!(d.max_tokens.get() <= REPLY);
    }

    fn check_local(&self, l: &Live, g: Gpu) {
        assert!(self.usable(l, g), "gpu not usable");
        if let Lane::Pinned(pin) = l.lane {
            assert_eq!(g, pin, "pinned request spilled");
            return;
        }
        let cached = l.session.as_ref().and_then(|s| self.affinity.get(s));
        let order = match cached.and_then(|a| a.gpu) {
            Some(Gpu::Rtx3090) => [Gpu::Rtx3090, Gpu::Rtx5090],
            _ => Gpu::ALL,
        };
        let first = order.into_iter().find(|&x| self.usable(l, x));
        assert_eq!(first, Some(g), "gpu preference ignored");
        if l.lane == Lane::Auto && self.pristine && l.tried.is_empty() {
            assert!(
                self.beat
                    .as_ref()
                    .is_none_or(|b| b.candidates(self.now).next().is_none()),
                "local used while cloud open"
            );
        }
    }

    fn observe(&mut self, e: &Effect) {
        match e {
            Effect::Dispatch { id, dispatch } => {
                let l = self
                    .live
                    .get(id)
                    .expect("dispatch for unknown request")
                    .clone();
                assert!(l.committed.is_none(), "replay after output");
                assert!(l.current.is_none(), "two attempts at once");
                let budget = reply_budget(l.context, Tokens::new(u32::MAX)).expect("budget");
                assert!(dispatch.max_tokens <= budget && dispatch.max_tokens.get() >= 1);
                match &dispatch.attempt {
                    Attempt::Cloud(route) => {
                        self.check_cloud(&l, dispatch, route);
                        self.stats.cloud += 1;
                    }
                    Attempt::Local(g) => {
                        self.check_local(&l, *g);
                        self.busy[g.index()] += 1;
                        self.stats.local += 1;
                    }
                }
                let l = self.live.get_mut(id).unwrap();
                l.attempt += 1;
                l.current = Some(dispatch.clone());
                match &dispatch.attempt {
                    Attempt::Cloud(r) => l.tried.push(r.model.clone()),
                    Attempt::Local(g) => l.gpus |= g.bit(),
                }
                let attempt = l.attempt;
                self.gateway(*id, attempt, dispatch.clone());
            }
            Effect::Reject {
                id,
                refusal: Refusal::Duplicate,
            } => {
                assert!(self.core.holds(*id), "duplicate refusal for a free id");
            }
            Effect::Reject { id, refusal } => {
                let l = self.live.remove(id).expect("reject for unknown request");
                assert!(l.committed.is_none(), "rejected after output");
                assert!(l.current.is_none(), "rejected mid attempt");
                assert!(!self.core.holds(*id));
                if *refusal == Refusal::Context {
                    assert!(l.attempt == 0);
                }
                let slot = match refusal {
                    Refusal::Context => 0,
                    Refusal::Busy => 1,
                    Refusal::Exhausted => 2,
                    Refusal::Waited | Refusal::Duplicate => 3,
                };
                self.stats.rejected[slot] += 1;
            }
            Effect::Overcharge {
                model,
                seller: _,
                charged,
                limit,
            } => {
                assert!(charged > limit);
                self.stats.overcharges += 1;
                self.pristine = false;
                self.fined
                    .insert(model.clone(), self.now.after(EJECT_MAX_MS));
            }
        }
    }

    fn gateway(&mut self, id: RequestId, attempt: u32, d: Dispatch) {
        let delay = 1 + self.rng.below(3_000) as i64;
        let fail = self.faults
            && self.rng.chance(match d.attempt {
                Attempt::Cloud(_) => self.swarm.cloud_fail,
                Attempt::Local(_) => self.swarm.local_fail,
            });
        if fail {
            let cause = match self.rng.below(5) {
                0 => Cause::Connect,
                1 => Cause::Timeout,
                2 => Cause::Stream,
                _ => Cause::Status(
                    *self
                        .rng
                        .pick(&[400, 401, 402, 404, 408, 413, 429, 500, 502, 503]),
                ),
            };
            self.schedule(delay, Event::Fail { id, attempt, cause });
            return;
        }
        let seller = match &d.attempt {
            Attempt::Cloud(r) => match self.rng.below(10) {
                0 => SellerId::try_from(*self.rng.pick(&SELLERS)).ok(),
                1 => None,
                _ => Some(self.rng.pick(&r.sellers).id.clone()),
            },
            Attempt::Local(_) => None,
        };
        self.schedule(
            delay,
            Event::Commit {
                id,
                attempt,
                seller,
            },
        );
        let span = if self.rng.chance(self.swarm.marathon) {
            MARATHON_MS
        } else {
            60_000
        };
        let tail = delay + 1 + self.rng.below(span) as i64;
        if self.faults && self.rng.chance(self.swarm.breaks) {
            self.schedule(tail, Event::Break { id, attempt });
        }
        self.schedule(tail + 1, Event::Finish { id, attempt });
    }

    fn current(&self, id: RequestId, attempt: u32) -> Option<&Live> {
        self.live
            .get(&id)
            .filter(|l| l.attempt == attempt && l.current.is_some())
    }

    fn release(&mut self, id: RequestId) -> Option<Live> {
        let l = self.live.get_mut(&id)?;
        if let Some(Dispatch {
            attempt: Attempt::Local(g),
            ..
        }) = l.current.take()
        {
            self.busy[g.index()] -= 1;
        }
        Some(l.clone())
    }

    fn fail(&mut self, id: RequestId, attempt: u32, cause: Cause) {
        let Some(l) = self.current(id, attempt) else {
            return;
        };
        if l.committed.is_some() {
            return;
        }
        let was = l.current.clone().unwrap();
        let billed = matches!(was.attempt, Attempt::Cloud(_))
            && matches!(cause, Cause::Status(_) | Cause::Stream)
            && self.rng.chance(15);
        let failure = self.failing_reply(cause, billed);
        assert_eq!(failure.cause, cause, "exchange misread the reply");
        if matches!(was.attempt, Attempt::Cloud(_)) {
            if let Some(usage) = failure.bill {
                assert!(billed, "bill from a reply that carried none");
                let before = self.stats.overcharges;
                self.step(Input::Billed {
                    id,
                    seller: None,
                    usage,
                });
                assert_eq!(self.stats.overcharges, before + 1);
            } else {
                assert!(!billed, "the failed attempt's bill was lost");
            }
            if matches!(cause, Cause::Status(401 | 402 | 403 | 429)) {
                self.live.get_mut(&id).unwrap().lane = Lane::Local;
            }
        }
        self.release(id);
        match was.attempt {
            Attempt::Local(g) if matches!(cause, Cause::Connect | Cause::Timeout) => {
                self.down[g.index()] = self.now.after(GPU_DOWN_MS);
            }
            Attempt::Cloud(_) if !matches!(cause, Cause::Status(400 | 404 | 413)) => {
                self.pristine = false
            }
            _ => (),
        }
        self.stats.failovers += 1;
        self.step(Input::Failed {
            id,
            cause: failure.cause,
            seller: None,
        });
    }

    // Cut bytes at random places, as a socket would.
    fn pieces(&mut self, bytes: &[u8]) -> Vec<Vec<u8>> {
        let mut cuts: Vec<usize> = (0..self.rng.below(5))
            .map(|_| self.rng.below(bytes.len() as u64 + 1) as usize)
            .chain([bytes.len()])
            .collect();
        cuts.sort_unstable();
        let mut start = 0;
        cuts.into_iter()
            .map(|end| {
                let piece = bytes[start..end].to_vec();
                start = end;
                piece
            })
            .collect()
    }

    fn feed(&mut self, ex: &mut Exchange, bytes: &[u8]) -> Vec<Step> {
        self.pieces(bytes)
            .iter()
            .map(|p| ex.feed(Wire::Chunk(p)))
            .filter(|s| *s != Step::Wait)
            .collect()
    }

    // An upstream reply that should fail with `cause`, as bytes on the wire.
    fn failing_reply(&mut self, cause: Cause, billed: bool) -> ai_deals_core::exchange::Failure {
        const BILL: &str =
            r#""usage":{"prompt_tokens":0,"completion_tokens":1,"buyer_cost_micro":2}"#;
        let bill = if billed {
            format!(",{BILL}")
        } else {
            String::new()
        };
        let mut ex = Exchange::new(cause == Cause::Stream || self.rng.chance(80));
        let steps = match cause {
            Cause::Connect => vec![ex.feed(Wire::Unreachable(cause))],
            Cause::Timeout => {
                if self.rng.chance(50) {
                    ex.feed(Wire::Head { status: 200 });
                }
                vec![ex.feed(Wire::Expired)]
            }
            Cause::Stream => {
                ex.feed(Wire::Head { status: 200 });
                let quiet = "data: {\"choices\":[]}\n".repeat(self.rng.below(3) as usize);
                let line = format!("{quiet}data: {{\"error\":{{\"message\":\"x\"}}{bill}}}\n");
                self.feed(&mut ex, line.as_bytes())
            }
            Cause::Status(status) => {
                ex.feed(Wire::Head { status });
                let body = format!("{{\"error\":{{\"message\":\"x\"}}{bill}}}");
                let mut steps = self.feed(&mut ex, body.as_bytes());
                steps.push(ex.feed(Wire::End));
                steps
            }
        };
        match steps.as_slice() {
            [Step::Fail(failure)] => failure.clone(),
            other => panic!("{cause:?} reply gave {other:?}"),
        }
    }

    fn commit(&mut self, id: RequestId, attempt: u32, seller: Option<SellerId>) {
        let Some(l) = self.current(id, attempt) else {
            return;
        };
        let d = l.current.clone().unwrap();
        let session = l.session.clone();
        let kept = match &d.attempt {
            Attempt::Cloud(r) => seller.clone().filter(|s| r.serves(s)),
            Attempt::Local(_) => None,
        };
        let mut wire = Exchange::new(true);
        wire.feed(Wire::Head { status: 200 });
        let quiet = "data: {\"choices\":[]}\n: ping\n".repeat(self.rng.below(3) as usize);
        let opening =
            format!("{quiet}data: {{\"choices\":[{{\"delta\":{{\"content\":\"a\"}}}}]}}\n");
        let steps = self.feed(&mut wire, opening.as_bytes());
        assert!(
            matches!(steps.first(), Some(Step::Commit(_))),
            "a visible reply did not commit: {steps:?}"
        );
        let live = self.live.get_mut(&id).unwrap();
        live.committed = Some(kept.clone());
        live.wire = Some(wire);
        if let Some(s) = session {
            let a = self.affinity.entry(s).or_default();
            match d.attempt {
                Attempt::Cloud(r) => {
                    if a.model.as_ref() != Some(&r.model) {
                        a.seller = None;
                    }
                    a.model = Some(r.model.clone());
                    a.seller = kept.or(a.seller.take());
                }
                Attempt::Local(g) => a.gpu = Some(g),
            }
        }
        self.step(Input::Committed { id, seller });
        assert!(self.core.committed_to(id));
    }

    fn finish(&mut self, id: RequestId, attempt: u32) {
        let Some(l) = self.current(id, attempt).cloned() else {
            return;
        };
        let d = l.current.clone().unwrap();
        let served = l.committed.clone().flatten();
        let usage = match &d.attempt {
            Attempt::Cloud(r) if self.rng.chance(90) => {
                let prompt = l.context;
                let completion =
                    Tokens::new(self.rng.below(u64::from(d.max_tokens.get()) + 1) as u32);
                let limit =
                    Spend::of(prompt, r.input_of(served.as_ref())).plus(Spend::of(completion, CAP));
                let charged = if self.faults && self.rng.chance(self.swarm.overcharge) {
                    limit.plus(Spend::new(1 + self.rng.below(1_000)))
                } else {
                    Spend::new(self.rng.below(limit.get() + 1))
                };
                Some(Usage {
                    prompt,
                    completion,
                    charged: Some(charged),
                })
            }
            _ => None,
        };
        let over = usage
            .and_then(|u| u.charged)
            .is_some_and(|c| match &d.attempt {
                Attempt::Cloud(r) => {
                    let u = usage.unwrap();
                    c > Spend::of(u.prompt, r.input_of(served.as_ref()))
                        .plus(Spend::of(u.completion, CAP))
                }
                Attempt::Local(_) => false,
            });
        let mut wire = l.wire.clone().expect("finished before commit");
        let mut rest = "data: {\"choices\":[{\"delta\":{\"content\":\"b\"}}]}\n"
            .repeat(self.rng.below(4) as usize);
        if let Some(u) = usage {
            let cost = u.charged.map_or(String::new(), |c| {
                format!(",\"buyer_cost_micro\":{}", c.get())
            });
            rest.push_str(&format!(
                "data: {{\"choices\":[],\"usage\":{{\"prompt_tokens\":{},\"completion_tokens\":{}{cost}}}}}\n",
                u.prompt.get(),
                u.completion.get()
            ));
        }
        rest.push_str("data: [DONE]\n\n");
        let relayed = self.feed(&mut wire, rest.as_bytes());
        assert!(relayed.iter().all(|s| *s == Step::Relay));
        let Step::Finish(seen) = wire.feed(Wire::End) else {
            panic!("relay did not finish");
        };
        assert_eq!(seen, usage, "the relay misread the bill");
        let before = self.stats.overcharges;
        self.release(id);
        self.live.remove(&id);
        self.stats.finished += 1;
        self.step(Input::Finished { id, usage: seen });
        assert_eq!(
            self.stats.overcharges - before,
            u64::from(over),
            "overcharge audit wrong"
        );
        assert!(!self.core.holds(id));
    }

    fn cancel(&mut self, id: RequestId) {
        if self.release(id).is_none() {
            return;
        }
        self.live.remove(&id);
        self.stats.cancelled += 1;
        self.step(Input::Cancelled { id });
        assert!(!self.core.holds(id));
    }

    fn stray(&mut self) {
        let id = RequestId::new(self.rng.below(self.next_id + 5));
        if self.live.contains_key(&id) {
            return;
        }
        let input = match self.rng.below(4) {
            0 => Input::Failed {
                id,
                seller: None,
                cause: Cause::Stream,
            },
            1 => Input::Committed { id, seller: None },
            2 => Input::Finished { id, usage: None },
            _ => Input::Cancelled { id },
        };
        self.step(input);
        assert!(self.effects.iter().all(|e| !matches!(e, Effect::Dispatch { id: x, .. } | Effect::Reject { id: x, .. } if *x == id)));
    }

    fn duplicate(&mut self) {
        let Some(&id) = self
            .live
            .keys()
            .nth(self.rng.below(self.live.len() as u64) as usize)
        else {
            return;
        };
        if !self.core.holds(id) {
            return;
        }
        let a = Arrival {
            root: None,
            id,
            session: None,
            lane: Lane::Local,
            context: Tokens::new(10),
            requested: Tokens::new(10),
        };
        self.stats.duplicates += 1;
        self.step(Input::Arrive(a));
        assert!(matches!(
            self.effects.as_slice(),
            [Effect::Reject {
                refusal: Refusal::Duplicate,
                ..
            }]
        ));
        assert!(self.core.holds(id), "duplicate evicted the original");
    }

    fn handle(&mut self, event: Event) {
        match event {
            Event::Arrive => {
                if self.faults {
                    if self.rng.chance(10) {
                        let ended =
                            SessionId::try_from(format!("s{}", self.rng.below(SESSIONS))).unwrap();
                        self.affinity.remove(&ended);
                        for live in self
                            .live
                            .values_mut()
                            .filter(|l| l.session.as_ref() == Some(&ended))
                        {
                            live.session = None;
                        }
                        self.step(Input::SessionEnded(ended));
                    }
                    self.arrive();
                    let gap = if self.rng.chance(self.swarm.burst) {
                        self.rng.below(20)
                    } else {
                        self.rng.below(4_000)
                    };
                    self.schedule(gap as i64, Event::Arrive);
                    let later = self.rng.below(30_000) as i64;
                    if self.rng.chance(self.swarm.cancel) {
                        let id = RequestId::new(self.next_id - 1);
                        self.schedule(later, Event::Cancel { id });
                    }
                    match self.rng.below(50) {
                        0 => self.schedule(later / 6, Event::Duplicate),
                        1 => self.schedule(later / 6, Event::Stray),
                        _ => (),
                    }
                }
            }
            Event::Duplicate => self.duplicate(),
            Event::Stray => self.stray(),
            Event::Books => {
                if self.faults {
                    self.books();
                    let next = 30_000 + self.rng.below(5_000) as i64;
                    self.schedule(next, Event::Books);
                }
            }
            // Sans-IO timers: the core names its next deadline and the world
            // ticks only then. A missed deadline strands requests at drain.
            Event::Tick => self.step(Input::Tick),
            Event::Fail { id, attempt, cause } => self.fail(id, attempt, cause),
            Event::Commit {
                id,
                attempt,
                seller,
            } => self.commit(id, attempt, seller),
            Event::Break { id, attempt } => {
                if self.current(id, attempt).is_some() {
                    self.step(Input::Failed {
                        id,
                        seller: None,
                        cause: Cause::Stream,
                    });
                    assert!(
                        self.effects.is_empty(),
                        "failure after output caused effects"
                    );
                }
            }
            Event::Finish { id, attempt } => self.finish(id, attempt),
            Event::Cancel { id } => self.cancel(id),
        }
    }

    fn pop(&mut self) -> bool {
        let Some(((at, _), event)) = self.queue.pop_first() else {
            return false;
        };
        assert!(at >= self.now, "time went backwards");
        self.now = at;
        self.handle(event);
        true
    }

    fn run(mut self) -> (u64, Stats) {
        for _ in 0..STEPS {
            assert!(self.pop());
        }
        self.faults = false;
        let deadline = self
            .now
            .after(WAIT_LIMIT_MS + TTL_MS + MARATHON_MS as i64 + 120_000);
        while !self.live.is_empty() && self.now < deadline {
            assert!(self.pop());
        }
        assert!(
            self.live.is_empty(),
            "requests stuck after drain: {:?}",
            self.live.keys().take(8).collect::<Vec<_>>()
        );
        let status = self.core.status(self.now);
        assert_eq!((status.inflight, status.waiting), (0, 0));
        assert_eq!(self.busy, [0, 0]);
        assert_eq!(
            status.ledger.arrived,
            self.stats.arrived + self.stats.duplicates
        );
        assert_eq!(
            status.ledger.rejected,
            self.stats.rejected.iter().sum::<u64>() + self.stats.duplicates
        );
        assert_eq!(
            (
                status.ledger.cloud,
                status.ledger.local,
                status.ledger.overcharges,
                status.ledger.failovers
            ),
            (
                self.stats.cloud,
                self.stats.local,
                self.stats.overcharges,
                self.stats.failovers
            )
        );
        (self.trace.finish(), self.stats)
    }
}

fn seeds() -> Vec<u64> {
    match std::env::var("DST_SEED") {
        Ok(s) => vec![s.parse().expect("DST_SEED")],
        Err(_) => {
            let n = std::env::var("DST_SEEDS")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(64);
            (0..n).map(|i| 0xA1DE_A150_0000_0000 ^ i).collect()
        }
    }
}

impl Stats {
    fn add(self, s: Self) -> Self {
        Self {
            arrived: self.arrived + s.arrived,
            cloud: self.cloud + s.cloud,
            local: self.local + s.local,
            finished: self.finished + s.finished,
            rejected: [0, 1, 2, 3].map(|i| self.rejected[i] + s.rejected[i]),
            cancelled: self.cancelled + s.cancelled,
            overcharges: self.overcharges + s.overcharges,
            failovers: self.failovers + s.failovers,
            duplicates: self.duplicates + s.duplicates,
        }
    }
}

// A normal 4k-event trace cannot hit the 10k queue ceiling. Exercise the
// overload boundary once per campaign rather than making every seed huge.
fn admission_burst(seed: u64) -> Stats {
    let mut rng = Rng::seeded(seed);
    let mut core = Core::default();
    let mut stats = Stats::default();
    let mut effects = Vec::new();
    let slots = usize::from(Gpu::SLOTS) * Gpu::ALL.len();
    for i in 0..MAX_WAITING + slots + 1 {
        let id = RequestId::new(i as u64);
        let lane = if i < slots || rng.chance(50) {
            Lane::Local
        } else {
            Lane::Pinned(*rng.pick(&Gpu::ALL))
        };
        core.step(
            START,
            Input::Arrive(Arrival {
                id,
                lane,
                root: SessionId::try_from(format!("root-{}", rng.below(15))).ok(),
                session: None,
                context: Tokens::new(100),
                requested: Tokens::new(100),
            }),
            &mut effects,
        );
        stats.arrived += 1;
        match effects.as_slice() {
            [Effect::Dispatch { dispatch, .. }] if i < slots => {
                assert!(matches!(dispatch.attempt, Attempt::Local(_)));
                stats.local += 1;
            }
            [] if i >= slots && i < MAX_WAITING + slots => assert!(core.holds(id)),
            [
                Effect::Reject {
                    id: rejected,
                    refusal: Refusal::Busy,
                },
            ] if i == MAX_WAITING + slots => {
                assert_eq!(*rejected, id);
                assert!(!core.holds(id));
                stats.rejected[1] += 1;
            }
            _ => panic!("incorrect admission at {i}: {effects:?}"),
        }
        effects.clear();
    }
    core.check().unwrap();
    core.step(START.after(WAIT_LIMIT_MS), Input::Tick, &mut effects);
    assert_eq!(effects.len(), MAX_WAITING);
    for effect in effects {
        assert!(matches!(
            effect,
            Effect::Reject {
                refusal: Refusal::Waited,
                ..
            }
        ));
        stats.rejected[3] += 1;
    }
    for i in 0..slots {
        core.step(
            START,
            Input::Cancelled {
                id: RequestId::new(i as u64),
            },
            &mut Vec::new(),
        );
        stats.cancelled += 1;
    }
    assert_eq!(core.status(START).inflight, 0);
    core.check().unwrap();
    stats
}

#[test]
fn simulation_holds_every_invariant() {
    use rayon::prelude::*;
    let seeds = seeds();
    let burst = admission_burst(seeds[0]);
    let outcome: Result<Stats, u64> = seeds
        .into_par_iter()
        .map(|seed| std::panic::catch_unwind(|| World::new(seed).run().1).map_err(|_| seed))
        .try_reduce(Stats::default, |a, b| Ok(a.add(b)));
    let total = outcome
        .unwrap_or_else(|seed| panic!("DST failed: rerun with DST_SEED={seed}"))
        .add(burst);
    assert!(
        total.cloud > 0
            && total.local > 0
            && total.failovers > 0
            && total.overcharges > 0
            && total.cancelled > 0
            && total.rejected.iter().all(|&n| n > 0)
            && total.duplicates > 0,
        "{total:?}"
    );
    eprintln!("{total:?}");
}

#[test]
fn simulation_is_deterministic() {
    for seed in seeds().into_iter().take(8) {
        assert_eq!(
            World::new(seed).run().0,
            World::new(seed).run().0,
            "seed {seed} diverged"
        );
    }
}
