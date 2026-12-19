use crate::{
    book::{Heartbeat, Route},
    domain::{
        AUDIT_CAP, Gpu, Micro, Millis, ModelId, RequestId, Score, SellerId, SessionId, Spend,
        Tokens, Tps,
    },
};
use serde::Serialize;
use std::{
    cmp::Reverse,
    collections::{BTreeMap, VecDeque},
};

pub const MAX_INFLIGHT: usize = 256;
pub const MAX_WAITING: usize = 64;
pub const MAX_SESSIONS: usize = 4_096;
pub const MAX_TRIED: usize = 16;
pub const MAX_PENALTIES: usize = 1_024;
pub const WAIT_LIMIT_MS: i64 = 600_000;
pub const EJECT_BASE_MS: i64 = 30_000;
pub const EJECT_MAX_MS: i64 = 600_000;
pub const GPU_DOWN_MS: i64 = 30_000;
pub const CLOUD_OFF_MS: i64 = 60_000;
pub const BLOCK_MS: i64 = 3_600_000;
pub const WINDOW: u32 = 131_072;
pub const REPLY: u32 = 16_384;
pub const TEMPLATE_MARGIN: u32 = 4_096;
pub const MIN_ROOM: u32 = 1_024;

pub fn reply_budget(context: Tokens, requested: Tokens) -> Option<Tokens> {
    let room = WINDOW
        .saturating_sub(context.get())
        .saturating_sub(TEMPLATE_MARGIN);
    (room >= MIN_ROOM).then(|| Tokens::new(room.min(REPLY).min(requested.get().max(1))))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum Lane {
    Auto,
    Local,
}

#[derive(Debug, Clone)]
pub struct Arrival {
    pub id: RequestId,
    pub session: Option<SessionId>,
    pub lane: Lane,
    pub context: Tokens,
    pub requested: Tokens,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cause {
    Connect,
    Timeout,
    Status(u16),
    Stream,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Usage {
    pub prompt: Tokens,
    pub completion: Tokens,
    pub charged: Option<Spend>,
}

#[derive(Debug, Clone)]
pub enum Input {
    Books(Heartbeat),
    Arrive(Arrival),
    Failed {
        id: RequestId,
        cause: Cause,
    },
    Billed {
        id: RequestId,
        seller: Option<SellerId>,
        usage: Usage,
    },
    Committed {
        id: RequestId,
        seller: Option<SellerId>,
    },
    Finished {
        id: RequestId,
        usage: Option<Usage>,
    },
    Cancelled {
        id: RequestId,
    },
    Tick,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[expect(
    clippy::large_enum_variant,
    reason = "inline route avoids a heap allocation per attempt"
)]
pub enum Attempt {
    Cloud(Route),
    Local(Gpu),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Dispatch {
    pub attempt: Attempt,
    pub max_tokens: Tokens,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum Refusal {
    Context,
    Busy,
    Exhausted,
    Waited,
    Duplicate,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Effect {
    Dispatch {
        id: RequestId,
        dispatch: Dispatch,
    },
    Reject {
        id: RequestId,
        refusal: Refusal,
    },
    Overcharge {
        model: ModelId,
        seller: Option<SellerId>,
        charged: Spend,
        limit: Spend,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Phase {
    Waiting {
        since: Millis,
    },
    Trying(Attempt),
    Streaming {
        attempt: Attempt,
        seller: Option<SellerId>,
    },
}

impl Phase {
    fn gpu(&self) -> Option<Gpu> {
        match self {
            Self::Trying(Attempt::Local(g))
            | Self::Streaming {
                attempt: Attempt::Local(g),
                ..
            } => Some(*g),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
struct Request {
    session: Option<SessionId>,
    lane: Lane,
    budget: Tokens,
    models: Vec<ModelId>,
    gpus: u8,
    phase: Phase,
}

#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct Card {
    pub busy: u8,
    pub down_until: Millis,
}

#[derive(Debug, Clone, Default)]
struct Affinity {
    seller: Option<SellerId>,
    gpu: Option<Gpu>,
    stamp: u64,
}

#[derive(Debug, Default)]
struct Sessions {
    map: BTreeMap<SessionId, Affinity>,
    order: BTreeMap<u64, SessionId>,
    clock: u64,
}

impl Sessions {
    fn get(&self, id: Option<&SessionId>) -> Option<&Affinity> {
        self.map.get(id?)
    }

    fn touch(&mut self, id: &SessionId, change: impl FnOnce(&mut Affinity)) {
        if !self.map.contains_key(id)
            && self.map.len() >= MAX_SESSIONS
            && let Some((_, oldest)) = self.order.pop_first()
        {
            self.map.remove(&oldest);
        }
        self.clock = self.clock.wrapping_add(1);
        let entry = self.map.entry(id.clone()).or_default();
        self.order.remove(&entry.stamp);
        entry.stamp = self.clock;
        self.order.insert(self.clock, id.clone());
        change(entry);
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
enum Blame {
    #[default]
    Fault,
    Overcharge,
}

#[derive(Debug, Clone, Copy, Default)]
struct Strike {
    count: u8,
    until: Millis,
    blame: Blame,
}

#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct Ledger {
    pub arrived: u64,
    pub cloud: u64,
    pub local: u64,
    pub failovers: u64,
    pub rejected: u64,
    pub overcharges: u64,
    pub spend: Spend,
}

#[derive(Debug, Default)]
pub struct Core {
    beat: Option<Heartbeat>,
    ejected: BTreeMap<ModelId, Strike>,
    blocked: BTreeMap<SellerId, Millis>,
    cloud_off_until: Millis,
    cards: [Card; 2],
    waiting: VecDeque<RequestId>,
    requests: BTreeMap<RequestId, Box<Request>>,
    sessions: Sessions,
    ledger: Ledger,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Violation {
    #[error("{0} holds {1} slots but {2} requests use it")]
    Slots(&'static str, u8, usize),
    #[error("waiting queue disagrees with request phases")]
    Queue,
    #[error("bounds exceeded")]
    Bounds,
}

impl Core {
    pub fn step(&mut self, now: Millis, input: Input, out: &mut Vec<Effect>) {
        match input {
            Input::Books(beat) => {
                self.forgive(&beat);
                self.beat = Some(beat);
                self.wake(now, out);
            }
            Input::Arrive(a) => self.arrive(now, a, out),
            Input::Failed { id, cause } => self.failed(now, id, cause, out),
            Input::Billed { id, seller, usage } => self.billed(now, id, seller, usage, out),
            Input::Committed { id, seller } => self.committed(id, seller),
            Input::Finished { id, usage } => self.finished(now, id, usage, out),
            Input::Cancelled { id } => self.cancelled(now, id, out),
            Input::Tick => self.tick(now, out),
        }
    }

    fn arrive(&mut self, now: Millis, a: Arrival, out: &mut Vec<Effect>) {
        self.ledger.arrived = self.ledger.arrived.saturating_add(1);
        let refusal = if self.requests.contains_key(&a.id) {
            Some(Refusal::Duplicate)
        } else if self.requests.len() >= MAX_INFLIGHT {
            Some(Refusal::Busy)
        } else {
            None
        };
        let budget = reply_budget(a.context, a.requested);
        match (refusal, budget) {
            (Some(r), _) => self.refuse(a.id, r, out),
            (None, None) => self.refuse(a.id, Refusal::Context, out),
            (None, Some(budget)) => {
                let request = Request {
                    session: a.session,
                    lane: a.lane,
                    budget,
                    models: Vec::new(),
                    gpus: 0,
                    phase: Phase::Waiting { since: now },
                };
                self.requests.insert(a.id, Box::new(request));
                self.advance(now, a.id, out);
            }
        }
    }

    fn refuse(&mut self, id: RequestId, refusal: Refusal, out: &mut Vec<Effect>) {
        self.ledger.rejected = self.ledger.rejected.saturating_add(1);
        out.push(Effect::Reject { id, refusal });
    }

    fn next_attempt(&self, now: Millis, req: &Request) -> Option<Attempt> {
        self.next_route(now, req)
            .map(Attempt::Cloud)
            .or_else(|| self.free_gpu(now, req).map(Attempt::Local))
    }

    fn advance(&mut self, now: Millis, id: RequestId, out: &mut Vec<Effect>) {
        let Some(req) = self.requests.get(&id) else {
            return;
        };
        match self.next_attempt(now, req) {
            Some(attempt) => self.launch(id, attempt, out),
            None if self.could_wait(now, req) && self.waiting.len() < MAX_WAITING => {
                self.waiting.push_back(id);
            }
            None => {
                let refusal = if self.could_wait(now, req) {
                    Refusal::Busy
                } else {
                    Refusal::Exhausted
                };
                self.requests.remove(&id);
                self.refuse(id, refusal, out);
            }
        }
    }

    fn launch(&mut self, id: RequestId, attempt: Attempt, out: &mut Vec<Effect>) {
        let Some(req) = self.requests.get_mut(&id) else {
            return;
        };
        match &attempt {
            Attempt::Cloud(route) => {
                req.models.push(route.model.clone());
                self.ledger.cloud = self.ledger.cloud.saturating_add(1);
            }
            Attempt::Local(g) => {
                req.gpus |= g.bit();
                let card = &mut self.cards[g.index()];
                card.busy = card.busy.saturating_add(1);
                self.ledger.local = self.ledger.local.saturating_add(1);
            }
        }
        req.phase = Phase::Trying(attempt.clone());
        let dispatch = Dispatch {
            attempt,
            max_tokens: req.budget,
        };
        out.push(Effect::Dispatch { id, dispatch });
    }

    fn next_route(&self, now: Millis, req: &Request) -> Option<Route> {
        if req.lane == Lane::Local || now < self.cloud_off_until || req.models.len() >= MAX_TRIED {
            return None;
        }
        let affinity = self
            .sessions
            .get(req.session.as_ref())
            .and_then(|a| a.seller.as_ref());
        let blocked = |s: &SellerId| self.blocked.get(s).is_some_and(|&until| now < until);
        let mut best: Option<(Score, Option<Tps>, Reverse<Micro>, Route)> = None;
        for m in self
            .beat
            .as_ref()?
            .candidates(now)
            .filter(|m| !req.models.contains(&m.model) && !self.is_ejected(&m.model, now))
        {
            if best.as_ref().is_some_and(|b| b.0 > m.score) {
                break;
            }
            let Some(route) = m.route(blocked, affinity) else {
                continue;
            };
            let (speed, cheapest) = m.reach(&route);
            let key = (m.score, speed, Reverse(cheapest));
            if best.as_ref().is_none_or(|b| key > (b.0, b.1, b.2)) {
                best = Some((key.0, key.1, key.2, route));
            }
        }
        best.map(|b| b.3)
    }

    fn is_ejected(&self, model: &ModelId, now: Millis) -> bool {
        self.ejected.get(model).is_some_and(|s| now < s.until)
    }

    fn gpu_order(&self, req: &Request) -> [Gpu; 2] {
        match self.sessions.get(req.session.as_ref()).and_then(|a| a.gpu) {
            Some(Gpu::Rtx3090) => [Gpu::Rtx3090, Gpu::Rtx5090],
            _ => Gpu::ALL,
        }
    }

    fn usable(&self, now: Millis, req: &Request, g: Gpu) -> bool {
        req.gpus & g.bit() == 0 && self.cards[g.index()].down_until <= now
    }

    fn free_gpu(&self, now: Millis, req: &Request) -> Option<Gpu> {
        self.gpu_order(req)
            .into_iter()
            .find(|&g| self.usable(now, req, g) && self.cards[g.index()].busy < Gpu::SLOTS)
    }

    fn could_wait(&self, now: Millis, req: &Request) -> bool {
        Gpu::ALL.into_iter().any(|g| self.usable(now, req, g))
    }

    fn release(&mut self, gpu: Option<Gpu>) {
        if let Some(g) = gpu {
            let card = &mut self.cards[g.index()];
            card.busy = card.busy.saturating_sub(1);
        }
    }

    fn wake(&mut self, now: Millis, out: &mut Vec<Effect>) {
        let mut kept = VecDeque::with_capacity(self.waiting.len());
        while let Some(id) = self.waiting.pop_front() {
            match self
                .requests
                .get(&id)
                .and_then(|r| self.next_attempt(now, r))
            {
                Some(attempt) => self.launch(id, attempt, out),
                None => kept.push_back(id),
            }
        }
        self.waiting = kept;
    }

    fn failed(&mut self, now: Millis, id: RequestId, cause: Cause, out: &mut Vec<Effect>) {
        let Some(req) = self
            .requests
            .get_mut(&id)
            .filter(|r| matches!(r.phase, Phase::Trying(_)))
        else {
            return;
        };
        let Phase::Trying(attempt) =
            std::mem::replace(&mut req.phase, Phase::Waiting { since: now })
        else {
            return;
        };
        self.ledger.failovers = self.ledger.failovers.saturating_add(1);
        match attempt {
            Attempt::Cloud(route) => self.penalize_cloud(now, &route.model, cause),
            Attempt::Local(g) => {
                self.release(Some(g));
                if matches!(cause, Cause::Connect | Cause::Timeout) {
                    self.cards[g.index()].down_until = now.after(GPU_DOWN_MS);
                }
            }
        }
        self.wake(now, out);
        self.advance(now, id, out);
    }

    fn billed(
        &mut self,
        now: Millis,
        id: RequestId,
        seller: Option<SellerId>,
        usage: Usage,
        out: &mut Vec<Effect>,
    ) {
        let Some(Phase::Trying(Attempt::Cloud(route))) = self.requests.get(&id).map(|r| &r.phase)
        else {
            return;
        };
        let route = route.clone();
        let seller = seller.filter(|s| route.serves(s));
        self.audit(now, &route, seller, usage, out);
    }

    fn forgive(&mut self, beat: &Heartbeat) {
        let fresh = |until: Millis, length: i64| beat.at.since(until) > -length;
        for m in beat.markets() {
            if self
                .ejected
                .get(&m.model)
                .is_some_and(|s| s.blame == Blame::Overcharge && fresh(s.until, EJECT_MAX_MS))
            {
                self.ejected.remove(&m.model);
            }
            for s in &m.sellers {
                if self
                    .blocked
                    .get(&s.id)
                    .is_some_and(|&until| fresh(until, BLOCK_MS))
                {
                    self.blocked.remove(&s.id);
                }
            }
        }
    }

    fn penalize_cloud(&mut self, now: Millis, model: &ModelId, cause: Cause) {
        match cause {
            Cause::Status(401 | 402) => self.cloud_off_until = now.after(CLOUD_OFF_MS),
            Cause::Status(code) if (400..500).contains(&code) && !matches!(code, 408 | 429) => (),
            _ => self.eject(now, model),
        }
    }

    fn eject(&mut self, now: Millis, model: &ModelId) {
        if !self.ejected.contains_key(model) && self.ejected.len() >= MAX_PENALTIES {
            return;
        }
        let strike = self.ejected.entry(model.clone()).or_default();
        if strike.blame == Blame::Overcharge && now < strike.until {
            return;
        }
        let count = if now.since(strike.until) > EJECT_MAX_MS {
            1
        } else {
            strike.count.saturating_add(1).min(16)
        };
        let wait = EJECT_BASE_MS
            .saturating_mul(1 << (count - 1))
            .min(EJECT_MAX_MS);
        *strike = Strike {
            count,
            until: now.after(wait),
            blame: Blame::Fault,
        };
    }

    fn fine(&mut self, now: Millis, model: &ModelId) {
        if !self.ejected.contains_key(model) && self.ejected.len() >= MAX_PENALTIES {
            let soonest = self
                .ejected
                .iter()
                .min_by_key(|(_, s)| (s.blame, s.until))
                .map(|(m, _)| m.clone());
            if let Some(m) = soonest {
                self.ejected.remove(&m);
            }
        }
        self.ejected.insert(
            model.clone(),
            Strike {
                count: 16,
                until: now.after(EJECT_MAX_MS),
                blame: Blame::Overcharge,
            },
        );
    }

    fn committed(&mut self, id: RequestId, seller: Option<SellerId>) {
        let Some(req) = self.requests.get_mut(&id) else {
            return;
        };
        let Phase::Trying(attempt) = &req.phase else {
            return;
        };
        let (seller, gpu, model) = match attempt {
            Attempt::Cloud(route) => (
                seller.filter(|s| route.serves(s)),
                None,
                Some(route.model.clone()),
            ),
            Attempt::Local(g) => (None, Some(*g), None),
        };
        let Phase::Trying(attempt) = std::mem::replace(
            &mut req.phase,
            Phase::Waiting {
                since: Millis::default(),
            },
        ) else {
            return;
        };
        req.phase = Phase::Streaming {
            attempt,
            seller: seller.clone(),
        };
        let session = req.session.clone();
        if let Some(m) = model
            && self
                .ejected
                .get(&m)
                .is_some_and(|s| s.blame == Blame::Fault)
        {
            self.ejected.remove(&m);
        }
        if let Some(s) = session {
            self.sessions.touch(&s, |a| match gpu {
                None => a.seller = seller.or(a.seller.take()),
                Some(g) => a.gpu = Some(g),
            });
        }
    }

    fn finished(
        &mut self,
        now: Millis,
        id: RequestId,
        usage: Option<Usage>,
        out: &mut Vec<Effect>,
    ) {
        if self
            .requests
            .get(&id)
            .is_none_or(|r| matches!(r.phase, Phase::Waiting { .. }))
        {
            return;
        }
        let Some(req) = self.requests.remove(&id) else {
            return;
        };
        self.release(req.phase.gpu());
        match (&req.phase, usage) {
            (
                Phase::Streaming {
                    attempt: Attempt::Cloud(route),
                    seller,
                },
                Some(u),
            ) => {
                self.audit(now, route, seller.clone(), u, out);
            }
            (Phase::Trying(Attempt::Cloud(route)), Some(u)) => self.audit(now, route, None, u, out),
            _ => (),
        }
        self.wake(now, out);
    }

    fn audit(
        &mut self,
        now: Millis,
        route: &Route,
        seller: Option<SellerId>,
        u: Usage,
        out: &mut Vec<Effect>,
    ) {
        let Some(charged) = u.charged else {
            return;
        };
        self.ledger.spend = self.ledger.spend.plus(charged);
        let limit = Spend::of(u.prompt, route.input_of(seller.as_ref()))
            .plus(Spend::of(u.completion, AUDIT_CAP))
            .plus(Spend::new(1));
        if charged <= limit {
            return;
        }
        self.ledger.overcharges = self.ledger.overcharges.saturating_add(1);
        if let Some(s) = &seller
            && (self.blocked.len() < MAX_PENALTIES || self.blocked.contains_key(s))
        {
            self.blocked.insert(s.clone(), now.after(BLOCK_MS));
        }
        self.fine(now, &route.model);
        out.push(Effect::Overcharge {
            model: route.model.clone(),
            seller,
            charged,
            limit,
        });
    }

    fn cancelled(&mut self, now: Millis, id: RequestId, out: &mut Vec<Effect>) {
        let Some(req) = self.requests.remove(&id) else {
            return;
        };
        if matches!(req.phase, Phase::Waiting { .. }) {
            self.waiting.retain(|w| *w != id);
        }
        self.release(req.phase.gpu());
        self.wake(now, out);
    }

    fn tick(&mut self, now: Millis, out: &mut Vec<Effect>) {
        let expired: Vec<RequestId> = self
            .waiting
            .iter()
            .copied()
            .filter(|id| {
                self.requests.get(id).is_some_and(|r| {
                    matches!(r.phase, Phase::Waiting { since } if now.since(since) >= WAIT_LIMIT_MS)
                })
            })
            .collect();
        for id in expired {
            self.waiting.retain(|w| *w != id);
            self.requests.remove(&id);
            self.refuse(id, Refusal::Waited, out);
        }
        self.blocked.retain(|_, until| now < *until);
        self.ejected
            .retain(|_, s| now.since(s.until) <= EJECT_MAX_MS);
        self.wake(now, out);
    }

    pub fn check(&self) -> Result<(), Violation> {
        for g in Gpu::ALL {
            let holders = self
                .requests
                .values()
                .filter(|r| r.phase.gpu() == Some(g))
                .count();
            let busy = self.cards[g.index()].busy;
            if usize::from(busy) != holders || busy > Gpu::SLOTS {
                return Err(Violation::Slots(g.name(), busy, holders));
            }
        }
        let queued = self
            .requests
            .values()
            .filter(|r| matches!(r.phase, Phase::Waiting { .. }))
            .count();
        let listed = self.waiting.iter().all(|id| {
            self.requests
                .get(id)
                .is_some_and(|r| matches!(r.phase, Phase::Waiting { .. }))
        });
        if queued != self.waiting.len() || !listed {
            return Err(Violation::Queue);
        }
        let bounded = self.requests.len() <= MAX_INFLIGHT
            && self.waiting.len() <= MAX_WAITING
            && self.sessions.map.len() <= MAX_SESSIONS
            && self.sessions.order.len() == self.sessions.map.len()
            && self.blocked.len() <= MAX_PENALTIES
            && self.ejected.len() <= MAX_PENALTIES;
        if !bounded {
            return Err(Violation::Bounds);
        }
        Ok(())
    }

    pub fn status(&self, now: Millis) -> Status {
        let probe = Request {
            session: None,
            lane: Lane::Auto,
            budget: Tokens::new(0),
            models: Vec::new(),
            gpus: 0,
            phase: Phase::Waiting { since: now },
        };
        let plan = (0..3)
            .scan(probe, |probe, _| {
                let route = self.next_route(now, probe)?;
                probe.models.push(route.model.clone());
                Some(route)
            })
            .collect();
        Status {
            plan,
            local: self.beat.as_ref().map(|b| b.local.to_string()),
            books_at: self.beat.as_ref().map(|b| b.at),
            cards: self.cards,
            waiting: self.waiting.len(),
            inflight: self.requests.len(),
            ejected: self
                .ejected
                .iter()
                .filter(|(_, s)| now < s.until)
                .map(|(m, s)| (m.clone(), s.until))
                .collect(),
            blocked: self
                .blocked
                .iter()
                .filter(|(_, u)| now < **u)
                .map(|(s, u)| (s.clone(), *u))
                .collect(),
            cloud_off_until: (now < self.cloud_off_until).then_some(self.cloud_off_until),
            ledger: self.ledger,
            sessions: self.sessions.map.len(),
        }
    }

    pub fn holds(&self, id: RequestId) -> bool {
        self.requests.contains_key(&id)
    }

    pub fn committed_to(&self, id: RequestId) -> bool {
        self.requests
            .get(&id)
            .is_some_and(|r| matches!(r.phase, Phase::Streaming { .. }))
    }

    pub fn cards(&self) -> [Card; 2] {
        self.cards
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct Status {
    pub plan: Vec<Route>,
    pub local: Option<String>,
    pub books_at: Option<Millis>,
    pub cards: [Card; 2],
    pub waiting: usize,
    pub inflight: usize,
    pub ejected: Vec<(ModelId, Millis)>,
    pub blocked: Vec<(SellerId, Millis)>,
    pub cloud_off_until: Option<Millis>,
    pub ledger: Ledger,
    pub sessions: usize,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        book::{Market, Offer, Speeds},
        domain::Score,
    };

    const T0: Millis = Millis::new(1_000_000);

    fn offer(seller: &str, output: u64) -> Offer {
        serde_json::from_value(
            serde_json::json!({"provider_id":seller,"healthy":true,"available":true,
            "pricing_mode":"per_token","direct_input_per_1m":100_000,"direct_output_per_1m":500_000,
            "effective_input_per_1m":100,"effective_output_per_1m":output}),
        )
        .unwrap()
    }

    fn beat(models: &[(&str, f64)]) -> Heartbeat {
        let markets = models
            .iter()
            .map(|(m, s)| {
                Market::new(
                    ModelId::try_from(*m).unwrap(),
                    Score::try_from(*s).unwrap(),
                    T0,
                    &[offer("s1", 1_000), offer("s2", 2_000)],
                    &Speeds::new(),
                    T0,
                )
                .unwrap()
            })
            .collect();
        Heartbeat::new(T0, Score::try_from(24.0).unwrap(), markets)
    }

    fn arrive(id: u64, session: &str, lane: Lane) -> Input {
        Input::Arrive(Arrival {
            id: RequestId::new(id),
            session: SessionId::try_from(session).ok(),
            lane,
            context: Tokens::new(1_000),
            requested: Tokens::new(32_000),
        })
    }

    fn run(core: &mut Core, now: Millis, input: Input) -> Vec<Effect> {
        let mut out = Vec::new();
        core.step(now, input, &mut out);
        core.check().unwrap();
        out
    }

    fn target(effects: &[Effect]) -> Vec<String> {
        effects
            .iter()
            .map(|e| match e {
                Effect::Dispatch {
                    id,
                    dispatch:
                        Dispatch {
                            attempt: Attempt::Cloud(r),
                            ..
                        },
                } => format!("{}:{}", id.get(), r.model),
                Effect::Dispatch {
                    id,
                    dispatch:
                        Dispatch {
                            attempt: Attempt::Local(g),
                            ..
                        },
                } => format!("{}:{}", id.get(), g.name()),
                Effect::Reject { id, refusal } => format!("{}:{refusal:?}", id.get()),
                Effect::Overcharge { model, .. } => format!("over:{model}"),
            })
            .collect()
    }

    #[test]
    fn failover_walks_the_plan_then_the_gpus_and_never_repeats_a_model() {
        let mut c = Core::default();
        run(
            &mut c,
            T0,
            Input::Books(beat(&[("glm-5.4", 37.2), ("gpt-6.2-sol", 53.8)])),
        );
        assert_eq!(
            target(&run(&mut c, T0, arrive(1, "s", Lane::Auto))),
            ["1:gpt-6.2-sol"]
        );
        let fail = |cause| Input::Failed {
            id: RequestId::new(1),
            cause,
        };
        assert_eq!(
            target(&run(&mut c, T0, fail(Cause::Status(503)))),
            ["1:glm-5.4"]
        );
        assert_eq!(
            target(&run(&mut c, T0, fail(Cause::Timeout))),
            ["1:RTX 5090"]
        );
        assert_eq!(
            target(&run(&mut c, T0, fail(Cause::Connect))),
            ["1:RTX 3090"]
        );
        assert_eq!(
            target(&run(&mut c, T0, fail(Cause::Stream))),
            ["1:Exhausted"]
        );
        assert!(!c.holds(RequestId::new(1)));
        assert_eq!(
            target(&run(&mut c, T0, arrive(2, "s", Lane::Auto))),
            ["2:RTX 3090"],
            "both models ejected, 5090 down"
        );
    }

    #[test]
    fn a_committed_reply_is_never_replayed() {
        let mut c = Core::default();
        run(&mut c, T0, Input::Books(beat(&[("glm-5.4", 37.2)])));
        run(&mut c, T0, arrive(1, "s", Lane::Auto));
        assert!(!c.committed_to(RequestId::new(1)));
        run(
            &mut c,
            T0,
            Input::Committed {
                id: RequestId::new(1),
                seller: SellerId::try_from("s2").ok(),
            },
        );
        assert!(
            run(
                &mut c,
                T0,
                Input::Failed {
                    id: RequestId::new(1),
                    cause: Cause::Stream
                }
            )
            .is_empty()
        );
        assert!(c.committed_to(RequestId::new(1)));
        run(
            &mut c,
            T0,
            Input::Finished {
                id: RequestId::new(1),
                usage: None,
            },
        );
        let next = run(&mut c, T0, arrive(2, "s", Lane::Auto));
        let Effect::Dispatch {
            dispatch:
                Dispatch {
                    attempt: Attempt::Cloud(r),
                    ..
                },
            ..
        } = &next[0]
        else {
            panic!()
        };
        assert_eq!(
            r.sellers[0].id.as_str(),
            "s2",
            "session keeps its seller first"
        );
    }

    #[test]
    fn local_sessions_queue_behind_all_slots_and_keep_their_gpu() {
        let mut c = Core::default();
        let mut sent = Vec::new();
        for i in 0..10 {
            sent.extend(target(&run(
                &mut c,
                T0,
                arrive(i, &format!("s{i}"), Lane::Local),
            )));
        }
        assert_eq!(sent.len(), 8);
        assert_eq!(c.cards().map(|k| k.busy), [4, 4]);
        run(
            &mut c,
            T0,
            Input::Committed {
                id: RequestId::new(5),
                seller: None,
            },
        );
        let woke = run(
            &mut c,
            T0,
            Input::Finished {
                id: RequestId::new(5),
                usage: None,
            },
        );
        assert_eq!(target(&woke), ["8:RTX 3090"]);
        assert_eq!(
            target(&run(
                &mut c,
                T0,
                Input::Cancelled {
                    id: RequestId::new(8)
                }
            )),
            ["9:RTX 3090"]
        );
        assert!(
            run(
                &mut c,
                T0,
                Input::Cancelled {
                    id: RequestId::new(0)
                }
            )
            .is_empty()
        );
        run(
            &mut c,
            T0,
            Input::Finished {
                id: RequestId::new(9),
                usage: None,
            },
        );
        assert_eq!(
            target(&run(&mut c, T0, arrive(20, "s5", Lane::Local))),
            ["20:RTX 3090"]
        );
        let late = run(&mut c, T0.after(WAIT_LIMIT_MS), Input::Tick);
        assert!(late.is_empty());
    }

    #[test]
    fn waiters_time_out_and_the_queue_is_bounded() {
        let mut c = Core::default();
        for i in 0..8 {
            run(&mut c, T0, arrive(i, "x", Lane::Local));
        }
        let mut refused = 0;
        for i in 8..(8 + MAX_WAITING as u64 + 3) {
            refused += run(&mut c, T0, arrive(i, "x", Lane::Local)).len();
        }
        assert_eq!(refused, 3);
        let expired = run(&mut c, T0.after(WAIT_LIMIT_MS), Input::Tick);
        assert_eq!(expired.len(), MAX_WAITING);
        assert!(expired.iter().all(|e| matches!(
            e,
            Effect::Reject {
                refusal: Refusal::Waited,
                ..
            }
        )));
    }

    #[test]
    fn overcharges_block_the_seller_and_fine_the_model_until_expiry() {
        let mut c = Core::default();
        let kimi = ModelId::try_from("kimi-k3").unwrap();
        run(
            &mut c,
            T0,
            Input::Books(beat(&[("kimi-k3", 47.0), ("glm-5.4", 37.2)])),
        );
        run(&mut c, T0, arrive(1, "a", Lane::Auto));
        run(&mut c, T0, arrive(3, "b", Lane::Auto));
        run(
            &mut c,
            T0,
            Input::Committed {
                id: RequestId::new(1),
                seller: SellerId::try_from("s1").ok(),
            },
        );
        let usage = Usage {
            prompt: Tokens::new(1_000_000),
            completion: Tokens::new(1_000_000),
            charged: Some(Spend::new(150_102)),
        };
        let out = run(
            &mut c,
            T0,
            Input::Finished {
                id: RequestId::new(1),
                usage: Some(usage),
            },
        );
        assert_eq!(target(&out), ["over:kimi-k3"]);
        run(
            &mut c,
            T0,
            Input::Committed {
                id: RequestId::new(3),
                seller: SellerId::try_from("s2").ok(),
            },
        );
        assert!(
            c.is_ejected(&kimi, T0.after(EJECT_MAX_MS - 1)),
            "a later success must not clear a fine"
        );
        c.eject(T0, &kimi);
        assert!(c.is_ejected(&kimi, T0.after(EJECT_MAX_MS - 1)));
        let next = run(&mut c, T0, arrive(2, "a", Lane::Auto));
        let Effect::Dispatch {
            dispatch:
                Dispatch {
                    attempt: Attempt::Cloud(r),
                    ..
                },
            ..
        } = &next[0]
        else {
            panic!("expected a cloud dispatch, got {next:?}")
        };
        assert_eq!(r.model.as_str(), "glm-5.4");
        assert_eq!(r.ids().map(SellerId::as_str).collect::<Vec<_>>(), ["s2"]);
        let fine = Usage {
            charged: Some(Spend::new(150_101)),
            ..usage
        };
        run(
            &mut c,
            T0,
            Input::Committed {
                id: RequestId::new(2),
                seller: None,
            },
        );
        assert!(
            run(
                &mut c,
                T0,
                Input::Finished {
                    id: RequestId::new(2),
                    usage: Some(fine)
                }
            )
            .is_empty()
        );
        assert!(!c.is_ejected(&kimi, T0.after(EJECT_MAX_MS)));
    }

    #[test]
    fn context_payment_and_client_errors_are_handled_without_ejection() {
        let mut c = Core::default();
        let huge = Input::Arrive(Arrival {
            id: RequestId::new(1),
            session: None,
            lane: Lane::Auto,
            context: Tokens::new(WINDOW),
            requested: Tokens::new(1),
        });
        assert_eq!(target(&run(&mut c, T0, huge)), ["1:Context"]);
        run(
            &mut c,
            T0,
            Input::Books(beat(&[("glm-5.4", 37.2), ("gpt-6.2-sol", 53.8)])),
        );
        run(&mut c, T0, arrive(2, "s", Lane::Auto));
        let out = run(
            &mut c,
            T0,
            Input::Failed {
                id: RequestId::new(2),
                cause: Cause::Status(400),
            },
        );
        assert_eq!(target(&out), ["2:glm-5.4"]);
        let out = run(
            &mut c,
            T0,
            Input::Failed {
                id: RequestId::new(2),
                cause: Cause::Status(402),
            },
        );
        assert_eq!(target(&out), ["2:RTX 5090"]);
        assert_eq!(
            target(&run(&mut c, T0, arrive(3, "t", Lane::Auto))),
            ["3:RTX 5090"]
        );
        assert_eq!(
            target(&run(
                &mut c,
                T0.after(CLOUD_OFF_MS),
                arrive(4, "t", Lane::Auto)
            )),
            ["4:gpt-6.2-sol"]
        );
    }

    #[test]
    fn ejection_backs_off_and_resets_on_success() {
        let mut c = Core::default();
        let m = ModelId::try_from("glm-5.4").unwrap();
        c.eject(T0, &m);
        assert!(
            c.is_ejected(&m, T0.after(EJECT_BASE_MS - 1))
                && !c.is_ejected(&m, T0.after(EJECT_BASE_MS))
        );
        c.eject(T0, &m);
        assert!(c.is_ejected(&m, T0.after(2 * EJECT_BASE_MS - 1)));
        (0..30).for_each(|_| c.eject(T0, &m));
        assert!(!c.is_ejected(&m, T0.after(EJECT_MAX_MS)));
        c.eject(T0.after(3 * EJECT_MAX_MS), &m);
        assert!(!c.is_ejected(&m, T0.after(3 * EJECT_MAX_MS + EJECT_BASE_MS)));
        let n = ModelId::try_from("kimi-k3").unwrap();
        c.eject(T0, &n);
        let edge = T0.after(EJECT_BASE_MS + EJECT_MAX_MS);
        c.eject(edge, &n);
        assert!(
            c.is_ejected(&n, edge.after(2 * EJECT_BASE_MS - 1)),
            "a fault exactly at the reset horizon still escalates"
        );
    }

    #[test]
    fn penalty_tables_stay_bounded_without_losing_known_models() {
        let mut c = Core::default();
        let names: Vec<ModelId> = (0..MAX_PENALTIES)
            .map(|i| ModelId::try_from(format!("m{i}").as_str()).unwrap())
            .collect();
        for (i, m) in names.iter().enumerate() {
            c.eject(T0.after(i as i64), m);
        }
        let late = ModelId::try_from("late").unwrap();
        c.eject(T0, &late);
        assert!(!c.is_ejected(&late, T0));
        c.eject(T0, &names[0]);
        assert!(c.is_ejected(&names[0], T0.after(2 * EJECT_BASE_MS - 1)));
        c.fine(T0, &names[0]);
        assert!(
            c.is_ejected(&names[1], T0),
            "fining a listed model evicts nobody"
        );
        c.fine(T0, &late);
        assert!(c.is_ejected(&late, T0.after(EJECT_MAX_MS - 1)));
        assert!(!c.is_ejected(&names[1], T0), "the soonest fault makes room");
        c.check().unwrap();
        c.eject(T0.after(EJECT_MAX_MS - 1), &late);
        assert!(!c.is_ejected(&late, T0.after(EJECT_MAX_MS)));
        c.eject(T0.after(EJECT_MAX_MS), &late);
        assert!(
            c.is_ejected(&late, T0.after(EJECT_MAX_MS + EJECT_BASE_MS)),
            "a fault after the fine lapses escalates from it"
        );
    }

    #[test]
    fn an_uncommitted_reply_is_still_audited() {
        let mut c = Core::default();
        run(&mut c, T0, Input::Books(beat(&[("glm-5.4", 37.2)])));
        run(&mut c, T0, arrive(1, "s", Lane::Auto));
        let usage = Usage {
            prompt: Tokens::new(1_000_000),
            completion: Tokens::new(1_000_000),
            charged: Some(Spend::new(1_000_000)),
        };
        let out = run(
            &mut c,
            T0,
            Input::Finished {
                id: RequestId::new(1),
                usage: Some(usage),
            },
        );
        assert_eq!(target(&out), ["over:glm-5.4"]);
        assert_eq!(
            (c.ledger.spend, c.ledger.overcharges),
            (Spend::new(1_000_000), 1)
        );
    }

    #[test]
    fn a_failed_attempt_that_was_billed_is_audited_before_failover() {
        let mut c = Core::default();
        run(
            &mut c,
            T0,
            Input::Books(beat(&[("kimi-k3", 47.0), ("glm-5.4", 37.2)])),
        );
        run(&mut c, T0, arrive(1, "s", Lane::Auto));
        let usage = Usage {
            prompt: Tokens::new(1_000_000),
            completion: Tokens::new(1_000_000),
            charged: Some(Spend::new(1_000_000)),
        };
        let out = run(
            &mut c,
            T0,
            Input::Billed {
                id: RequestId::new(1),
                seller: SellerId::try_from("s1").ok(),
                usage,
            },
        );
        assert_eq!(target(&out), ["over:kimi-k3"]);
        let out = run(
            &mut c,
            T0,
            Input::Failed {
                id: RequestId::new(1),
                cause: Cause::Stream,
            },
        );
        assert_eq!(target(&out), ["1:glm-5.4"]);
        assert!(c.blocked.contains_key(&SellerId::try_from("s1").unwrap()));
        assert_eq!(
            (c.ledger.spend, c.ledger.overcharges),
            (Spend::new(1_000_000), 1)
        );
    }

    #[test]
    fn equal_scores_rank_by_the_speed_of_sellers_still_reachable() {
        let model = |name: &str, offers: &[Offer], speeds: &Speeds| {
            Market::new(
                ModelId::try_from(name).unwrap(),
                Score::try_from(40.0).unwrap(),
                T0,
                offers,
                speeds,
                T0,
            )
            .unwrap()
        };
        let speeds: Speeds = [
            (
                SellerId::try_from("fast").unwrap(),
                Tps::measured(600.0, 100).unwrap(),
            ),
            (
                SellerId::try_from("slow").unwrap(),
                Tps::measured(20.0, 100).unwrap(),
            ),
            (
                SellerId::try_from("mid").unwrap(),
                Tps::measured(300.0, 100).unwrap(),
            ),
        ]
        .into_iter()
        .collect();
        let a = model(
            "aaa",
            &[offer("fast", 1_000), offer("slow", 1_000)],
            &speeds,
        );
        let b = model("bbb", &[offer("mid", 1_000)], &speeds);
        let mut c = Core::default();
        run(
            &mut c,
            T0,
            Input::Books(Heartbeat::new(
                T0,
                Score::try_from(24.0).unwrap(),
                vec![a, b],
            )),
        );
        assert_eq!(
            target(&run(&mut c, T0, arrive(1, "x", Lane::Auto))),
            ["1:aaa"]
        );
        c.blocked
            .insert(SellerId::try_from("fast").unwrap(), T0.after(60_000));
        assert_eq!(
            target(&run(&mut c, T0, arrive(2, "y", Lane::Auto))),
            ["2:bbb"]
        );
    }

    #[test]
    fn small_overcharges_pass_and_a_relisted_seller_is_forgiven() {
        let mut c = Core::default();
        let glm = ModelId::try_from("glm-5.4").unwrap();
        let s1 = SellerId::try_from("s1").unwrap();
        run(&mut c, T0, Input::Books(beat(&[("glm-5.4", 37.2)])));
        let charge = |c: &mut Core, id: u64, charged: u64| {
            run(c, T0, arrive(id, "s", Lane::Auto));
            run(
                c,
                T0,
                Input::Committed {
                    id: RequestId::new(id),
                    seller: Some(SellerId::try_from("s1").unwrap()),
                },
            );
            run(
                c,
                T0,
                Input::Finished {
                    id: RequestId::new(id),
                    usage: Some(Usage {
                        prompt: Tokens::new(0),
                        completion: Tokens::new(1_000_000),
                        charged: Some(Spend::new(charged)),
                    }),
                },
            )
        };
        assert!(charge(&mut c, 1, 150_001).is_empty());
        assert_eq!(target(&charge(&mut c, 2, 150_002)), ["over:glm-5.4"]);
        assert!(c.blocked.contains_key(&s1) && c.is_ejected(&glm, T0));
        run(&mut c, T0, Input::Books(beat(&[("glm-5.4", 37.2)])));
        assert!(
            c.blocked.contains_key(&s1),
            "a book from before the overcharge must not forgive it"
        );
        let mut relisted = beat(&[("glm-5.4", 37.2)]);
        relisted.at = T0.after(1);
        run(&mut c, T0.after(1), Input::Books(relisted));
        assert!(!c.blocked.contains_key(&s1) && !c.is_ejected(&glm, T0.after(1)));
    }

    #[test]
    fn local_requests_wait_only_for_a_card_that_is_up() {
        let mut c = Core::default();
        let local = |i: u64| arrive(i, &format!("s{i}"), Lane::Local);
        let connect = |i: u64| Input::Failed {
            id: RequestId::new(i),
            cause: Cause::Connect,
        };
        assert_eq!(target(&run(&mut c, T0, local(1))), ["1:RTX 5090"]);
        assert_eq!(target(&run(&mut c, T0, connect(1))), ["1:RTX 3090"]);
        for i in 2..=4 {
            assert_eq!(
                target(&run(&mut c, T0, local(i))),
                [format!("{i}:RTX 3090")]
            );
        }
        assert!(run(&mut c, T0, local(5)).is_empty());
        assert_eq!(target(&run(&mut c, T0, connect(1))), ["1:Exhausted"]);
        assert_eq!(target(&run(&mut c, T0, local(6))), ["6:Exhausted"]);
        assert_eq!(c.waiting.len(), 1);
        assert_eq!(
            target(&run(&mut c, T0.after(GPU_DOWN_MS), Input::Tick)),
            ["5:RTX 5090"]
        );
    }

    #[test]
    fn status_lists_penalties_only_until_they_lapse() {
        let mut c = Core::default();
        c.eject(T0, &ModelId::try_from("glm-5.4").unwrap());
        c.blocked
            .insert(SellerId::try_from("s1").unwrap(), T0.after(BLOCK_MS));
        c.cloud_off_until = T0.after(CLOUD_OFF_MS);
        run(&mut c, T0.after(1), Input::Tick);
        let s = c.status(T0);
        assert_eq!(
            (s.ejected.len(), s.blocked.len(), s.cloud_off_until),
            (1, 1, Some(T0.after(CLOUD_OFF_MS)))
        );
        assert!(c.status(T0.after(EJECT_BASE_MS)).ejected.is_empty());
        assert!(c.status(T0.after(BLOCK_MS)).blocked.is_empty());
        assert_eq!(c.status(T0.after(CLOUD_OFF_MS)).cloud_off_until, None);
    }

    #[test]
    fn blocks_lapse_exactly_at_their_deadline() {
        let mut c = Core::default();
        run(&mut c, T0, Input::Books(beat(&[("glm-5.4", 37.2)])));
        c.blocked
            .insert(SellerId::try_from("s1").unwrap(), T0.after(1_000));
        let sellers = |c: &Core, at: Millis| -> Vec<String> {
            c.status(at).plan[0]
                .ids()
                .map(|s| s.as_str().to_owned())
                .collect()
        };
        assert_eq!(sellers(&c, T0.after(999)), ["s2"]);
        assert_eq!(sellers(&c, T0.after(1_000)), ["s1", "s2"]);
    }

    #[test]
    fn a_full_block_list_still_fines_the_model() {
        let mut c = Core::default();
        run(&mut c, T0, Input::Books(beat(&[("glm-5.4", 37.2)])));
        for i in 0..MAX_PENALTIES {
            let s = SellerId::try_from(format!("b{i}").as_str()).unwrap();
            c.blocked.insert(s, T0.after(BLOCK_MS));
        }
        run(&mut c, T0, arrive(1, "s", Lane::Auto));
        run(
            &mut c,
            T0,
            Input::Committed {
                id: RequestId::new(1),
                seller: SellerId::try_from("s1").ok(),
            },
        );
        let usage = Usage {
            prompt: Tokens::new(1),
            completion: Tokens::new(1),
            charged: Some(Spend::new(1_000_000)),
        };
        let out = run(
            &mut c,
            T0,
            Input::Finished {
                id: RequestId::new(1),
                usage: Some(usage),
            },
        );
        assert_eq!(target(&out), ["over:glm-5.4"]);
        assert!(!c.blocked.contains_key(&SellerId::try_from("s1").unwrap()));
        assert!(c.is_ejected(
            &ModelId::try_from("glm-5.4").unwrap(),
            T0.after(EJECT_MAX_MS - 1)
        ));
    }

    fn broken(corrupt: impl FnOnce(&mut Core)) -> Result<(), Violation> {
        let mut c = Core::default();
        run(&mut c, T0, Input::Books(beat(&[("glm-5.4", 37.2)])));
        for i in 0..9 {
            run(&mut c, T0, arrive(i, &format!("x{i}"), Lane::Local));
        }
        run(&mut c, T0, arrive(100, "c", Lane::Auto));
        run(
            &mut c,
            T0,
            Input::Committed {
                id: RequestId::new(100),
                seller: None,
            },
        );
        corrupt(&mut c);
        c.check()
    }

    #[test]
    fn check_reports_each_broken_invariant() {
        assert_eq!(broken(|_| ()), Ok(()));
        assert!(matches!(
            broken(|c| c.cards[0].busy -= 1),
            Err(Violation::Slots(..))
        ));
        assert_eq!(
            broken(|c| c.waiting.push_back(RequestId::new(100))),
            Err(Violation::Queue)
        );
        assert_eq!(
            broken(|c| c.waiting[0] = RequestId::new(0)),
            Err(Violation::Queue)
        );
        assert_eq!(
            broken(|c| {
                let s = c.requests[&RequestId::new(100)].clone();
                for i in 0..MAX_INFLIGHT as u64 {
                    c.requests.insert(RequestId::new(1_000 + i), s.clone());
                }
            }),
            Err(Violation::Bounds)
        );
        assert_eq!(
            broken(|c| {
                let w = c.requests[&RequestId::new(8)].clone();
                for i in 0..MAX_WAITING as u64 {
                    let id = RequestId::new(5_000 + i);
                    c.requests.insert(id, w.clone());
                    c.waiting.push_back(id);
                }
            }),
            Err(Violation::Bounds)
        );
        assert_eq!(
            broken(|c| {
                for i in 0..MAX_SESSIONS as u64 {
                    let s = SessionId::try_from(format!("extra{i}").as_str()).unwrap();
                    c.sessions.map.insert(s.clone(), Affinity::default());
                    c.sessions.order.insert(u64::MAX - i, s);
                }
            }),
            Err(Violation::Bounds)
        );
        assert_eq!(
            broken(|c| {
                c.sessions
                    .order
                    .insert(u64::MAX, SessionId::try_from("ghost").unwrap());
            }),
            Err(Violation::Bounds)
        );
        assert_eq!(
            broken(|c| {
                for i in 0..=MAX_PENALTIES {
                    let s = SellerId::try_from(format!("b{i}").as_str()).unwrap();
                    c.blocked.insert(s, T0);
                }
            }),
            Err(Violation::Bounds)
        );
        assert_eq!(
            broken(|c| {
                for i in 0..=MAX_PENALTIES {
                    let m = ModelId::try_from(format!("e{i}").as_str()).unwrap();
                    c.ejected.insert(m, Strike::default());
                }
            }),
            Err(Violation::Bounds)
        );
    }

    #[test]
    fn the_reply_budget_reserves_template_room() {
        let b = |used, req| reply_budget(Tokens::new(used), Tokens::new(req)).map(Tokens::get);
        assert_eq!(b(100_000, 128_000), Some(16_384));
        assert_eq!(b(120_000, 128_000), Some(6_976));
        assert_eq!(b(125_952, 0), Some(1));
        assert_eq!(b(125_953, 128_000), None);
        assert_eq!(b(u32::MAX, 1), None);
    }

    #[test]
    fn sessions_forget_the_least_recent_first() {
        let mut s = Sessions::default();
        let id = |i: usize| SessionId::try_from(format!("s{i}")).unwrap();
        (0..MAX_SESSIONS).for_each(|i| s.touch(&id(i), |a| a.gpu = Some(Gpu::Rtx3090)));
        s.touch(&id(0), |_| ());
        s.touch(&id(MAX_SESSIONS), |_| ());
        assert_eq!(s.map.len(), MAX_SESSIONS);
        assert!(s.get(Some(&id(0))).is_some() && s.get(Some(&id(1))).is_none());
    }
}
