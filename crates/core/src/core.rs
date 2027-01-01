pub mod pacing;
mod queue;
use crate::{
    book::{Heartbeat, Market, Route, TTL_MS},
    domain::{CAP, Gpu, Millis, ModelId, RequestId, SellerId, SessionId, Spend, Tokens},
};
use queue::{Age, CLOUD, Class, Queue};
use serde::Serialize;
use std::{
    collections::{BTreeMap, VecDeque},
    hash::{BuildHasherDefault, DefaultHasher},
    sync::Arc,
};

type Hasher = BuildHasherDefault<DefaultHasher>;

pub const MAX_WAITING: usize = 10_000;
pub const MAX_CLOUD: usize = 500;
/// Hard upper bound a runtime benchmark cap may never exceed.
pub const MAX_CLOUD_CEILING: usize = 10_000;
pub const MAX_INFLIGHT: usize = MAX_WAITING + MAX_CLOUD + Gpu::TOTAL_SLOTS;
pub const MAX_SESSIONS: usize = MAX_INFLIGHT;
pub const MAX_TRIED: usize = 16;
const MAX_THROTTLE_RETRIES: u8 = 5;
pub const MAX_PENALTIES: usize = 1_024;
pub const WAIT_LIMIT_MS: i64 = 600_000;
const RECENT_FAILURES: usize = 8;
pub const EJECT_MAX_MS: i64 = 600_000;
pub const GPU_DOWN_MS: i64 = 30_000;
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
    Pinned(Gpu),
}

#[derive(Debug, Clone)]
pub struct Arrival {
    pub id: RequestId,
    pub root: Option<SessionId>,
    pub session: Option<SessionId>,
    pub lane: Lane,
    /// The only model that may answer. Nothing else is ever substituted.
    pub only: Option<ModelId>,
    pub context: Tokens,
    pub requested: Tokens,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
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
    SessionEnded(SessionId),
    Arrive(Arrival),
    Failed {
        id: RequestId,
        cause: Cause,
        seller: Option<SellerId>,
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
pub enum Attempt {
    Cloud(Arc<Route>),
    Local(Gpu),
}

// Queue scans only need the destination. Materialize seller-specific routes
// and take a shared reference only when actually dispatching.
enum Choice<'a> {
    Local(Gpu),
    Cloud(&'a Arc<Route>, Option<(&'a Market, &'a SellerId)>),
}

impl Choice<'_> {
    fn dispatch(self) -> Attempt {
        match self {
            Self::Local(g) => Attempt::Local(g),
            Self::Cloud(route, preferred) => Attempt::Cloud(
                preferred
                    .and_then(|(market, seller)| market.route(Some(seller)))
                    .map_or_else(|| Arc::clone(route), Arc::new),
            ),
        }
    }
}

// Field-based mirrors of `Core::{usable, available, cloud_choice}` and the
// helpers they use. `wake`'s sweep borrows `waiting` mutably while choosing,
// so the choice closure cannot borrow `&self`; these take the disjoint field
// borrows instead. They must stay in lockstep with the `&self` versions.
fn usable_fields(cards: &[Card; 2], no_local: bool, now: Millis, req: &Request, g: Gpu) -> bool {
    !no_local
        && req.only.is_none()
        && !matches!(req.lane, Lane::Pinned(pin) if pin != g)
        && req.gpus & g.bit() == 0
        && cards[g.index()].down_until <= now
}

fn available_fields(cards: &[Card; 2], no_local: bool, now: Millis, req: &Request, g: Gpu) -> bool {
    cards[g.index()].busy < g.slots() && usable_fields(cards, no_local, now, req, g)
}

fn is_ejected_fields(ejected: &BTreeMap<ModelId, Millis>, model: &ModelId, now: Millis) -> bool {
    ejected.get(model).is_some_and(|&until| now < until)
}

fn routes_fields<'a>(
    now: Millis,
    beat: &'a Option<Heartbeat>,
    supply: &'a BTreeMap<ModelId, Supply>,
) -> impl Iterator<Item = (&'a Market, &'a Arc<Route>)> + 'a {
    beat.iter()
        .flat_map(move |b| b.routes(now))
        .filter_map(move |(m, route)| match supply.get(&m.model) {
            Some(supply) => supply.alternative.as_ref().map(|(m, r)| (m, r)),
            None => Some((m, route)),
        })
}

fn retry_fields<'a>(
    now: Millis,
    req: &'a Request,
    ejected: &'a BTreeMap<ModelId, Millis>,
    beat: &'a Option<Heartbeat>,
    supply: &'a BTreeMap<ModelId, Supply>,
) -> Option<Choice<'a>> {
    let previous = req.retry_after.as_ref()?;
    let model = req.models.last()?;
    if is_ejected_fields(ejected, model, now) {
        return None;
    }
    let (market, route) = routes_fields(now, beat, supply).find(|(m, _)| m.model == *model)?;
    let preferred = market
        .sellers
        .iter()
        .find(|s| s.id != *previous)
        .filter(|s| route.ids().next() != Some(&s.id))
        .map(|s| (market, &s.id));
    Some(Choice::Cloud(route, preferred))
}

fn next_route_fields<'a>(
    now: Millis,
    req: &Request,
    ejected: &BTreeMap<ModelId, Millis>,
    beat: &'a Option<Heartbeat>,
    supply: &'a BTreeMap<ModelId, Supply>,
) -> Option<&'a Arc<Route>> {
    routes_fields(now, beat, supply)
        .find(|(m, _)| {
            req.accepts(&m.model)
                && !req.models.contains(&m.model)
                && !is_ejected_fields(ejected, &m.model, now)
        })
        .map(|(_, route)| route)
}

fn cloud_choice_fields<'a>(
    now: Millis,
    req: &'a Request,
    sessions: &'a Sessions,
    ejected: &'a BTreeMap<ModelId, Millis>,
    beat: &'a Option<Heartbeat>,
    supply: &'a BTreeMap<ModelId, Supply>,
) -> Option<Choice<'a>> {
    if !Core::cloud_allowed(req) {
        return None;
    }
    if let Some(retry) = retry_fields(now, req, ejected, beat, supply) {
        return Some(retry);
    }
    let cached = req.session.as_ref().and_then(|id| sessions.0.peek(id));
    if let Some((model, seller)) = cached.and_then(|a| a.cloud.as_ref())
        && req.accepts(model)
        && !req.models.contains(model)
        && !is_ejected_fields(ejected, model, now)
        && let Some((market, route)) =
            routes_fields(now, beat, supply).find(|(m, _)| m.model == *model)
    {
        let preferred = seller.as_ref().filter(|s| route.ids().next() != Some(*s));
        return Some(Choice::Cloud(route, preferred.map(|s| (market, s))));
    }
    next_route_fields(now, req, ejected, beat, supply).map(|route| Choice::Cloud(route, None))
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
        ready: bool,
    },
    Granted {
        since: Millis,
        route: Arc<Route>,
    },
    Trying(Attempt),
    Streaming {
        attempt: Attempt,
        seller: Option<SellerId>,
    },
}

impl Phase {
    fn eligible(&self, now: Millis) -> Option<Millis> {
        match *self {
            Self::Waiting { since, ready: true } if now.since(since) < WAIT_LIMIT_MS => Some(since),
            _ => None,
        }
    }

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
    root: Option<SessionId>,
    session: Option<SessionId>,
    lane: Lane,
    only: Option<ModelId>,
    budget: Tokens,
    models: Vec<ModelId>,
    throttles: u8,
    retry_after: Option<SellerId>,
    gpus: u8,
    phase: Phase,
}

impl Request {
    fn accepts(&self, model: &ModelId) -> bool {
        self.only.as_ref().is_none_or(|only| only == model)
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct Card {
    pub busy: u8,
    pub down_until: Millis,
}

#[derive(Debug, Clone, Default)]
struct Affinity {
    cloud: Option<(ModelId, Option<SellerId>)>,
    // A temporary local answer must not displace a session's cloud cache.
    fallback_gpu: Option<Gpu>,
}

#[derive(Debug)]
struct Sessions(hashlink::LruCache<SessionId, Affinity, Hasher>);

impl Default for Sessions {
    fn default() -> Self {
        Self(hashlink::LruCache::with_hasher(
            MAX_SESSIONS,
            Hasher::default(),
        ))
    }
}

impl Sessions {
    fn touch(&mut self, id: SessionId, change: impl FnOnce(&mut Affinity)) {
        if let Some(a) = self.0.get_mut(&id) {
            change(a);
        } else {
            let mut a = Affinity::default();
            change(&mut a);
            self.0.insert(id, a);
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct CloudFault {
    pub at: Millis,
    pub model: ModelId,
    pub cause: Cause,
    pub seller: Option<SellerId>,
    pub first_choice: Option<SellerId>,
}

#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct Ledger {
    pub arrived: u64,
    pub cloud: u64,
    pub local: u64,
    pub failovers: u64,
    pub rejected: u64,
    pub overcharges: u64,
    pub supply_cooldowns: u64,
    pub spend: Spend,
}

#[derive(Debug, Default)]
struct Supply {
    blocked: BTreeMap<SellerId, Millis>,
    alternative: Option<(Market, Arc<Route>)>,
}

impl Supply {
    fn refresh(&mut self, market: Option<&Market>) {
        self.alternative = market.and_then(|market| {
            let mut eligible = market.clone();
            eligible
                .sellers
                .retain(|s| !self.blocked.contains_key(&s.id));
            let route = eligible.route(None)?;
            Some((eligible, Arc::new(route)))
        });
    }
}

#[derive(Debug, Default)]
pub struct Core {
    // `None` restores the production `MAX_CLOUD` ceiling; a benchmark app may
    // opt into a different runtime cap within `MAX_CLOUD_CEILING`.
    cloud_cap: Option<usize>,
    no_local: bool,
    gated: bool,
    beat: Option<Heartbeat>,
    ejected: BTreeMap<ModelId, Millis>,
    supply: BTreeMap<ModelId, Supply>,
    recovery: Recovery,
    recent_failures: VecDeque<CloudFault>,
    cards: [Card; 2],
    waiting: Queue,
    pending: Option<RequestId>,
    paused_until: Millis,
    cloud_busy: usize,
    requests: BTreeMap<RequestId, Request>,
    sessions: Sessions,
    ledger: Ledger,
    // Sans-IO timer: no later than the next moment a Tick changes anything.
    // It may run early, never late. Exact again after every Tick.
    alarm: Option<Millis>,
    ticked: Millis,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Violation {
    #[error("{0} holds {1} slots but {2} requests use it")]
    Slots(&'static str, u8, usize),
    #[error("waiting queue disagrees with request phases")]
    Queue,
    #[error("bounds exceeded")]
    Bounds,
    #[error("alarm {0:?} is later than a pending deadline {1:?}")]
    Alarm(Option<Millis>, Millis),
}

#[derive(Debug, Default)]
enum Recovery {
    #[default]
    Normal,
    Probe,
    Pending(RequestId, Millis),
}

enum Admission {
    Dispatch(Attempt),
    Wait,
    Refuse(Refusal),
}

enum CloudFailure {
    LocalOnly,
    Throttled,
    SkipModel,
    Retry,
}

fn cloud_failure(cause: Cause) -> CloudFailure {
    match cause {
        Cause::Status(401..=403) => CloudFailure::LocalOnly,
        Cause::Status(429) => CloudFailure::Throttled,
        Cause::Status(408 | 500..=599) | Cause::Connect | Cause::Timeout | Cause::Stream => {
            CloudFailure::Retry
        }
        Cause::Status(_) => CloudFailure::SkipModel,
    }
}

impl Core {
    pub fn cloud_only() -> Self {
        Self {
            no_local: true,
            ..Self::default()
        }
    }

    pub fn paced(no_local: bool) -> Self {
        Self {
            no_local,
            gated: true,
            ..Self::default()
        }
    }

    /// Overrides the cloud concurrency ceiling at runtime; production callers
    /// keep the default `MAX_CLOUD`. The cap is clamped to
    /// `1..=MAX_CLOUD_CEILING`.
    pub fn with_cloud_cap(mut self, cap: usize) -> Self {
        self.cloud_cap = Some(cap.clamp(1, MAX_CLOUD_CEILING));
        self
    }

    fn cloud_cap(&self) -> usize {
        self.cloud_cap.unwrap_or(MAX_CLOUD)
    }

    pub fn needs_permit(&self) -> bool {
        self.gated
            && self.pending.is_none()
            && self.waiting.len() != 0
            && self.cloud_busy < self.cloud_cap()
    }

    pub fn pause_cloud(&mut self, now: Millis, delay_ms: i64, out: &mut Vec<Effect>) {
        self.paused_until = now.after(delay_ms);
        self.arm(self.paused_until);
        self.wake(now, out);
    }

    pub fn pause_supply(
        &mut self,
        now: Millis,
        route: &Route,
        seller: Option<&SellerId>,
        retry_ms: u64,
        out: &mut Vec<Effect>,
    ) {
        let until = now.after(retry_ms.clamp(1_000, pacing::MAX_PAUSE_MS) as i64);
        // Either a seller block or the global pause ends here.
        self.arm(until);
        if matches!(self.recovery, Recovery::Normal) {
            self.recovery = Recovery::Probe;
        }
        let model = &route.model;
        if self.supply.len() >= MAX_PENALTIES && !self.supply.contains_key(model) {
            self.paused_until = self.paused_until.max(until);
        } else {
            let supply = self.supply.entry(model.clone()).or_default();
            let named = seller.filter(|id| route.serves(id));
            let mut changed = false;
            for id in route.ids().filter(|id| named.is_none_or(|s| s == *id)) {
                if let Some(end) = supply.blocked.get_mut(id) {
                    *end = (*end).max(until);
                } else if supply.blocked.len() < MAX_PENALTIES {
                    supply.blocked.insert(id.clone(), until);
                    changed = true;
                } else {
                    self.paused_until = self.paused_until.max(until);
                }
            }
            if changed {
                self.ledger.supply_cooldowns = self.ledger.supply_cooldowns.saturating_add(1);
                supply.refresh(
                    self.beat
                        .as_ref()
                        .and_then(|b| b.markets().iter().find(|m| m.model == *model)),
                );
            }
        }
        self.wake(now, out);
    }

    fn routes(&self, now: Millis) -> impl Iterator<Item = (&Market, &Arc<Route>)> {
        self.beat
            .iter()
            .flat_map(move |b| b.routes(now))
            .filter_map(move |(m, route)| match self.supply.get(&m.model) {
                Some(supply) => supply.alternative.as_ref().map(|(m, r)| (m, r)),
                None => Some((m, route)),
            })
    }

    fn cloud_candidate(&self, now: Millis, id: RequestId) -> Option<(Millis, Choice<'_>)> {
        if now < self.paused_until {
            return None;
        }
        let req = self.requests.get(&id)?;
        let since = req.phase.eligible(now)?;
        Some((since, self.cloud_choice(now, req)?))
    }

    fn ready_to_grant(&self, now: Millis) -> bool {
        self.needs_permit()
            && !matches!(self.recovery, Recovery::Pending(id, until)
            if now < until && self.requests.get(&id).is_some_and(|r| matches!(r.phase, Phase::Trying(Attempt::Cloud(_)))))
    }

    pub fn can_grant_cloud(&self, now: Millis) -> bool {
        self.ready_to_grant(now)
            && self
                .waiting
                .select(CLOUD, |id| self.cloud_candidate(now, id))
                .is_some()
    }

    pub fn grant_cloud(&mut self, now: Millis, out: &mut Vec<Effect>) -> bool {
        if !self.ready_to_grant(now) {
            return false;
        }
        let Some((id, _, (since, choice))) = self
            .waiting
            .select(CLOUD, |id| self.cloud_candidate(now, id))
        else {
            return false;
        };
        let Attempt::Cloud(route) = choice.dispatch() else {
            return false;
        };
        let Some(req) = self.requests.get_mut(&id) else {
            return false;
        };
        self.pending = Some(id);
        req.phase = Phase::Granted {
            since,
            route: Arc::clone(&route),
        };
        self.cloud_busy += 1;
        let dispatch = Dispatch {
            attempt: Attempt::Cloud(route),
            max_tokens: req.budget,
        };
        out.push(Effect::Dispatch { id, dispatch });
        true
    }

    pub fn start_cloud(&mut self, now: Millis, id: RequestId) -> bool {
        let Some(req) = self.requests.get(&id) else {
            return false;
        };
        let Phase::Granted { since, route } = &req.phase else {
            return false;
        };
        if now.since(*since) >= WAIT_LIMIT_MS || now < self.paused_until {
            return false;
        }
        let Some(Choice::Cloud(current, preferred)) = self.cloud_choice(now, req) else {
            return false;
        };
        if !Arc::ptr_eq(route, current) || preferred.is_some() {
            let Attempt::Cloud(updated) = Choice::Cloud(current, preferred).dispatch() else {
                return false;
            };
            if updated != *route {
                return false;
            }
        }
        let attempt = Attempt::Cloud(Arc::clone(route));
        let Some(req) = self.requests.get_mut(&id) else {
            return false;
        };
        self.waiting.start(&req.root, id);
        self.pending = None;
        req.phase = Phase::Trying(attempt);
        if !matches!(self.recovery, Recovery::Normal) {
            let until = now.after(2_000);
            self.recovery = Recovery::Pending(id, until);
            self.arm(until);
        }
        self.ledger.cloud = self.ledger.cloud.saturating_add(1);
        true
    }

    pub fn revoke_cloud(&mut self, now: Millis, id: RequestId, out: &mut Vec<Effect>) {
        let Some(req) = self.requests.get_mut(&id) else {
            return;
        };
        let Phase::Granted { since, .. } = req.phase else {
            return;
        };
        self.cloud_busy -= 1;
        self.pending = None;
        req.phase = Phase::Waiting { since, ready: true };
        let expired = now.since(since) >= WAIT_LIMIT_MS;
        if expired
            || self
                .requests
                .get(&id)
                .is_some_and(|r| !self.could_wait(now, r))
        {
            if let Some(removed) = self.requests.remove(&id) {
                self.waiting.cancel(&removed.root, id);
            }
            self.refuse(
                id,
                if expired {
                    Refusal::Waited
                } else {
                    Refusal::Exhausted
                },
                out,
            );
        } else {
            // A tick during the grant saw no wait deadline for it.
            self.arm(since.after(WAIT_LIMIT_MS));
        }
        self.wake(now, out);
    }

    pub fn retry_ready(&mut self, now: Millis, id: RequestId, out: &mut Vec<Effect>) {
        let Some(Phase::Waiting { ready, .. }) = self.requests.get_mut(&id).map(|r| &mut r.phase)
        else {
            return;
        };
        if !*ready {
            *ready = true;
            self.wake(now, out);
        }
    }

    /// Return the previous market snapshot so the caller can release it outside its lock.
    pub fn replace_books(
        &mut self,
        now: Millis,
        beat: Heartbeat,
        out: &mut Vec<Effect>,
    ) -> Option<Heartbeat> {
        self.forgive(&beat);
        for (model, supply) in &mut self.supply {
            supply.refresh(beat.markets().iter().find(|m| m.model == *model));
        }
        // A route disappears when its book goes stale.
        for market in beat.markets() {
            self.arm(market.book.after(TTL_MS));
        }
        let previous = self.beat.replace(beat);
        self.wake(now, out);
        previous
    }

    /// Deterministic reducer: the shell supplies time and events and executes the
    /// emitted effects. Reuse owned state and output storage, never copy the book.
    pub fn step(&mut self, now: Millis, input: Input, out: &mut Vec<Effect>) {
        match input {
            Input::Books(beat) => drop(self.replace_books(now, beat, out)),
            Input::SessionEnded(session) => {
                self.sessions.0.remove(&session);
                for req in self
                    .requests
                    .values_mut()
                    .filter(|r| r.session.as_ref() == Some(&session))
                {
                    req.session = None;
                }
            }
            Input::Arrive(a) => self.arrive(now, a, out),
            Input::Failed { id, cause, seller } => {
                self.failed(now, id, cause, seller, false, out);
            }
            Input::Billed { id, seller, usage } => self.billed(id, seller, usage, out),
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
                    root: a.root,
                    session: a.session,
                    lane: a.lane,
                    only: a.only,
                    budget,
                    models: Vec::new(),
                    throttles: 0,
                    retry_after: None,
                    gpus: 0,
                    phase: Phase::Waiting {
                        since: now,
                        ready: true,
                    },
                };
                self.requests.insert(a.id, request);
                self.advance(now, a.id, out);
            }
        }
    }

    fn refuse(&mut self, id: RequestId, refusal: Refusal, out: &mut Vec<Effect>) {
        self.ledger.rejected = self.ledger.rejected.saturating_add(1);
        out.push(Effect::Reject { id, refusal });
    }

    fn cloud_allowed(req: &Request) -> bool {
        req.lane == Lane::Auto && req.models.len() + usize::from(req.throttles) < MAX_TRIED
    }

    fn cloud_choice<'a>(&'a self, now: Millis, req: &'a Request) -> Option<Choice<'a>> {
        if !Self::cloud_allowed(req) {
            return None;
        }
        if let Some(retry) = self.retry(now, req) {
            return Some(retry);
        }
        let cached = req.session.as_ref().and_then(|id| self.sessions.0.peek(id));
        if let Some((model, seller)) = cached.and_then(|a| a.cloud.as_ref())
            && req.accepts(model)
            && !req.models.contains(model)
            && !self.is_ejected(model, now)
            && let Some((market, route)) = self.routes(now).find(|(m, _)| m.model == *model)
        {
            let preferred = seller.as_ref().filter(|s| route.ids().next() != Some(*s));
            return Some(Choice::Cloud(route, preferred.map(|s| (market, s))));
        }
        self.next_route(now, req)
            .map(|route| Choice::Cloud(route, None))
    }

    fn next_attempt<'a>(&'a self, now: Millis, req: &'a Request) -> Option<Choice<'a>> {
        if let Lane::Pinned(gpu) = req.lane {
            return self.available(now, req, gpu).then_some(Choice::Local(gpu));
        }
        if now >= self.paused_until
            && self.cloud_busy < self.cloud_cap()
            && let Some(choice) = self.cloud_choice(now, req)
        {
            return (!self.gated).then_some(choice);
        }
        let cached = req.session.as_ref().and_then(|id| self.sessions.0.peek(id));
        // Unlike an explicit pin, a warm fallback must not idle the other card.
        if let Some(g) = cached.and_then(|a| a.fallback_gpu)
            && self.available(now, req, g)
        {
            return Some(Choice::Local(g));
        }
        Gpu::ALL
            .into_iter()
            .find(|&g| self.available(now, req, g))
            .map(Choice::Local)
    }

    // A failed attempt changes preference for this request only. Rebuild from
    // the current book so a new price or an overcharge can veto the retry.
    fn retry<'a>(&'a self, now: Millis, req: &Request) -> Option<Choice<'a>> {
        let previous = req.retry_after.as_ref()?;
        let model = req.models.last()?;
        if self.is_ejected(model, now) {
            return None;
        }
        let (market, route) = self.routes(now).find(|(m, _)| m.model == *model)?;
        let preferred = market
            .sellers
            .iter()
            .find(|s| s.id != *previous)
            .filter(|s| route.ids().next() != Some(&s.id))
            .map(|s| (market, &s.id));
        Some(Choice::Cloud(route, preferred))
    }

    fn admission(&self, now: Millis, req: &Request) -> Admission {
        if let Some(choice) = self.next_attempt(now, req) {
            Admission::Dispatch(choice.dispatch())
        } else if !self.could_wait(now, req) {
            Admission::Refuse(Refusal::Exhausted)
        } else if self.waiting.len() >= MAX_WAITING {
            Admission::Refuse(Refusal::Busy)
        } else {
            Admission::Wait
        }
    }

    fn advance(&mut self, now: Millis, id: RequestId, out: &mut Vec<Effect>) {
        let Some(req) = self.requests.get(&id) else {
            return;
        };
        match self.admission(now, req) {
            Admission::Dispatch(attempt) => self.launch(id, attempt, out),
            Admission::Wait => {
                let Phase::Waiting { since, .. } = req.phase else {
                    return;
                };
                self.waiting.push(&req.root, Self::class(req), id);
                self.arm(since.after(WAIT_LIMIT_MS));
            }
            Admission::Refuse(reason) => {
                self.requests.remove(&id);
                self.refuse(id, reason, out);
            }
        }
    }

    fn launch(&mut self, id: RequestId, attempt: Attempt, out: &mut Vec<Effect>) {
        let Some(req) = self.requests.get_mut(&id) else {
            return;
        };
        match &attempt {
            Attempt::Cloud(_) => {
                self.cloud_busy += 1;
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

    fn next_route(&self, now: Millis, req: &Request) -> Option<&Arc<Route>> {
        self.routes(now)
            .find(|(m, _)| {
                req.accepts(&m.model)
                    && !req.models.contains(&m.model)
                    && !self.is_ejected(&m.model, now)
            })
            .map(|(_, route)| route)
    }

    fn is_ejected(&self, model: &ModelId, now: Millis) -> bool {
        self.ejected.get(model).is_some_and(|&until| now < until)
    }

    fn usable(&self, now: Millis, req: &Request, g: Gpu) -> bool {
        !self.no_local
            && req.only.is_none()
            && !matches!(req.lane, Lane::Pinned(pin) if pin != g)
            && req.gpus & g.bit() == 0
            && self.cards[g.index()].down_until <= now
    }

    fn available(&self, now: Millis, req: &Request, g: Gpu) -> bool {
        self.cards[g.index()].busy < g.slots() && self.usable(now, req, g)
    }

    fn could_wait(&self, now: Millis, req: &Request) -> bool {
        Gpu::ALL.into_iter().any(|g| self.usable(now, req, g))
            || ((self.gated || self.cloud_busy == self.cloud_cap() || !self.supply.is_empty())
                && Self::cloud_allowed(req)
                && self.beat.as_ref().is_some_and(|b| {
                    b.routes(now).any(|(m, _)| {
                        req.accepts(&m.model)
                            && !self.is_ejected(&m.model, now)
                            && (!req.models.contains(&m.model)
                                || (req.retry_after.is_some()
                                    && req.models.last() == Some(&m.model)))
                    })
                }))
    }

    fn release(&mut self, gpu: Option<Gpu>) {
        if let Some(g) = gpu {
            self.cards[g.index()].busy -= 1;
        } else {
            self.cloud_busy -= 1;
        }
    }

    // Static while waiting: lane, tried models and tried cards only change
    // on a failed attempt, which leaves the queue first.
    fn class(req: &Request) -> Class {
        let cloud = if Self::cloud_allowed(req) { CLOUD } else { 0 };
        Gpu::ALL
            .into_iter()
            .filter(|&g| {
                !matches!(req.lane, Lane::Pinned(pin) if pin != g) && req.gpus & g.bit() == 0
            })
            .fold(cloud, |c, g| c | g.bit() << 1)
    }

    fn wake(&mut self, now: Millis, out: &mut Vec<Effect>) {
        if self.waiting.len() == 0 {
            return;
        }
        // A gated cloud start needs a permit, so only `grant_cloud` makes one.
        let cloud = !self.gated
            && now >= self.paused_until
            && self
                .routes(now)
                .any(|(m, _)| !self.is_ejected(&m.model, now));
        self.waiting.begin_sweep();
        // Capacity snapshot: card busy counts and cloud permits only change
        // through `launch`/`release` during this loop, so derive per-GPU and
        // cloud availability once and decrement locally instead of re-scanning
        // every card inside the per-request closure.
        // Free permits and free slots as counters, not booleans: a card stays
        // open until its slots fill and cloud stays open until its cap fills,
        // matching the `busy < limit` wake conditions.
        let mut cloud_open = if cloud {
            self.cloud_cap() - self.cloud_busy
        } else {
            0
        };
        let mut card_open = [0u8; Gpu::ALL.len()];
        if !self.no_local {
            for (g, open) in Gpu::ALL.into_iter().zip(card_open.iter_mut()) {
                let c = &self.cards[g.index()];
                *open = if c.busy < g.slots() && c.down_until <= now {
                    g.slots() - c.busy
                } else {
                    0
                };
            }
        }
        let mut dead_roots = 0usize;
        while cloud_open > 0 || card_open.iter().any(|&o| o > 0) {
            let free = card_open.iter().enumerate().fold(
                if cloud_open > 0 { CLOUD } else { 0 },
                |mask, (i, &open)| mask | (u8::from(open > 0) << (i + 1)),
            );
            // Split the borrow: `waiting` goes out mutably while the choice
            // closure reads the other fields through the field-based helpers.
            let Self {
                waiting,
                requests,
                sessions,
                cards,
                paused_until,
                cloud_busy,
                gated,
                no_local,
                beat,
                supply,
                ejected,
                cloud_cap: cap,
                ..
            } = self;
            let (found, dead) = waiting.sweep_select(dead_roots, free, |id| {
                let req = requests.get(&id)?;
                req.phase.eligible(now)?;
                match &req.lane {
                    Lane::Pinned(g) => (card_open[g.index()] > 0
                        && available_fields(cards, *no_local, now, req, *g))
                    .then_some(Attempt::Local(*g)),
                    _ => {
                        // Mirrors `next_attempt`'s cloud branch exactly: if a
                        // cloud route exists under the capacity conditions,
                        // gated mode waits for a permit (None) and open mode
                        // dispatches it; with no route, both fall through to
                        // the local scan.
                        if now >= *paused_until
                            && *cloud_busy < cap.unwrap_or(MAX_CLOUD)
                            && let Some(choice) =
                                cloud_choice_fields(now, req, sessions, ejected, beat, supply)
                        {
                            return if *gated {
                                None
                            } else {
                                Some(choice.dispatch())
                            };
                        }
                        let cached = req.session.as_ref().and_then(|id| sessions.0.peek(id));
                        if let Some(g) = cached.and_then(|a| a.fallback_gpu)
                            && card_open[g.index()] > 0
                            && usable_fields(cards, *no_local, now, req, g)
                        {
                            return Some(Attempt::Local(g));
                        }
                        Gpu::ALL
                            .into_iter()
                            .find(|&g| {
                                card_open[g.index()] > 0
                                    && usable_fields(cards, *no_local, now, req, g)
                            })
                            .map(Attempt::Local)
                    }
                }
            });
            dead_roots = dead;
            let Some((id, index, attempt)) = found else {
                break;
            };
            match attempt {
                Attempt::Local(g) => card_open[g.index()] -= 1,
                Attempt::Cloud(_) => cloud_open -= 1,
            }
            let root = self.requests[&id].root.clone();
            self.waiting.sweep_grant(&root, index);
            self.launch(id, attempt, out);
        }
    }

    fn arm(&mut self, at: Millis) {
        self.alarm = Some(self.alarm.map_or(at, |a| a.min(at)));
    }

    /// The next time a Tick can change anything. The shell sleeps until then.
    pub fn alarm(&self) -> Option<Millis> {
        self.alarm
    }

    // Every moment after which a tick could act. Past ones are inert.
    fn deadlines(&self) -> impl Iterator<Item = Millis> + '_ {
        let waits = self.waiting.lanes().filter_map(|mut lane| {
            lane.find_map(|id| match self.requests.get(id)?.phase {
                Phase::Waiting { since, .. } => Some(since.after(WAIT_LIMIT_MS)),
                _ => None,
            })
        });
        let cards = self.cards.iter().map(|c| c.down_until);
        let bans = self.ejected.values().copied();
        let blocks = self
            .supply
            .values()
            .flat_map(|s| s.blocked.values().copied());
        let stale = self
            .beat
            .iter()
            .flat_map(|b| b.markets())
            .map(|m| m.book.after(TTL_MS));
        // Permits stop waiting on an unproven start when this passes.
        let probe = match self.recovery {
            Recovery::Pending(_, until) => Some(until),
            _ => None,
        };
        waits
            .chain(cards)
            .chain(bans)
            .chain(blocks)
            .chain(stale)
            .chain(probe)
            .chain([self.paused_until])
    }

    pub fn defer_failure(
        &mut self,
        now: Millis,
        id: RequestId,
        cause: Cause,
        seller: Option<SellerId>,
        out: &mut Vec<Effect>,
    ) -> bool {
        self.failed(now, id, cause, seller, true, out)
    }

    fn failed(
        &mut self,
        now: Millis,
        id: RequestId,
        cause: Cause,
        seller: Option<SellerId>,
        defer: bool,
        out: &mut Vec<Effect>,
    ) -> bool {
        let Some(req) = self
            .requests
            .get_mut(&id)
            .filter(|r| matches!(r.phase, Phase::Trying(_)))
        else {
            return false;
        };
        let waiting = Phase::Waiting {
            since: now,
            ready: !defer,
        };
        let Phase::Trying(attempt) = std::mem::replace(&mut req.phase, waiting) else {
            return false;
        };
        req.retry_after = None;
        self.ledger.failovers = self.ledger.failovers.saturating_add(1);
        match attempt {
            Attempt::Cloud(route) => {
                self.cloud_busy -= 1;
                let first = route.ids().next();
                let seller = seller.filter(|s| route.serves(s));
                match cloud_failure(cause) {
                    CloudFailure::Throttled if req.throttles < MAX_THROTTLE_RETRIES => {
                        req.throttles += 1;
                        if req.models.last() == Some(&route.model) {
                            req.retry_after = first.cloned();
                        }
                    }
                    CloudFailure::LocalOnly | CloudFailure::Throttled => req.lane = Lane::Local,
                    failure => {
                        if matches!(failure, CloudFailure::Retry)
                            && !req.models.contains(&route.model)
                        {
                            req.retry_after = seller.as_ref().or(first).cloned();
                        }
                        req.models.push(route.model.clone());
                    }
                }
                if self.recent_failures.len() == RECENT_FAILURES {
                    self.recent_failures.pop_front();
                }
                self.recent_failures.push_back(CloudFault {
                    at: now,
                    model: route.model.clone(),
                    cause,
                    seller,
                    first_choice: first.cloned(),
                });
            }
            Attempt::Local(g) => {
                self.release(Some(g));
                if matches!(cause, Cause::Connect | Cause::Timeout) {
                    self.cards[g.index()].down_until = now.after(GPU_DOWN_MS);
                    self.arm(now.after(GPU_DOWN_MS));
                }
            }
        }
        self.wake(now, out);
        self.readmit(now, id, defer, out)
    }

    fn readmit(&mut self, now: Millis, id: RequestId, defer: bool, out: &mut Vec<Effect>) -> bool {
        if defer
            && let Some(req) = self.requests.get(&id)
            && (self.could_wait(now, req) || self.next_attempt(now, req).is_some())
        {
            if self.waiting.len() < MAX_WAITING {
                self.waiting.push(&req.root, Self::class(req), id);
                self.arm(now.after(WAIT_LIMIT_MS));
                return true;
            }
            self.requests.remove(&id);
            self.refuse(id, Refusal::Busy, out);
            return false;
        }
        self.advance(now, id, out);
        false
    }

    fn billed(
        &mut self,
        id: RequestId,
        seller: Option<SellerId>,
        usage: Usage,
        out: &mut Vec<Effect>,
    ) {
        let Some(Phase::Trying(Attempt::Cloud(route))) = self.requests.get(&id).map(|r| &r.phase)
        else {
            return;
        };
        let route = Arc::clone(route);
        let seller = seller.filter(|s| route.serves(s));
        self.audit(&route, seller, usage, out);
    }

    fn forgive(&mut self, beat: &Heartbeat) {
        for market in beat.markets() {
            if self
                .ejected
                .get(&market.model)
                .is_some_and(|&until| beat.at.since(until) > -EJECT_MAX_MS)
            {
                self.ejected.remove(&market.model);
            }
        }
    }

    fn committed(&mut self, id: RequestId, seller: Option<SellerId>) {
        let Some(req) = self.requests.get_mut(&id) else {
            return;
        };
        let Phase::Trying(attempt) = &req.phase else {
            return;
        };
        if matches!(self.recovery, Recovery::Pending(..)) && matches!(attempt, Attempt::Cloud(_)) {
            self.recovery = Recovery::Normal;
        }
        let seller = match attempt {
            Attempt::Cloud(route) => seller.filter(|s| route.serves(s)),
            Attempt::Local(_) => None,
        };
        if let Some(session) = req.session.take() {
            self.sessions.touch(session, |a| {
                match attempt {
                    Attempt::Cloud(route) => {
                        let previous = a
                            .cloud
                            .take()
                            .filter(|(old, _)| old == &route.model)
                            .and_then(|(_, prior)| prior);
                        a.cloud = Some((route.model.clone(), seller.clone().or(previous)));
                    }
                    // A pin belongs to this request only. A model switch back to
                    // Auto must not inherit a hard device constraint.
                    Attempt::Local(g) => a.fallback_gpu = Some(*g),
                }
            });
        }
        let Phase::Trying(attempt) = std::mem::replace(
            &mut req.phase,
            Phase::Waiting {
                since: Millis::default(),
                ready: true,
            },
        ) else {
            return;
        };
        req.phase = Phase::Streaming { attempt, seller };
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
            .is_none_or(|r| matches!(r.phase, Phase::Waiting { .. } | Phase::Granted { .. }))
        {
            return;
        }
        let Some(req) = self.requests.remove(&id) else {
            return;
        };
        let gpu = req.phase.gpu();
        match (req.phase, usage) {
            (
                Phase::Streaming {
                    attempt: Attempt::Cloud(route),
                    seller,
                },
                Some(u),
            ) => {
                self.audit(&route, seller, u, out);
            }
            (Phase::Trying(Attempt::Cloud(route)), Some(u)) => self.audit(&route, None, u, out),
            _ => (),
        }
        self.release(gpu);
        self.wake(now, out);
    }

    fn audit(&mut self, route: &Route, seller: Option<SellerId>, u: Usage, out: &mut Vec<Effect>) {
        let Some(charged) = u.charged else {
            return;
        };
        self.ledger.spend = self.ledger.spend.plus(charged);
        let limit =
            Spend::of(u.prompt, route.input_of(seller.as_ref())).plus(Spend::of(u.completion, CAP));
        if charged <= limit {
            return;
        }
        self.ledger.overcharges = self.ledger.overcharges.saturating_add(1);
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
        if matches!(req.phase, Phase::Waiting { .. } | Phase::Granted { .. }) {
            self.waiting.cancel(&req.root, id);
        }
        if self.pending == Some(id) {
            self.pending = None;
        }
        if !matches!(req.phase, Phase::Waiting { .. }) {
            self.release(req.phase.gpu());
            self.wake(now, out);
        }
    }

    fn tick(&mut self, now: Millis, out: &mut Vec<Effect>) {
        self.waiting.expire(|id| {
            let Some(&Phase::Waiting { since, .. }) = self.requests.get(&id).map(|r| &r.phase)
            else {
                return Age::Held;
            };
            if now.since(since) < WAIT_LIMIT_MS {
                return Age::Young;
            }
            self.requests.remove(&id);
            self.ledger.rejected = self.ledger.rejected.saturating_add(1);
            out.push(Effect::Reject {
                id,
                refusal: Refusal::Waited,
            });
            Age::Expired
        });
        self.ejected.retain(|_, until| now < *until);
        self.supply.retain(|model, supply| {
            let before = supply.blocked.len();
            supply.blocked.retain(|_, until| now < *until);
            if supply.blocked.is_empty() {
                return false;
            }
            if supply.blocked.len() != before {
                supply.refresh(
                    self.beat
                        .as_ref()
                        .and_then(|b| b.markets().iter().find(|m| m.model == *model)),
                );
            }
            true
        });
        self.wake(now, out);
        self.alarm = self.deadlines().filter(|&d| d > now).min();
        self.ticked = now;
    }

    pub fn check(&self) -> Result<(), Violation> {
        for g in Gpu::ALL {
            let holders = self
                .requests
                .values()
                .filter(|r| r.phase.gpu() == Some(g))
                .count();
            let busy = self.cards[g.index()].busy;
            if usize::from(busy) != holders || busy > g.slots() {
                return Err(Violation::Slots(g.name(), busy, holders));
            }
        }
        let queued = self
            .requests
            .values()
            .filter(|r| matches!(r.phase, Phase::Waiting { .. }))
            .count();
        let listed = self.waiting.iter().all(|id| {
            self.requests.get(id).is_some_and(|r| {
                matches!(r.phase, Phase::Waiting { .. })
                    || (self.pending == Some(*id) && matches!(r.phase, Phase::Granted { .. }))
            })
        });
        if queued + usize::from(self.pending.is_some()) != self.waiting.len() || !listed {
            return Err(Violation::Queue);
        }
        let local: usize = self.cards.iter().map(|c| usize::from(c.busy)).sum();
        let bounded = self.requests.len() <= MAX_INFLIGHT
            && self.cloud_busy <= self.cloud_cap()
            && queued + local + self.cloud_busy == self.requests.len()
            && self.waiting.len() <= MAX_WAITING
            && self.sessions.0.len() <= MAX_SESSIONS
            && self.ejected.len() <= MAX_PENALTIES
            && self.supply.len() <= MAX_PENALTIES;
        if !bounded {
            return Err(Violation::Bounds);
        }
        if let Some(late) = self
            .deadlines()
            .filter(|&d| d > self.ticked)
            .find(|&d| self.alarm.is_none_or(|a| a > d))
        {
            return Err(Violation::Alarm(self.alarm, late));
        }
        Ok(())
    }

    pub fn status(&self, now: Millis) -> Status {
        let probe = Request {
            root: None,
            session: None,
            lane: Lane::Auto,
            only: None,
            budget: Tokens::new(0),
            models: Vec::new(),
            throttles: 0,
            retry_after: None,
            gpus: 0,
            phase: Phase::Waiting {
                since: now,
                ready: true,
            },
        };
        let plan = (0..3)
            .scan(probe, |probe, _| {
                let route = self.next_route(now, probe)?;
                probe.models.push(route.model.clone());
                Some(Arc::clone(route))
            })
            .collect();
        Status {
            no_local: self.no_local,
            plan,
            local: self.beat.as_ref().map(|b| b.local.to_string()),
            books_at: self.beat.as_ref().map(|b| b.at),
            cards: self.cards,
            waiting: self
                .waiting
                .len()
                .saturating_sub(usize::from(self.pending.is_some())),
            waiting_roots: self.waiting.roots(),
            cloud_busy: self.cloud_busy,
            cloud_limit: self.cloud_cap(),
            inflight: self.requests.len(),
            ejected: self
                .ejected
                .iter()
                .filter(|(_, until)| now < **until)
                .map(|(m, &until)| (m.clone(), until))
                .collect(),
            supply_paused: self
                .supply
                .iter()
                .filter(|(_, supply)| supply.alternative.is_none())
                .filter_map(|(m, supply)| {
                    let end = supply.blocked.values().filter(|&&end| now < end).min()?;
                    Some((m.clone(), *end))
                })
                .collect(),
            recent_failures: self.recent_failures.clone(),
            ledger: self.ledger,
            sessions: self.sessions.0.len(),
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
    pub no_local: bool,
    pub plan: Vec<Arc<Route>>,
    pub local: Option<String>,
    pub books_at: Option<Millis>,
    pub cards: [Card; 2],
    pub waiting: usize,
    pub waiting_roots: usize,
    pub cloud_busy: usize,
    pub cloud_limit: usize,
    pub inflight: usize,
    pub ejected: Vec<(ModelId, Millis)>,
    pub supply_paused: Vec<(ModelId, Millis)>,
    pub recent_failures: VecDeque<CloudFault>,
    pub ledger: Ledger,
    pub sessions: usize,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        book::{Market, Offer, Speeds},
        domain::{Score, Tps},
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
            only: None,
            id: RequestId::new(id),
            root: None,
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
    fn anonymous_supply_failure_only_cools_the_offered_set() {
        let mut core = Core::default();
        let books = beat(&[("glm-5.4", 37.2)]);
        let mut first = books.markets()[0].clone();
        first.sellers.truncate(1);
        let route = first.route(None).unwrap();
        run(
            &mut core,
            T0,
            Input::Books(Heartbeat::new(T0, books.local, vec![first])),
        );
        core.pause_supply(T0, &route, None, 3000, &mut Vec::new());
        assert!(core.status(T0).plan.is_empty());
        run(&mut core, T0, Input::Books(books));
        let status = core.status(T0);
        assert_eq!(
            status.plan[0]
                .ids()
                .map(SellerId::as_str)
                .collect::<Vec<_>>(),
            ["s2"]
        );
        assert!(status.supply_paused.is_empty());
        core.pause_supply(T0, &status.plan[0], None, 5000, &mut Vec::new());
        assert!(core.status(T0).plan.is_empty());
        run(&mut core, T0.after(3000), Input::Tick);
        let status = core.status(T0.after(3000));
        assert_eq!(*status.plan[0], route);
        run(&mut core, T0.after(5000), Input::Tick);
        assert_eq!(core.status(T0.after(5000)).plan[0].ids().count(), 2);
    }

    #[test]
    fn transient_failures_retry_once_then_walk_the_plan_without_global_ejection() {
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
            seller: None,
            cause,
        };
        let retry = run(&mut c, T0, fail(Cause::Status(503)));
        let Effect::Dispatch {
            dispatch:
                Dispatch {
                    attempt: Attempt::Cloud(route),
                    ..
                },
            ..
        } = &retry[0]
        else {
            panic!()
        };
        assert_eq!(route.model.as_str(), "gpt-6.2-sol");
        assert_eq!(
            route.ids().map(SellerId::as_str).collect::<Vec<_>>(),
            ["s2", "s1"]
        );
        assert_eq!(
            target(&run(&mut c, T0, fail(Cause::Status(503)))),
            ["1:glm-5.4"]
        );
        assert_eq!(
            target(&run(&mut c, T0, fail(Cause::Timeout))),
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
            ["2:gpt-6.2-sol"],
            "new requests probe the best model immediately"
        );
    }

    #[test]
    fn failover_walks_value_ranked_models_above_aa_floor_within_five_cent_cap() {
        let mk = |id: &str, score: f64, out: u64| {
            Market::new(
                ModelId::try_from(id).unwrap(),
                Score::try_from(score).unwrap(),
                T0,
                &[offer("s1", out)],
                &Speeds::new(),
                T0,
            )
            .unwrap()
        };
        let mut c = Core::default();
        run(
            &mut c,
            T0,
            Input::Books(Heartbeat::new(
                T0,
                Score::try_from(23.9).unwrap(),
                vec![
                    mk("over-cap", 60.0, 50_001),
                    mk("cheap-dumb", 24.9, 100),
                    mk("at-floor", 25.0, 100),
                    mk("model-d", 27.8, 50_000),
                    mk("model-c", 36.7, 45_560),
                    mk("model-b", 33.5, 20_954),
                    mk("model-a", 26.92, 100),
                ],
            )),
        );
        let fail = || Input::Failed {
            id: RequestId::new(1),
            seller: Some(SellerId::try_from("s1").unwrap()),
            cause: Cause::Status(503),
        };
        assert_eq!(
            target(&run(&mut c, T0, arrive(1, "s", Lane::Auto))),
            ["1:model-a"]
        );
        assert_eq!(target(&run(&mut c, T0, fail())), ["1:model-a"]);
        assert_eq!(target(&run(&mut c, T0, fail())), ["1:model-b"]);
        assert_eq!(target(&run(&mut c, T0, fail())), ["1:model-b"]);
        assert_eq!(target(&run(&mut c, T0, fail())), ["1:model-c"]);
        assert_eq!(target(&run(&mut c, T0, fail())), ["1:model-c"]);
        assert_eq!(target(&run(&mut c, T0, fail())), ["1:model-d"]);
        assert_eq!(target(&run(&mut c, T0, fail())), ["1:model-d"]);
        assert_eq!(target(&run(&mut c, T0, fail())), ["1:RTX 5090"]);
    }

    #[test]
    fn a_pinned_model_is_never_substituted() {
        let pinned = |id: u64, session: &str, model: &str| {
            let Input::Arrive(mut arrival) = arrive(id, session, Lane::Auto) else {
                panic!()
            };
            arrival.only = ModelId::try_from(model).ok();
            Input::Arrive(arrival)
        };
        let mut c = Core::default();
        run(
            &mut c,
            T0,
            Input::Books(beat(&[("gpt-6.2-sol", 50.0), ("gpt-6-luna", 30.0)])),
        );
        run(&mut c, T0, arrive(1, "s", Lane::Auto));
        run(
            &mut c,
            T0,
            Input::Committed {
                id: RequestId::new(1),
                seller: SellerId::try_from("s1").ok(),
            },
        );
        run(
            &mut c,
            T0,
            Input::Finished {
                id: RequestId::new(1),
                usage: None,
            },
        );
        assert_eq!(
            target(&run(&mut c, T0, pinned(2, "s", "gpt-6-luna"))),
            ["2:gpt-6-luna"],
            "the pin beats a better model and the session's cached one"
        );
        let failed = Input::Failed {
            id: RequestId::new(2),
            seller: None,
            cause: Cause::Status(404),
        };
        assert_eq!(
            target(&run(&mut c, T0, failed)),
            ["2:Exhausted"],
            "neither another model nor a free GPU may answer"
        );
        assert_eq!(
            target(&run(&mut c, T0, pinned(3, "t", "glm-5.4"))),
            ["3:Exhausted"],
            "a model with no route is refused"
        );
        assert_eq!(
            target(&run(&mut c, T0, arrive(4, "u", Lane::Auto))),
            ["4:gpt-6.2-sol"]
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
                    seller: None,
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
        let s5090 = u64::from(Gpu::Rtx5090.slots());
        let total = Gpu::TOTAL_SLOTS as u64;
        for i in 0..total + 2 {
            sent.extend(target(&run(
                &mut c,
                T0,
                arrive(i, &format!("s{i}"), Lane::Local),
            )));
        }
        assert_eq!(sent.len(), Gpu::TOTAL_SLOTS);
        assert_eq!(
            c.cards().map(|k| k.busy),
            [Gpu::Rtx5090.slots(), Gpu::Rtx3090.slots()]
        );
        let on_3090 = s5090 + 1;
        run(
            &mut c,
            T0,
            Input::Committed {
                id: RequestId::new(on_3090),
                seller: None,
            },
        );
        let woke = run(
            &mut c,
            T0,
            Input::Finished {
                id: RequestId::new(on_3090),
                usage: None,
            },
        );
        assert_eq!(target(&woke), [format!("{total}:RTX 3090")]);
        assert_eq!(
            target(&run(
                &mut c,
                T0,
                Input::Cancelled {
                    id: RequestId::new(total)
                }
            )),
            [format!("{}:RTX 3090", total + 1)]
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
                id: RequestId::new(total + 1),
                usage: None,
            },
        );
        assert_eq!(
            target(&run(
                &mut c,
                T0,
                arrive(100, &format!("s{on_3090}"), Lane::Local)
            )),
            ["100:RTX 3090"]
        );
        let late = run(&mut c, T0.after(WAIT_LIMIT_MS), Input::Tick);
        assert!(late.is_empty());
    }

    #[test]
    fn waiters_time_out_and_the_queue_is_bounded() {
        let mut c = Core::default();
        let total = Gpu::TOTAL_SLOTS as u64;
        for i in 0..total {
            run(&mut c, T0, arrive(i, "x", Lane::Local));
        }
        let mut refused = 0;
        for i in total..(total + MAX_WAITING as u64 + 3) {
            let mut out = Vec::new();
            c.step(T0, arrive(i, "x", Lane::Local), &mut out);
            refused += out.len();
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
    fn overcharges_are_recorded_without_ejecting_the_model() {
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
            charged: Some(Spend::new(50_101)),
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
        assert_eq!(c.ledger.overcharges, 1);
        assert!(!c.is_ejected(&kimi, T0));
        assert!(c.status(T0).ejected.is_empty());
        run(
            &mut c,
            T0,
            Input::Committed {
                id: RequestId::new(3),
                seller: SellerId::try_from("s2").ok(),
            },
        );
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
        assert_eq!(r.model.as_str(), "kimi-k3");
        assert_eq!(
            r.ids().map(SellerId::as_str).collect::<Vec<_>>(),
            ["s1", "s2"]
        );
        let fine = Usage {
            charged: Some(Spend::new(20_100)),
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
        assert_eq!(c.ledger.overcharges, 1);
    }

    #[test]
    fn context_payment_and_client_errors_are_handled_without_ejection() {
        let mut c = Core::default();
        let huge = Input::Arrive(Arrival {
            only: None,
            root: None,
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
                seller: None,
            },
        );
        assert_eq!(target(&out), ["2:glm-5.4"]);
        let out = run(
            &mut c,
            T0,
            Input::Failed {
                id: RequestId::new(2),
                cause: Cause::Status(402),
                seller: None,
            },
        );
        assert_eq!(target(&out), ["2:RTX 5090"]);
        assert_eq!(
            target(&run(&mut c, T0, arrive(3, "t", Lane::Auto))),
            ["3:gpt-6.2-sol"]
        );
    }

    #[test]
    fn retry_cannot_reuse_a_quote_that_crossed_the_cap() {
        let mut c = Core::default();
        run(&mut c, T0, Input::Books(beat(&[("best", 55.0)])));
        run(&mut c, T0, arrive(1, "s", Lane::Auto));
        let now = T0.after(1);
        let market = Market::new(
            ModelId::try_from("best").unwrap(),
            Score::try_from(55.0).unwrap(),
            now,
            &[offer("s1", 50_000), offer("s2", 50_001)],
            &Speeds::new(),
            now,
        )
        .unwrap();
        run(
            &mut c,
            now,
            Input::Books(Heartbeat::new(
                now,
                Score::try_from(24.0).unwrap(),
                vec![market],
            )),
        );
        let fail = || Input::Failed {
            id: RequestId::new(1),
            cause: Cause::Status(503),
            seller: None,
        };
        let retry = run(&mut c, now, fail());
        let Effect::Dispatch {
            dispatch:
                Dispatch {
                    attempt: Attempt::Cloud(route),
                    ..
                },
            ..
        } = &retry[0]
        else {
            panic!()
        };
        assert_eq!(route.output, CAP);
        assert_eq!(
            route.ids().map(SellerId::as_str).collect::<Vec<_>>(),
            ["s1"]
        );
        assert_eq!(target(&run(&mut c, now, fail())), ["1:RTX 5090"]);
        assert!(c.status(now).ejected.is_empty());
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
                seller: None,
            },
        );
        assert_eq!(target(&out), ["1:kimi-k3"]);
        let out = run(
            &mut c,
            T0,
            Input::Failed {
                id: RequestId::new(1),
                cause: Cause::Stream,
                seller: None,
            },
        );
        assert_eq!(target(&out), ["1:glm-5.4"]);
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
        let slower = model("aaa", &[offer("slow", 1_000)], &speeds);
        let mid = model("bbb", &[offer("mid", 1_000)], &speeds);
        run(
            &mut c,
            T0,
            Input::Books(Heartbeat::new(
                T0,
                Score::try_from(24.0).unwrap(),
                vec![slower, mid],
            )),
        );
        assert_eq!(
            target(&run(&mut c, T0, arrive(2, "y", Lane::Auto))),
            ["2:bbb"]
        );
    }

    #[test]
    fn over_cap_is_audited_without_ejecting() {
        let mut c = Core::default();
        let glm = ModelId::try_from("glm-5.4").unwrap();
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
        assert!(charge(&mut c, 1, 50_000).is_empty());
        assert_eq!(target(&charge(&mut c, 2, 50_001)), ["over:glm-5.4"]);
        assert!(!c.is_ejected(&glm, T0));
        assert!(c.status(T0).ejected.is_empty());
        assert_eq!(c.ledger.overcharges, 1);
    }

    #[test]
    fn local_requests_wait_only_for_a_card_that_is_up() {
        let mut c = Core::default();
        let local = |i: u64| arrive(i, &format!("s{i}"), Lane::Local);
        let connect = |i: u64| Input::Failed {
            seller: None,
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
    fn auto_recovers_from_local_without_losing_cloud_or_gpu_affinity() {
        let mut c = Core::default();
        for i in 1..=u64::from(Gpu::Rtx5090.slots()) {
            run(&mut c, T0, arrive(i, "", Lane::Local));
        }
        let flash = ("deepseek-v4.1-flash-1017", 31.22);
        let fable = ("claude-fable-5.2", 61.62);
        let mut turn = |n, models: &[(&str, f64)], expected: &str| {
            run(&mut c, T0, Input::Books(beat(models)));
            let id = RequestId::new(n);
            assert_eq!(
                target(&run(&mut c, T0, arrive(n, "cache", Lane::Auto))),
                [format!("{n}:{expected}")]
            );
            run(&mut c, T0, Input::Committed { id, seller: None });
            run(&mut c, T0, Input::Finished { id, usage: None });
        };
        turn(105, &[], "RTX 3090");
        turn(106, &[flash], flash.0);
        turn(107, &[], "RTX 3090");
        turn(108, &[flash, fable], flash.0);
        run(
            &mut c,
            T0,
            Input::Cancelled {
                id: RequestId::new(1),
            },
        );
        run(&mut c, T0, Input::Books(beat(&[])));
        assert_eq!(
            target(&run(&mut c, T0, arrive(109, "cache", Lane::Auto))),
            ["109:RTX 3090"]
        );
    }

    #[test]
    fn full_fallback_spills_to_the_free_card_but_explicit_pins_wait() {
        let mut c = Core::default();
        let s5090 = u64::from(Gpu::Rtx5090.slots());
        for id in 1..=s5090 {
            run(&mut c, T0, arrive(id, "warm", Lane::Auto));
        }
        run(
            &mut c,
            T0,
            Input::Committed {
                id: RequestId::new(1),
                seller: None,
            },
        );
        assert_eq!(
            target(&run(&mut c, T0, arrive(s5090 + 1, "warm", Lane::Auto))),
            [format!("{}:RTX 3090", s5090 + 1)]
        );
        assert!(
            run(
                &mut c,
                T0,
                arrive(s5090 + 2, "pin", Lane::Pinned(Gpu::Rtx5090))
            )
            .is_empty()
        );
        assert_eq!(
            target(&run(
                &mut c,
                T0,
                Input::Cancelled {
                    id: RequestId::new(2)
                }
            )),
            [format!("{}:RTX 5090", s5090 + 2)]
        );
    }

    #[test]
    fn fresh_sessions_choose_quality_and_cached_sessions_only_move_when_required() {
        let mut c = Core::default();
        let luna = ("gpt-6-luna", 24.38);
        let opus = ("claude-opus-5.5", 55.13);
        let fable = ("claude-fable-5.2", 61.62);
        let flash = ("deepseek-v4.1-flash-1017", 31.22);
        run(&mut c, T0, Input::Books(beat(&[luna, flash])));
        assert_eq!(
            target(&run(&mut c, T0, arrive(1, "old", Lane::Auto))),
            ["1:deepseek-v4.1-flash-1017"]
        );
        run(
            &mut c,
            T0,
            Input::Committed {
                id: RequestId::new(1),
                seller: None,
            },
        );
        run(
            &mut c,
            T0,
            Input::Finished {
                id: RequestId::new(1),
                usage: None,
            },
        );
        run(&mut c, T0, Input::Books(beat(&[luna, opus, fable, flash])));
        assert_eq!(
            target(&run(&mut c, T0, arrive(2, "old", Lane::Auto))),
            ["2:deepseek-v4.1-flash-1017"]
        );
        assert_eq!(
            target(&run(&mut c, T0, arrive(3, "new", Lane::Auto))),
            ["3:claude-fable-5.2"]
        );
        run(
            &mut c,
            T0,
            Input::SessionEnded(SessionId::try_from("old").unwrap()),
        );
        run(
            &mut c,
            T0,
            Input::Committed {
                id: RequestId::new(2),
                seller: None,
            },
        );
        assert_eq!(
            target(&run(&mut c, T0, arrive(4, "old", Lane::Auto))),
            ["4:claude-fable-5.2"]
        );
        run(
            &mut c,
            T0,
            Input::Committed {
                id: RequestId::new(3),
                seller: None,
            },
        );
        run(&mut c, T0, Input::Books(beat(&[luna, opus])));
        assert_eq!(
            target(&run(&mut c, T0, arrive(5, "new", Lane::Auto))),
            ["5:claude-opus-5.5"]
        );
    }

    #[test]
    fn a_price_change_moves_a_cached_session_to_the_best_remaining_model() {
        let mut c = Core::default();
        let price_book = |price| {
            let market = |id, score, output| {
                Market::new(
                    ModelId::try_from(id).unwrap(),
                    Score::try_from(score).unwrap(),
                    T0,
                    &[offer("inferhub", output)],
                    &Speeds::new(),
                    T0,
                )
                .unwrap()
            };
            Input::Books(Heartbeat::new(
                T0,
                Score::try_from(23.91).unwrap(),
                vec![
                    market("claude-fable-5.2", 61.62, price),
                    market("claude-opus-5.5", 55.13, 48_000),
                    market("gpt-6-luna", 24.38, 100),
                ],
            ))
        };
        run(&mut c, T0, price_book(50_000));
        assert_eq!(
            target(&run(&mut c, T0, arrive(1, "a", Lane::Auto))),
            ["1:claude-fable-5.2"]
        );
        run(
            &mut c,
            T0,
            Input::Committed {
                id: RequestId::new(1),
                seller: SellerId::try_from("inferhub").ok(),
            },
        );
        run(
            &mut c,
            T0,
            Input::Finished {
                id: RequestId::new(1),
                usage: None,
            },
        );
        run(&mut c, T0, price_book(50_001));
        assert_eq!(
            target(&run(&mut c, T0, arrive(2, "a", Lane::Auto))),
            ["2:claude-opus-5.5"]
        );
    }

    #[test]
    fn only_transient_errors_retry_and_no_fault_pauses_other_chats() {
        for code in [401, 402, 403, 404, 408, 500, 503] {
            let mut c = Core::default();
            run(
                &mut c,
                T0,
                Input::Books(beat(&[("best", 50.09), ("next", 50.01), ("third", 30.0)])),
            );
            assert_eq!(
                target(&run(&mut c, T0, arrive(1, "a", Lane::Auto))),
                ["1:best"]
            );
            let key_scoped = matches!(code, 401..=403);
            let expected: &[&str] = if key_scoped {
                &["1:RTX 5090"]
            } else if matches!(code, 408 | 500 | 503) {
                &[
                    "1:best",
                    "1:next",
                    "1:next",
                    "1:third",
                    "1:third",
                    "1:RTX 5090",
                ]
            } else {
                &["1:next", "1:third", "1:RTX 5090"]
            };
            for &expected in expected {
                let effect = run(
                    &mut c,
                    T0,
                    Input::Failed {
                        id: RequestId::new(1),
                        cause: Cause::Status(code),
                        seller: None,
                    },
                );
                assert_eq!(target(&effect), [expected], "{code}");
            }
            assert_eq!(
                target(&run(&mut c, T0, arrive(2, "b", Lane::Auto))),
                ["2:best"]
            );
            assert!(c.status(T0).ejected.is_empty());
        }
    }

    #[test]
    fn repeated_outages_keep_probing_without_growing_fault_history() {
        let mut c = Core::default();
        run(&mut c, T0, Input::Books(beat(&[("best", 55.0)])));
        for i in 1..=20 {
            let id = RequestId::new(i);
            assert_eq!(
                target(&run(&mut c, T0, arrive(i, "", Lane::Auto))),
                [format!("{i}:best")]
            );
            let failure = || Input::Failed {
                id,
                cause: Cause::Timeout,
                seller: SellerId::try_from("s2").ok(),
            };
            assert_eq!(target(&run(&mut c, T0, failure())), [format!("{i}:best")]);
            assert_eq!(
                target(&run(&mut c, T0, failure())),
                [format!("{i}:RTX 5090")]
            );
            run(&mut c, T0, Input::Cancelled { id });
        }
        let status = c.status(T0);
        assert!(status.ejected.is_empty());
        assert_eq!(status.recent_failures.len(), RECENT_FAILURES);
        let fault = status.recent_failures.back().unwrap();
        assert_eq!(fault.seller.as_ref().unwrap().as_str(), "s2");
        assert_eq!(fault.first_choice.as_ref().unwrap().as_str(), "s1");
    }

    #[test]
    fn ten_thousand_workers_share_fifteen_root_turns_and_drain_without_refusal() {
        let mut c = Core::default();
        let mut live = std::collections::VecDeque::new();
        let mut out = Vec::new();
        for n in 0..10_000 {
            let root = n / 667;
            let input = Input::Arrive(Arrival {
                only: None,
                id: RequestId::new(n),
                root: SessionId::try_from(format!("root-{root}")).ok(),
                session: SessionId::try_from(format!("worker-{n}")).ok(),
                lane: Lane::Auto,
                context: Tokens::new(1024),
                requested: Tokens::new(128),
            });
            c.step(T0, input, &mut out);
        }
        assert_eq!(c.waiting.roots(), 15);
        assert_eq!(
            c.cards.map(|g| g.busy),
            [Gpu::Rtx5090.slots(), Gpu::Rtx3090.slots()]
        );
        assert_eq!(out.len(), Gpu::TOTAL_SLOTS);
        c.check().unwrap();
        for effect in out.drain(..) {
            let Effect::Dispatch { id, .. } = effect else {
                panic!("worker refused")
            };
            live.push_back(id);
        }
        let mut done = 0;
        while let Some(id) = live.pop_front() {
            c.step(T0, Input::Finished { id, usage: None }, &mut out);
            if done < 10_000 - Gpu::TOTAL_SLOTS as u64 {
                let [Effect::Dispatch { id, .. }] = out.as_slice() else {
                    panic!("idle slot")
                };
                if done < 15 * 600 {
                    assert_eq!(id.get() / 667, done % 15, "a root took an extra turn");
                }
                live.push_back(*id);
            }
            out.clear();
            done += 1;
        }
        assert_eq!(done, 10_000);
        assert_eq!(c.ledger.rejected, 0);
        assert!(c.requests.is_empty());
        c.check().unwrap();
    }

    #[test]
    fn cloud_only_queues_for_cloud_capacity_and_never_spills_to_cards() {
        let mut c = Core::cloud_only();
        for lane in [
            Lane::Auto,
            Lane::Local,
            Lane::Pinned(Gpu::Rtx5090),
            Lane::Pinned(Gpu::Rtx3090),
        ] {
            assert_eq!(
                target(&run(&mut c, T0, arrive(1, "", lane))),
                ["1:Exhausted"]
            );
        }
        run(&mut c, T0, Input::Books(beat(&[("best", 55.0)])));
        let waiting = MAX_CLOUD as u64;
        for i in 0..waiting {
            assert_eq!(
                target(&run(&mut c, T0, arrive(i, "", Lane::Auto))),
                [format!("{i}:best")]
            );
        }
        assert!(run(&mut c, T0, arrive(waiting, "", Lane::Auto)).is_empty());
        assert_eq!(c.status(T0).waiting, 1);
        let woke = run(
            &mut c,
            T0,
            Input::Cancelled {
                id: RequestId::new(0),
            },
        );
        assert_eq!(target(&woke), [format!("{waiting}:best")]);
        for code in [401, 402, 403] {
            let out = run(
                &mut c,
                T0,
                Input::Failed {
                    id: RequestId::new(1),
                    cause: Cause::Status(code),
                    seller: None,
                },
            );
            assert_eq!(target(&out), ["1:Exhausted"]);
            run(&mut c, T0, arrive(1, "", Lane::Auto));
        }
        assert_eq!(c.ledger.local, 0);
        assert_eq!(c.cloud_busy, MAX_CLOUD);
    }

    #[test]
    fn throttled_cloud_work_rechecks_quotes_and_releases_slots_between_permits() {
        let mut c = Core::paced(true);
        run(&mut c, T0, Input::Books(beat(&[("best", 55.0)])));
        assert!(run(&mut c, T0, arrive(1, "a", Lane::Auto)).is_empty());
        let mut out = Vec::new();
        let id = RequestId::new(1);
        for n in 0..=5 {
            out.clear();
            assert!(c.grant_cloud(T0, &mut out));
            assert_eq!(target(&out), [if n == 0 { "1:best" } else { "1:next" }]);
            assert!(!c.grant_cloud(T0, &mut out));
            assert!(c.start_cloud(T0, id));
            let effects = run(
                &mut c,
                T0,
                Input::Failed {
                    id,
                    cause: Cause::Status(429),
                    seller: None,
                },
            );
            assert_eq!(c.cloud_busy, 0);
            if n < 5 {
                assert!(effects.is_empty());
                assert_eq!(c.status(T0).waiting, 1);
            } else {
                assert_eq!(target(&effects), ["1:Exhausted"]);
            }
            run(&mut c, T0, Input::Books(beat(&[("next", 52.0)])));
        }
        assert_eq!(c.ledger.local, 0);
        assert!(!c.holds(id));
        assert!(c.status(T0).ejected.is_empty());
    }

    #[test]
    fn cancelled_waiter_cannot_take_the_next_permit_and_pins_bypass_pacing() {
        let mut c = Core::paced(false);
        run(&mut c, T0, Input::Books(beat(&[("best", 55.0)])));
        for id in [1, 2] {
            assert!(run(&mut c, T0, arrive(id, "", Lane::Auto)).is_empty());
        }
        assert_eq!(
            target(&run(&mut c, T0, arrive(3, "", Lane::Pinned(Gpu::Rtx3090)))),
            ["3:RTX 3090"]
        );
        run(
            &mut c,
            T0,
            Input::Cancelled {
                id: RequestId::new(1),
            },
        );
        let mut out = Vec::new();
        assert!(c.grant_cloud(T0, &mut out));
        assert_eq!(target(&out), ["2:best"]);
        assert_eq!(c.check(), Ok(()));
    }

    #[test]
    fn revoked_permits_and_delayed_retries_do_not_occupy_capacity() {
        let mut c = Core::paced(true);
        run(&mut c, T0, Input::Books(beat(&[("best", 55.0)])));
        let id = RequestId::new(1);
        run(&mut c, T0, arrive(1, "a", Lane::Auto));
        let mut out = Vec::new();
        assert!(c.grant_cloud(T0, &mut out));
        out.clear();
        c.revoke_cloud(T0, id, &mut out);
        assert_eq!((c.cloud_busy, c.ledger.failovers), (0, 0));
        assert!(out.is_empty());
        assert!(c.grant_cloud(T0, &mut out));
        assert!(c.start_cloud(T0, id));
        out.clear();
        assert!(c.defer_failure(T0, id, Cause::Status(503), None, &mut out));
        assert_eq!(c.cloud_busy, 0);
        assert!(!c.grant_cloud(T0, &mut out));
        assert!(out.is_empty());
        assert_eq!(c.check(), Ok(()));
        c.retry_ready(T0, id, &mut out);
        assert!(c.grant_cloud(T0, &mut out));
        assert_eq!(target(&out), ["1:best"]);
        assert!(c.start_cloud(T0, id));
        out.clear();
        assert!(!c.defer_failure(T0, id, Cause::Status(503), None, &mut out));
        assert_eq!(target(&out), ["1:Exhausted"]);
        assert_eq!(c.check(), Ok(()));
    }

    #[test]
    fn pinned_waiters_do_not_request_cloud_rate_capacity() {
        let mut c = Core::paced(false);
        run(&mut c, T0, Input::Books(beat(&[("best", 55.0)])));
        let s5090 = u64::from(Gpu::Rtx5090.slots());
        for id in 1..=s5090 + 1 {
            run(&mut c, T0, arrive(id, "a", Lane::Pinned(Gpu::Rtx5090)));
        }
        assert_eq!(c.status(T0).waiting, 1);
        assert!(!c.can_grant_cloud(T0));
        run(&mut c, T0, arrive(s5090 + 2, "a", Lane::Auto));
        assert!(c.can_grant_cloud(T0));
        let mut out = Vec::new();
        assert!(c.grant_cloud(T0, &mut out));
        assert_eq!(target(&out), [format!("{}:best", s5090 + 2)]);
        assert!(!c.can_grant_cloud(T0));
        assert_eq!(c.check(), Ok(()));
    }

    #[test]
    fn local_wake_never_beats_the_wait_deadline() {
        let s5090 = u64::from(Gpu::Rtx5090.slots());
        for age in [WAIT_LIMIT_MS - 1, WAIT_LIMIT_MS] {
            let mut c = Core::paced(false);
            for id in 1..=s5090 + 1 {
                run(&mut c, T0, arrive(id, "a", Lane::Pinned(Gpu::Rtx5090)));
            }
            let now = T0.after(age);
            let wake = run(
                &mut c,
                now,
                Input::Cancelled {
                    id: RequestId::new(1),
                },
            );
            if age < WAIT_LIMIT_MS {
                assert_eq!(target(&wake), [format!("{}:RTX 5090", s5090 + 1)]);
            } else {
                assert!(wake.is_empty());
                assert_eq!(
                    target(&run(&mut c, now, Input::Tick)),
                    [format!("{}:Waited", s5090 + 1)]
                );
            }
        }
    }

    #[test]
    fn grant_rechecks_current_quote_and_preserves_the_next_root_turn() {
        let mut c = Core::paced(true);
        run(&mut c, T0, Input::Books(beat(&[("best", 55.0)])));
        for (id, root) in [(1, "a"), (2, "a"), (3, "b")] {
            let Input::Arrive(mut a) = arrive(id, root, Lane::Auto) else {
                unreachable!()
            };
            a.root = SessionId::try_from(root).ok();
            run(&mut c, T0, Input::Arrive(a));
        }
        let mut out = Vec::new();
        let id = RequestId::new(1);
        assert!(c.grant_cloud(T0, &mut out));
        run(&mut c, T0, Input::Books(beat(&[("next", 52.0)])));
        assert!(!c.start_cloud(T0, id));
        out.clear();
        c.revoke_cloud(T0, id, &mut out);
        assert!(c.grant_cloud(T0, &mut out));
        assert_eq!(target(&out), ["1:next"]);
        assert!(c.start_cloud(T0, id));
        out.clear();
        assert!(c.grant_cloud(T0, &mut out));
        assert_eq!(target(&out), ["3:next"]);
        let at = T0.after(crate::book::TTL_MS);
        assert!(!c.start_cloud(at, RequestId::new(3)));
        c.revoke_cloud(at, RequestId::new(3), &mut out);
        assert_eq!(c.status(at).ledger.cloud, 1);
        assert_eq!(c.check(), Ok(()));
    }

    #[test]
    fn paused_cloud_uses_free_cards_only_when_enabled() {
        for no_local in [false, true] {
            let mut c = Core::paced(no_local);
            run(&mut c, T0, Input::Books(beat(&[("best", 55.0)])));
            for id in 1..=Gpu::TOTAL_SLOTS as u64 + 1 {
                run(&mut c, T0, arrive(id, "a", Lane::Auto));
            }
            let mut out = Vec::new();
            c.pause_cloud(T0, 5000, &mut out);
            assert_eq!(
                c.cards().map(|card| card.busy),
                if no_local {
                    [0, 0]
                } else {
                    [Gpu::Rtx5090.slots(), Gpu::Rtx3090.slots()]
                }
            );
            assert!(!c.can_grant_cloud(T0.after(4999)));
            assert!(c.can_grant_cloud(T0.after(5000)));
            assert_eq!(c.check(), Ok(()));
        }
    }

    #[test]
    fn stale_grant_cannot_start_or_fall_back_after_expiry() {
        let mut c = Core::paced(false);
        let id = RequestId::new(1);
        run(&mut c, T0, Input::Books(beat(&[("best", 55.0)])));
        run(&mut c, T0, arrive(1, "a", Lane::Auto));
        let mut out = Vec::new();
        assert!(c.grant_cloud(T0, &mut out));
        out.clear();
        let expired = T0.after(WAIT_LIMIT_MS);
        assert!(!c.start_cloud(expired, id));
        c.revoke_cloud(expired, id, &mut out);
        assert_eq!(target(&out), ["1:Waited"]);
        assert_eq!((c.ledger.cloud, c.ledger.local, c.cloud_busy), (0, 0, 0));
        assert_eq!(c.check(), Ok(()));
    }

    #[test]
    fn delayed_local_retry_releases_the_card_and_cancellation_wins() {
        let mut c = Core::paced(false);
        let id = RequestId::new(1);
        run(&mut c, T0, arrive(1, "a", Lane::Local));
        let mut out = Vec::new();
        assert!(c.defer_failure(T0, id, Cause::Status(503), None, &mut out));
        assert!(c.cards().iter().all(|card| card.busy == 0));
        run(&mut c, T0, Input::Cancelled { id });
        c.retry_ready(T0, id, &mut out);
        assert!(out.is_empty());
        assert_eq!(c.check(), Ok(()));
    }

    #[test]
    fn saturated_cloud_spills_then_refills_from_the_queue() {
        let mut c = Core::default();
        run(&mut c, T0, Input::Books(beat(&[("best", 55.0)])));
        for i in 0..MAX_CLOUD as u64 + Gpu::TOTAL_SLOTS as u64 + 1 {
            run(&mut c, T0, arrive(i, "", Lane::Auto));
        }
        assert_eq!(c.cloud_busy, MAX_CLOUD);
        assert_eq!(
            c.cards.map(|g| g.busy),
            [Gpu::Rtx5090.slots(), Gpu::Rtx3090.slots()]
        );
        assert_eq!(c.waiting.len(), 1);
        let woke = run(
            &mut c,
            T0,
            Input::Cancelled {
                id: RequestId::new(0),
            },
        );
        assert_eq!(
            target(&woke),
            [format!("{}:best", MAX_CLOUD + Gpu::TOTAL_SLOTS)]
        );
        assert_eq!(c.cloud_busy, MAX_CLOUD);
    }

    #[test]
    fn pinned_chats_share_the_same_slots_and_do_not_block_the_other_card() {
        let mut c = Core::default();
        let s5090 = u64::from(Gpu::Rtx5090.slots());
        let s3090 = u64::from(Gpu::Rtx3090.slots());
        for id in 1..=s5090 {
            run(&mut c, T0, arrive(id, "a", Lane::Pinned(Gpu::Rtx5090)));
        }
        for id in 1..=s3090 {
            run(
                &mut c,
                T0,
                arrive(100 + id, "b", Lane::Pinned(Gpu::Rtx3090)),
            );
        }
        assert_eq!(
            c.cards().map(|g| g.busy),
            [Gpu::Rtx5090.slots(), Gpu::Rtx3090.slots()]
        );
        assert!(run(&mut c, T0, arrive(200, "c", Lane::Pinned(Gpu::Rtx5090))).is_empty());
        assert!(run(&mut c, T0, arrive(201, "d", Lane::Auto)).is_empty());
        assert_eq!(
            target(&run(
                &mut c,
                T0,
                Input::Cancelled {
                    id: RequestId::new(101)
                }
            )),
            ["201:RTX 3090"]
        );
        assert_eq!(
            target(&run(
                &mut c,
                T0,
                Input::Cancelled {
                    id: RequestId::new(1)
                }
            )),
            ["200:RTX 5090"]
        );
        assert_eq!(
            c.cards().map(|g| g.busy),
            [Gpu::Rtx5090.slots(), Gpu::Rtx3090.slots()]
        );
    }

    fn broken(corrupt: impl FnOnce(&mut Core)) -> Result<(), Violation> {
        let mut c = Core::default();
        run(&mut c, T0, Input::Books(beat(&[("glm-5.4", 37.2)])));
        for i in 0..=Gpu::TOTAL_SLOTS as u64 {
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
        let waiter = RequestId::new(Gpu::TOTAL_SLOTS as u64);
        assert_eq!(broken(|_| ()), Ok(()));
        assert!(matches!(
            broken(|c| c.cards[0].busy -= 1),
            Err(Violation::Slots(..))
        ));
        assert!(matches!(
            broken(|c| c.cards[0].down_until = T0.after(1)),
            Err(Violation::Alarm(..))
        ));
        assert_eq!(
            broken(|c| c.waiting.push(&None, 0b111, RequestId::new(100))),
            Err(Violation::Queue)
        );
        assert_eq!(
            broken(|c| {
                c.waiting.cancel(&None, waiter);
                c.waiting.push(&None, 0b111, RequestId::new(0));
            }),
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
                let w = c.requests[&waiter].clone();
                for i in 0..MAX_WAITING as u64 {
                    let id = RequestId::new(5_000 + i);
                    c.requests.insert(id, w.clone());
                    c.waiting.push(&None, 0b111, id);
                }
            }),
            Err(Violation::Bounds)
        );
        assert_eq!(
            broken(|c| {
                for i in 0..=MAX_PENALTIES {
                    let m = ModelId::try_from(format!("e{i}").as_str()).unwrap();
                    c.ejected.insert(m, T0);
                }
            }),
            Err(Violation::Bounds)
        );
    }

    fn dispatched(effects: &[Effect]) -> Vec<(u64, Attempt)> {
        effects
            .iter()
            .filter_map(|e| match e {
                Effect::Dispatch { id, dispatch } => Some((id.get(), dispatch.attempt.clone())),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_freed_card_skips_waiters_it_cannot_serve_and_keeps_arrival_order() {
        let mut c = Core::default();
        let s5090 = u64::from(Gpu::Rtx5090.slots());
        for i in 0..Gpu::TOTAL_SLOTS as u64 {
            run(&mut c, T0, arrive(i, &format!("busy{i}"), Lane::Local));
        }
        for (id, lane) in [
            (100, Lane::Pinned(Gpu::Rtx3090)),
            (101, Lane::Local),
            (102, Lane::Pinned(Gpu::Rtx5090)),
            (103, Lane::Pinned(Gpu::Rtx3090)),
        ] {
            assert!(run(&mut c, T0, arrive(id, "w", lane)).is_empty());
        }
        let finish = |c: &mut Core, id| {
            dispatched(&run(
                c,
                T0,
                Input::Finished {
                    id: RequestId::new(id),
                    usage: None,
                },
            ))
        };
        assert_eq!(finish(&mut c, 0), [(101, Attempt::Local(Gpu::Rtx5090))]);
        assert_eq!(finish(&mut c, 1), [(102, Attempt::Local(Gpu::Rtx5090))]);
        assert_eq!(finish(&mut c, 2), []);
        assert_eq!(finish(&mut c, s5090), [(100, Attempt::Local(Gpu::Rtx3090))]);
        assert_eq!(
            finish(&mut c, s5090 + 1),
            [(103, Attempt::Local(Gpu::Rtx3090))]
        );
        assert_eq!(c.waiting.len(), 0);
    }

    #[test]
    fn the_alarm_names_the_next_moment_a_tick_matters() {
        let mut c = Core::default();
        assert_eq!(c.alarm(), None);
        let waiter = Gpu::TOTAL_SLOTS as u64;
        for i in 0..=waiter {
            run(&mut c, T0, arrive(i, &format!("s{i}"), Lane::Local));
        }
        assert_eq!(c.alarm(), Some(T0.after(WAIT_LIMIT_MS)));
        let failed_at = T0.after(5);
        run(
            &mut c,
            failed_at,
            Input::Failed {
                id: RequestId::new(0),
                cause: Cause::Timeout,
                seller: None,
            },
        );
        let back = failed_at.after(GPU_DOWN_MS);
        assert_eq!(c.alarm(), Some(back));
        assert!(dispatched(&run(&mut c, back.after(-1), Input::Tick)).is_empty());
        assert_eq!(c.alarm(), Some(back), "an early tick keeps the deadline");
        assert_eq!(
            dispatched(&run(&mut c, back, Input::Tick)),
            [(waiter, Attempt::Local(Gpu::Rtx5090))]
        );
        // Request 0 already failed on the 5090, so only its wait limit is left.
        assert_eq!(c.alarm(), Some(failed_at.after(WAIT_LIMIT_MS)));
        let expired = run(&mut c, failed_at.after(WAIT_LIMIT_MS), Input::Tick);
        assert!(matches!(
            expired.as_slice(),
            [Effect::Reject {
                refusal: Refusal::Waited,
                ..
            }]
        ));
        assert_eq!(c.alarm(), None);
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
        (0..MAX_SESSIONS).for_each(|i| s.touch(id(i), |a| a.fallback_gpu = Some(Gpu::Rtx3090)));
        s.touch(id(0), |_| ());
        s.touch(id(MAX_SESSIONS), |_| ());
        assert_eq!(s.0.len(), MAX_SESSIONS);
        assert!(s.0.peek(&id(0)).is_some() && s.0.peek(&id(1)).is_none());
    }

    // --- sweep-cursor differential tests -------------------------------------

    /// Builds a queue with one bucket per root, in the given membership order.
    fn make_queue(roots: &[(&str, &[u64])]) -> Queue {
        let mut q = Queue::default();
        for (root, ids) in roots {
            let root = SessionId::try_from(*root).ok();
            for id in *ids {
                q.push(&root, 0xff, RequestId::new(*id));
            }
        }
        q
    }

    /// Runs one wake against the queue with `sweep_select`/`sweep_grant` and
    /// against a reference plain `select`/`grant` loop over a same-shaped
    /// shadow queue. Eligibility is monotone non-increasing within the wake (as in
    /// `Phase::eligible`); `class(id)` returns an eligibility class: a job is
    /// grantable iff `class <= budget`, and the budget never increases.
    /// Returns the grant sequence
    /// and asserts the sweep order matches the reference and the surviving
    /// `iter()` order is identical.
    fn differential_wake(
        roots: &[(&str, &[u64])],
        class: impl Fn(RequestId) -> u8 + Copy,
        initial_budget: u8,
        budget_growth: impl Fn(u8) -> u8,
    ) -> Vec<RequestId> {
        let eligible = move |budget: u8, id: RequestId| class(id) <= budget;
        let build = || make_queue(roots);
        let mut sweep_q = build();
        let mut reference_q = build();
        let mut grants = Vec::new();
        let mut budget = initial_budget;
        sweep_q.begin_sweep();
        let mut dead_roots = 0;
        loop {
            let (found, dead) =
                sweep_q.sweep_select(dead_roots, 0xff, |id| eligible(budget, id).then_some(()));
            dead_roots = dead;
            let Some((sid, si, ())) = found else {
                break;
            };
            grants.push(sid);
            sweep_q.sweep_grant(&root_of(&sid), si);
            budget = budget_growth(budget);
        }
        let mut reference = Vec::new();
        let mut budget = initial_budget;
        while let Some((id, i, ())) =
            reference_q.select(0xff, |id| eligible(budget, id).then_some(()))
        {
            reference.push(id);
            reference_q.grant(&root_of(&id), i);
            budget = budget_growth(budget);
        }
        assert_eq!(reference, grants, "sweep must match select+grant");
        assert_eq!(
            sweep_q.iter().collect::<Vec<_>>(),
            reference_q.iter().collect::<Vec<_>>(),
            "surviving queue order must match"
        );
        grants
    }

    fn root_of(id: &RequestId) -> Option<SessionId> {
        // Test ids encode their root: root index = id / 100, offset = id % 100.
        let n = id.get();
        if n >= 100 {
            Some(SessionId::try_from(format!("r{}", n / 100)).unwrap())
        } else {
            None
        }
    }

    #[test]
    fn sweep_matches_select_grant_across_small_monotone_queues() {
        // Exhaustive over up to 3 roots of up to 3 jobs each, with three
        // monotone capacity classes and a budget that decreases as grants
        // consume capacity.
        // Expand id lists into (root, ids) shapes: 1..3 roots, 1..3 jobs each.
        let shapes: Vec<Vec<(String, Vec<u64>)>> = (1..=3)
            .flat_map(|roots| {
                (1..=3).map(move |jobs| {
                    (0..roots)
                        .map(|r| {
                            (
                                format!("r{}", r + 1),
                                (0..jobs).map(|j| 100 + r * 100 + j).collect::<Vec<_>>(),
                            )
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        for shape in &shapes {
            for start in 0..=2u8 {
                for growth in [|_b: u8| _b, |b: u8| b.saturating_sub(1), |_b: u8| 0] {
                    let owned: Vec<(&str, &[u64])> = shape
                        .iter()
                        .map(|(r, ids)| (r.as_str(), &ids[..]))
                        .collect();
                    let grants =
                        differential_wake(&owned, |id| ((id.get() % 10) % 3) as u8, start, growth);
                    // Grant sequence must be a subsequence of queue order.
                    let mut queue_order: Vec<u64> = Vec::new();
                    for (_, ids) in shape {
                        queue_order.extend(ids.iter().copied());
                    }
                    let mut remaining = queue_order.clone();
                    for g in &grants {
                        let Some(pos) = remaining.iter().position(|id| *id == g.get()) else {
                            panic!("grant must be drawn from the queue");
                        };
                        remaining.remove(pos);
                    }
                }
            }
        }
    }

    #[test]
    fn sweep_skips_blocked_prefix_and_grants_later_eligible_jobs() {
        // Root "r1" has a blocked head; "r2"'s jobs are all eligible. The
        // blocked root must be dead-counted without rotating or disturbing it.
        let grants = differential_wake(
            &[("r1", &[101, 102]), ("r2", &[201, 202])],
            |id| if id.get() < 200 { 9 } else { 0 },
            0,
            |b| b,
        );
        assert_eq!(
            { grants.iter().map(|g| g.get()) }.collect::<Vec<_>>(),
            [201, 202]
        );
    }

    #[test]
    fn ineligible_phases_are_skipped_in_place_across_resumes() {
        // Blocked entries precede eligible entries in both roots; granting a
        // middle entry must resume without losing skipped work.
        let grants = differential_wake(
            &[("r1", &[102, 101, 104, 103]), ("r2", &[202, 201])],
            |id| u8::from(id.get() % 2 == 0), // odd IDs are eligible at budget 0
            0,
            |budget| budget,
        );
        assert_eq!(
            grants.iter().map(|id| id.get()).collect::<Vec<_>>(),
            [101, 201, 103]
        );
    }

    #[test]
    fn sweep_grants_empty_after_grant_buckets_and_last_root() {
        // One job per root: every grant empties its bucket, including the
        // already-last root. Order must still match the reference loop.
        let grants = differential_wake(
            &[("r1", &[101]), ("r2", &[201]), ("r3", &[301])],
            |_| 0,
            0,
            |b| b,
        );
        assert_eq!(
            { grants.iter().map(|g| g.get()) }.collect::<Vec<_>>(),
            [101, 201, 301]
        );
    }

    #[test]
    fn sweep_retains_no_memory_across_consecutive_wakes() {
        let mut q = make_queue(&[("r1", &[101, 102]), ("r2", &[201, 202])]);
        // Wake 1 skips r2's head and grants its second job. The cursor must not
        // leak into wake 2 and hide the still-waiting head.
        q.begin_sweep();
        let (found, _) = q.sweep_select(0, 0xff, |id| (id.get() == 202).then_some(()));
        let Some((sid, si, ())) = found else {
            panic!("202 should be selectable");
        };
        assert_eq!(sid.get(), 202);
        q.sweep_grant(&root_of(&sid), si);
        assert_eq!(
            { q.iter().map(|id| id.get()).collect::<Vec<_>>() },
            [101, 102, 201]
        );
        // Wake 2 with everything eligible: full queue order from the head.
        let mut next = Vec::new();
        q.begin_sweep();
        let mut dead = 0;
        loop {
            let (found, updated_dead) = q.sweep_select(dead, 0xff, |_| Some(()));
            dead = updated_dead;
            let Some((sid, si, ())) = found else {
                break;
            };
            next.push(sid.get());
            q.sweep_grant(&root_of(&sid), si);
        }
        assert_eq!(next, [101, 201, 102]);
        assert!(q.iter().next().is_none());
    }

    #[test]
    fn gated_wake_never_spills_auto_to_local() {
        let mut c = Core::paced(false);
        run(&mut c, T0, Input::Books(beat(&[("best", 55.0)])));
        for id in 1..=9 {
            run(&mut c, T0, arrive(id, &format!("r{id}"), Lane::Auto));
        }
        run(&mut c, T0, Input::Tick);
        // Gated mode: nothing dispatches until a cloud permit arrives; the
        // local cards must stay untouched.
        assert_eq!(c.cards().map(|card| card.busy), [0, 0]);
        assert_eq!(c.status(T0).waiting, 9);
        assert_eq!(c.check(), Ok(()));
    }
}
