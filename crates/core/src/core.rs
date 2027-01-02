pub mod pacing;
pub mod pressure;
mod queue;
pub mod recovery;
use crate::{
    book::{Heartbeat, Market, Route, RoutingPolicy, TTL_MS, VenuePreference, is_astra_63},
    domain::{
        CAP, Gpu, MAIN_CAP, Millis, ModelId, RequestId, SellerId, SessionId, Spend, Tokens, Venue,
    },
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
pub const CREDIT_PAUSE_MS: i64 = 300_000;
pub const WAIT_LIMIT_MS: i64 = 600_000;
const RECENT_FAILURES: usize = 8;
pub const EJECT_MAX_MS: i64 = 600_000;
pub const GPU_DOWN_MS: i64 = 30_000;
mod admission;

pub use admission::remaining_context;
pub use admission::{CONTEXT_LIMIT, MIN_ROOM, REPLY, TEMPLATE_MARGIN, WINDOW};

pub fn reply_budget(context: Tokens, requested: Tokens) -> Option<Tokens> {
    admission::reply_budget(context.get(), requested.get()).map(Tokens::new)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum Lane {
    Auto,
    Main,
    Economy,
    Local,
    Pinned(Gpu),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Book {
    Auto,
    Main,
}

impl Book {
    const AUTO: &'static [Self] = &[Self::Auto];
    const MAIN_THEN_AUTO: &'static [Self] = &[Self::Main, Self::Auto];

    fn for_lane(lane: Lane) -> &'static [Self] {
        match lane {
            Lane::Main => Self::MAIN_THEN_AUTO,
            Lane::Auto | Lane::Economy => Self::AUTO,
            Lane::Local | Lane::Pinned(_) => &[],
        }
    }
}

fn heartbeats(beat: &Heartbeat) -> impl Iterator<Item = &Heartbeat> {
    std::iter::once(beat).chain(beat.main())
}

#[derive(Debug, Clone)]
pub struct Arrival {
    pub blocked_venues: u8,
    pub independent_credits: u8,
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
    Cloud {
        book: Book,
        route: &'a Arc<Route>,
        preferred: Option<(&'a Market, &'a SellerId, RoutingPolicy)>,
    },
}

impl Choice<'_> {
    fn book(&self) -> Book {
        match self {
            Self::Local(_) => Book::Auto,
            Self::Cloud { book, .. } => *book,
        }
    }

    fn dispatch(self) -> Attempt {
        match self {
            Self::Local(g) => Attempt::Local(g),
            Self::Cloud {
                route, preferred, ..
            } => Attempt::Cloud(
                preferred
                    .and_then(|(market, seller, policy)| {
                        market.route_with_policy(Some(seller), &policy)
                    })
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

fn local_choice(
    req: &Request,
    sessions: &Sessions,
    mut available: impl FnMut(Gpu) -> bool,
) -> Option<Gpu> {
    let cached = req.session.as_ref().and_then(|id| sessions.get(id));
    // Unlike an explicit pin, a warm fallback must not idle the other card.
    if let Some(g) = cached.and_then(|a| a.fallback_gpu)
        && available(g)
    {
        return Some(g);
    }
    Gpu::ALL.into_iter().find(|&g| available(g))
}

type ModelKey = (Venue, ModelId);

fn key(m: &Market) -> ModelKey {
    (m.venue, m.model.clone())
}

fn shares_venue_rank(preference: VenuePreference, a: Venue, b: Venue) -> bool {
    match preference {
        VenuePreference::Unused => (a == Venue::UnusedMarket) == (b == Venue::UnusedMarket),
        VenuePreference::Surplus => (a == Venue::Surplus) == (b == Venue::Surplus),
        VenuePreference::None => true,
    }
}

#[derive(Debug, Default)]
struct Cloud {
    beat: Option<Heartbeat>,
    supply: BTreeMap<ModelKey, Supply>,
    ejected: BTreeMap<ModelKey, Millis>,
    pacing: [Millis; Venue::ALL.len()],
    credits: [Millis; Venue::ALL.len()],
    recovery: [Recovery; Venue::ALL.len()],
}

impl Cloud {
    fn heartbeat(&self, book: Book) -> Option<&Heartbeat> {
        let beat = self.beat.as_ref()?;
        match book {
            Book::Auto => Some(beat),
            Book::Main => beat.main(),
        }
    }

    fn markets<'a>(
        &'a self,
        book: Book,
        now: Millis,
        req: &'a Request,
    ) -> impl Iterator<Item = (&'a Market, &'a Arc<Route>)> {
        self.heartbeat(book)
            .into_iter()
            .flat_map(move |b| b.routes(now))
            .filter(move |(m, _)| {
                req.accepts(m)
                    && (req.independent_credits & m.venue.bit() != 0
                        || self.credits[m.venue.index()] <= now)
                    && !self.ejected.get(&key(m)).is_some_and(|&end| now < end)
            })
    }

    fn choice<'a>(
        &'a self,
        now: Millis,
        req: &'a Request,
        sessions: &'a Sessions,
        probing: u8,
    ) -> Option<Choice<'a>> {
        if !Core::cloud_allowed(req) {
            return None;
        }
        Book::for_lane(req.lane)
            .iter()
            .find_map(|&book| self.choice_from(book, now, req, sessions, probing))
    }

    fn choice_from<'a>(
        &'a self,
        book: Book,
        now: Millis,
        req: &'a Request,
        sessions: &'a Sessions,
        probing: u8,
    ) -> Option<Choice<'a>> {
        let policy = self.heartbeat(book)?.policy();
        let routes = || {
            self.markets(book, now, req)
                .filter(|(m, _)| {
                    self.pacing[m.venue.index()] <= now && probing & m.venue.bit() == 0
                })
                .filter_map(|(m, route)| match self.supply.get(&key(m)) {
                    Some(supply) => supply.for_book(book).map(|(m, r)| (m, r)),
                    None => Some((m, route)),
                })
        };
        if let Some(previous) = req.retry_after.as_ref()
            && let Some((tried_book, model)) = req.models.last()
            && *tried_book == book
            && let Some((market, route)) = routes().find(|(m, _)| key(m) == *model)
        {
            let retry_policy = RoutingPolicy {
                seller_affinity: true,
                ..*policy
            };
            let preferred = market
                .sellers
                .iter()
                .find(|s| s.id != *previous)
                .filter(|s| route.ids().next() != Some(&s.id))
                .map(|s| (market, &s.id, retry_policy));
            return Some(Choice::Cloud {
                book,
                route,
                preferred,
            });
        }
        let mut eligible = routes().filter(|(m, _)| !req.models.contains(&(book, key(m))));
        let best = eligible.next()?;
        let cached = if policy.reuse {
            req.session.as_ref().and_then(|id| sessions.get(id))
        } else {
            None
        };
        if let Some((cached_book, model, seller)) = cached.and_then(|a| a.cloud.as_ref())
            && *cached_book == book
            && let Some((market, route)) = std::iter::once(best)
                .chain(eligible)
                .take_while(|(m, _)| {
                    shares_venue_rank(policy.venue_preference, m.venue, best.0.venue)
                        && m.score == best.0.score
                        && (!policy.prefer_astra
                            || is_astra_63(&m.model) == is_astra_63(&best.0.model))
                })
                .find(|(m, _)| key(m) == *model)
        {
            let preferred = seller
                .as_ref()
                .filter(|s| policy.seller_affinity && route.ids().next() != Some(*s));
            return Some(Choice::Cloud {
                book,
                route,
                preferred: preferred.map(|s| (market, s, *policy)),
            });
        }
        Some(Choice::Cloud {
            book,
            route: best.1,
            preferred: None,
        })
    }

    fn could_wait(&self, now: Millis, req: &Request) -> bool {
        Book::for_lane(req.lane).iter().any(|&book| {
            self.markets(book, now, req).any(|(m, _)| {
                let model = (book, key(m));
                !req.models.contains(&model)
                    || (req.retry_after.is_some() && req.models.last() == Some(&model))
            })
        })
    }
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
        ready_venues: u8,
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
    blocked_venues: u8,
    independent_credits: u8,
    cloud_book: Book,
    models: Vec<(Book, ModelKey)>,
    throttles: [u8; Venue::ALL.len()],
    retry_after: Option<SellerId>,
    gpus: u8,
    probe_wave: Option<Arc<()>>,
    phase: Phase,
}

impl Request {
    fn accepts(&self, m: &Market) -> bool {
        self.blocked_venues & m.venue.bit() == 0
            && self.only.as_ref().is_none_or(|only| only == &m.model)
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct Card {
    pub busy: u8,
    pub down_until: Millis,
}

#[derive(Debug, Clone, Default)]
struct Affinity {
    cloud: Option<(Book, ModelKey, Option<SellerId>)>,
    committed_at_ms: i64,
    // A temporary local answer must not displace a session's cloud cache.
    fallback_gpu: Option<Gpu>,
}

#[derive(Debug)]
struct Sessions(hashlink::LruCache<String, Affinity, Hasher>);

impl Default for Sessions {
    fn default() -> Self {
        Self(hashlink::LruCache::with_hasher(
            MAX_SESSIONS,
            Hasher::default(),
        ))
    }
}

impl Sessions {
    fn get(&self, id: &SessionId) -> Option<&Affinity> {
        self.0.peek(&recovery::session_hash(id))
    }

    fn touch(&mut self, id: SessionId, change: impl FnOnce(&mut Affinity)) {
        let digest = recovery::session_hash(&id);
        if let Some(a) = self.0.get_mut(&digest) {
            change(a);
        } else {
            let mut a = Affinity::default();
            change(&mut a);
            self.0.insert(digest, a);
        }
    }

    fn remove(&mut self, id: &SessionId) {
        self.0.remove(&recovery::session_hash(id));
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct CloudFault {
    pub venue: Venue,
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
    pub credit_pauses: u64,
    pub spend: Spend,
}

#[derive(Debug, Default)]
struct Supply {
    blocked: BTreeMap<SellerId, Millis>,
    alternative: Option<(Market, Arc<Route>)>,
    main_alternative: Option<(Market, Arc<Route>)>,
}

impl Supply {
    fn build(
        beat: Option<&Heartbeat>,
        blocked: &BTreeMap<SellerId, Millis>,
        model: &ModelKey,
    ) -> Option<(Market, Arc<Route>)> {
        let beat = beat?;
        let market = beat.markets().iter().find(|m| key(m) == *model)?;
        let mut eligible = market.clone();
        eligible.sellers.retain(|s| !blocked.contains_key(&s.id));
        let route = eligible.route_with_policy(None, beat.policy())?;
        Some((eligible, Arc::new(route)))
    }

    fn refresh(&mut self, beat: Option<&Heartbeat>, model: &ModelKey) {
        self.alternative = Self::build(beat, &self.blocked, model);
        self.main_alternative = Self::build(beat.and_then(Heartbeat::main), &self.blocked, model);
    }

    fn for_book(&self, book: Book) -> Option<&(Market, Arc<Route>)> {
        match book {
            Book::Auto => self.alternative.as_ref(),
            Book::Main => self.main_alternative.as_ref(),
        }
    }
}

#[derive(Debug, Default)]
pub struct Core {
    // `None` restores the production `MAX_CLOUD` ceiling; a benchmark app may
    // opt into a different runtime cap within `MAX_CLOUD_CEILING`.
    cloud_cap: Option<usize>,
    no_local: bool,
    gated: bool,
    cloud: Cloud,
    recent_failures: VecDeque<CloudFault>,
    cards: [Card; 2],
    waiting: Queue,
    pending: [Option<RequestId>; Venue::ALL.len()],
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
struct Recovery {
    wave: Option<Arc<()>>,
    pending: Option<(RequestId, Millis)>,
}

enum Admission {
    Dispatch(Attempt, Book),
    Wait,
    Refuse(Refusal),
}

enum CloudFailure {
    SkipVenue,
    Throttled,
    SkipModel,
    Retry,
}

fn cloud_failure(cause: Cause) -> CloudFailure {
    match cause {
        Cause::Status(401..=403) => CloudFailure::SkipVenue,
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

    fn pending_count(&self) -> usize {
        self.pending.iter().flatten().count()
    }

    fn pending_mask(&self) -> u8 {
        Venue::ALL
            .into_iter()
            .filter(|v| self.pending[v.index()].is_some())
            .fold(0, |mask, v| mask | v.bit())
    }

    fn has_waiting(&self) -> bool {
        self.waiting.len() > self.pending_count()
    }

    pub fn venue_backlogged(&self, now: Millis, venue: Venue) -> bool {
        self.has_waiting()
            && self
                .waiting
                .select(CLOUD, |id| self.cloud_candidate(now, id, venue.bit()))
                .is_some()
    }

    pub fn needs_permit(&self) -> bool {
        self.gated
            && self.pending.contains(&None)
            && self.has_waiting()
            && self.cloud_busy < self.cloud_cap()
    }

    pub fn pause_cloud(&mut self, now: Millis, delay_ms: i64, out: &mut Vec<Effect>) {
        let end = now.after(delay_ms);
        for pause in &mut self.cloud.pacing {
            *pause = (*pause).max(end);
        }
        self.arm(end);
        self.wake(now, out);
    }

    pub fn venue_paused(&self, venue: Venue, now: Millis) -> bool {
        self.cloud.pacing[venue.index()] > now || self.credit_paused(venue, now)
    }

    pub fn credit_paused(&self, venue: Venue, now: Millis) -> bool {
        self.cloud.credits[venue.index()] > now
    }

    pub fn pause_venue(&mut self, venue: Venue, now: Millis, delay_ms: i64, out: &mut Vec<Effect>) {
        let end = now.after(delay_ms);
        let pause = &mut self.cloud.pacing[venue.index()];
        *pause = (*pause).max(end);
        self.arm(end);
        self.wake(now, out);
    }

    pub fn pause_venue_credits(
        &mut self,
        venue: Venue,
        now: Millis,
        delay_ms: i64,
        out: &mut Vec<Effect>,
    ) {
        let end = now.after(delay_ms);
        let pause = &mut self.cloud.credits[venue.index()];
        if *pause <= now && end > now {
            self.ledger.credit_pauses = self.ledger.credit_pauses.saturating_add(1);
        }
        *pause = (*pause).max(end);
        self.arm(end);
        let stranded: Vec<_> = self
            .waiting
            .iter()
            .copied()
            .filter(|id| {
                self.requests.get(id).is_some_and(|r| {
                    matches!(r.phase, Phase::Waiting { .. })
                        && Self::cloud_allowed(r)
                        && !self.could_wait(now, r)
                })
            })
            .collect();
        for id in stranded {
            if let Some(req) = self.requests.remove(&id) {
                self.waiting.cancel(&req.root, id);
                self.refuse(id, Refusal::Exhausted, out);
            }
        }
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
        self.arm(until);
        let recovery = &mut self.cloud.recovery[route.venue.index()];
        recovery.wave = Some(Arc::new(()));
        let model = &(route.venue, route.model.clone());
        let pause = &mut self.cloud.pacing[route.venue.index()];
        if self.cloud.supply.len() >= MAX_PENALTIES && !self.cloud.supply.contains_key(model) {
            *pause = (*pause).max(until);
        } else {
            let supply = self.cloud.supply.entry(model.clone()).or_default();
            let named = seller.filter(|id| route.serves(id));
            let mut changed = false;
            for id in route.ids().filter(|id| named.is_none_or(|s| s == *id)) {
                if let Some(end) = supply.blocked.get_mut(id) {
                    *end = (*end).max(until);
                } else if supply.blocked.len() < MAX_PENALTIES {
                    supply.blocked.insert(id.clone(), until);
                    changed = true;
                } else {
                    *pause = (*pause).max(until);
                }
            }
            if changed {
                self.ledger.supply_cooldowns = self.ledger.supply_cooldowns.saturating_add(1);
                supply.refresh(self.cloud.beat.as_ref(), model);
            }
        }
        self.wake(now, out);
    }

    fn probing(&self, now: Millis) -> u8 {
        Venue::ALL.into_iter().filter(|v| matches!(self.cloud.recovery[v.index()].pending, Some((id, until))
            if now < until && self.requests.get(&id).is_some_and(|r| matches!(&r.phase, Phase::Trying(Attempt::Cloud(route)) if route.venue == *v))))
            .fold(0, |mask, v| mask | v.bit())
    }

    fn cloud_candidate(
        &self,
        now: Millis,
        id: RequestId,
        ready_venues: u8,
    ) -> Option<(Millis, Choice<'_>)> {
        let req = self.requests.get(&id)?;
        let since = req.phase.eligible(now)?;
        Some((
            since,
            self.cloud
                .choice(now, req, &self.sessions, self.probing(now) | !ready_venues)?,
        ))
    }

    fn ready_to_grant(&self, now: Millis) -> bool {
        self.needs_permit() && self.cloud.pacing.iter().any(|&end| end <= now)
    }

    pub fn can_grant_cloud(&self, now: Millis) -> bool {
        self.ready_to_grant(now)
            && self
                .waiting
                .select(CLOUD, |id| {
                    self.cloud_candidate(now, id, !self.pending_mask())
                })
                .is_some()
    }

    pub fn grant_cloud(&mut self, now: Millis, out: &mut Vec<Effect>) -> bool {
        self.grant_cloud_ready(now, u8::MAX, out)
    }

    pub fn grant_cloud_ready(
        &mut self,
        now: Millis,
        ready_venues: u8,
        out: &mut Vec<Effect>,
    ) -> bool {
        let ready_venues = ready_venues & !self.pending_mask();
        if ready_venues == 0 || !self.ready_to_grant(now) {
            return false;
        }
        let Some((id, _, (since, choice))) = self
            .waiting
            .select(CLOUD, |id| self.cloud_candidate(now, id, ready_venues))
        else {
            return false;
        };
        let book = choice.book();
        let Attempt::Cloud(route) = choice.dispatch() else {
            return false;
        };
        let Some(req) = self.requests.get_mut(&id) else {
            return false;
        };
        self.pending[route.venue.index()] = Some(id);
        req.cloud_book = book;
        req.phase = Phase::Granted {
            ready_venues,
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
        let Phase::Granted {
            since,
            route,
            ready_venues,
        } = &req.phase
        else {
            return false;
        };
        if now.since(*since) >= WAIT_LIMIT_MS {
            return false;
        }
        let Some(Choice::Cloud {
            book,
            route: current,
            preferred,
        }) = self
            .cloud
            .choice(now, req, &self.sessions, self.probing(now) | !*ready_venues)
        else {
            return false;
        };
        if book != req.cloud_book {
            return false;
        }
        if !Arc::ptr_eq(route, current) || preferred.is_some() {
            let Attempt::Cloud(updated) = Choice::Cloud {
                book,
                route: current,
                preferred,
            }
            .dispatch() else {
                return false;
            };
            if updated != *route {
                return false;
            }
        }
        let venue = route.venue;
        let attempt = Attempt::Cloud(Arc::clone(route));
        let Some(req) = self.requests.get_mut(&id) else {
            return false;
        };
        self.waiting.start(&req.root, id);
        self.pending[venue.index()] = None;
        req.phase = Phase::Trying(attempt);
        let recovery = &mut self.cloud.recovery[venue.index()];
        req.probe_wave.clone_from(&recovery.wave);
        if req.probe_wave.is_some() {
            let until = now.after(2_000);
            recovery.pending = Some((id, until));
            self.arm(until);
        }
        self.ledger.cloud = self.ledger.cloud.saturating_add(1);
        true
    }

    pub fn revoke_cloud(&mut self, now: Millis, id: RequestId, out: &mut Vec<Effect>) {
        let Some(req) = self.requests.get_mut(&id) else {
            return;
        };
        let Phase::Granted {
            since, ref route, ..
        } = req.phase
        else {
            return;
        };
        self.cloud_busy -= 1;
        self.pending[route.venue.index()] = None;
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
        for (model, supply) in &mut self.cloud.supply {
            supply.refresh(Some(&beat), model);
        }
        // A route disappears when either book goes stale.
        for market in heartbeats(&beat).flat_map(|b| b.markets()) {
            self.arm(market.book.after(TTL_MS));
        }
        let previous = self.cloud.beat.replace(beat);
        self.wake(now, out);
        previous
    }

    /// Deterministic reducer: the shell supplies time and events and executes the
    /// emitted effects. Reuse owned state and output storage, never copy the book.
    pub fn step(&mut self, now: Millis, input: Input, out: &mut Vec<Effect>) {
        match input {
            Input::Books(beat) => drop(self.replace_books(now, beat, out)),
            Input::SessionEnded(session) => {
                self.sessions.remove(&session);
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
            Input::Committed { id, seller } => self.committed(now, id, seller),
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
                    blocked_venues: a.blocked_venues,
                    independent_credits: a.independent_credits,
                    budget,
                    cloud_book: Book::Auto,
                    models: Vec::new(),
                    throttles: [0; Venue::ALL.len()],
                    retry_after: None,
                    gpus: 0,
                    probe_wave: None,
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
        !Book::for_lane(req.lane).is_empty()
            && req.models.len() + req.throttles.into_iter().map(usize::from).sum::<usize>()
                < MAX_TRIED
    }

    fn cloud_choice<'a>(&'a self, now: Millis, req: &'a Request) -> Option<Choice<'a>> {
        self.cloud
            .choice(now, req, &self.sessions, self.probing(now))
    }

    fn next_attempt<'a>(&'a self, now: Millis, req: &'a Request) -> Option<Choice<'a>> {
        if let Lane::Pinned(gpu) = req.lane {
            return self.available(now, req, gpu).then_some(Choice::Local(gpu));
        }
        let local = || {
            local_choice(req, &self.sessions, |g| self.available(now, req, g)).map(Choice::Local)
        };
        if req.lane == Lane::Economy
            && let Some(choice) = local()
        {
            return Some(choice);
        }
        if self.cloud_busy < self.cloud_cap()
            && let Some(choice) = self.cloud_choice(now, req)
        {
            return (!self.gated).then_some(choice);
        }
        local()
    }

    fn admission(&self, now: Millis, req: &Request) -> Admission {
        if let Some(choice) = self.next_attempt(now, req) {
            let book = choice.book();
            Admission::Dispatch(choice.dispatch(), book)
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
            Admission::Dispatch(attempt, book) => self.launch(id, attempt, book, out),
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

    fn launch(&mut self, id: RequestId, attempt: Attempt, book: Book, out: &mut Vec<Effect>) {
        let Some(req) = self.requests.get_mut(&id) else {
            return;
        };
        req.cloud_book = book;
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
            || (Self::cloud_allowed(req) && self.cloud.could_wait(now, req))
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
        let probing = self.probing(now);
        let cloud = !self.gated
            && self.cloud.beat.as_ref().is_some_and(|beat| {
                heartbeats(beat)
                    .flat_map(|b| b.routes(now))
                    .any(|(m, _)| self.cloud.pacing[m.venue.index()] <= now)
            });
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
                cloud,
                cloud_busy,
                gated,
                no_local,
                cloud_cap: cap,
                ..
            } = self;
            let (found, dead) = waiting.sweep_select(dead_roots, free, |id| {
                let req = requests.get(&id)?;
                req.phase.eligible(now)?;
                match &req.lane {
                    Lane::Pinned(g) => (card_open[g.index()] > 0
                        && available_fields(cards, *no_local, now, req, *g))
                    .then_some((Attempt::Local(*g), Book::Auto)),
                    _ => {
                        let local = || {
                            local_choice(req, sessions, |g| {
                                card_open[g.index()] > 0
                                    && usable_fields(cards, *no_local, now, req, g)
                            })
                            .map(|g| (Attempt::Local(g), Book::Auto))
                        };
                        if req.lane == Lane::Economy
                            && let Some(choice) = local()
                        {
                            return Some(choice);
                        }
                        // Mirrors `next_attempt`'s cloud branch exactly: if a
                        // cloud route exists under the capacity conditions,
                        // gated mode waits for a permit (None) and open mode
                        // dispatches it; with no route, both fall through to
                        // the local scan.
                        if *cloud_busy < cap.unwrap_or(MAX_CLOUD)
                            && let Some(choice) = cloud.choice(now, req, sessions, probing)
                        {
                            return if *gated {
                                None
                            } else {
                                let book = choice.book();
                                Some((choice.dispatch(), book))
                            };
                        }
                        local()
                    }
                }
            });
            dead_roots = dead;
            let Some((id, index, (attempt, book))) = found else {
                break;
            };
            match attempt {
                Attempt::Local(g) => card_open[g.index()] -= 1,
                Attempt::Cloud(_) => cloud_open -= 1,
            }
            let root = self.requests[&id].root.clone();
            self.waiting.sweep_grant(&root, index);
            self.launch(id, attempt, book, out);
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
        let bans = self.cloud.ejected.values().copied();
        let blocks = self
            .cloud
            .supply
            .values()
            .flat_map(|s| s.blocked.values().copied());
        let stale = self
            .cloud
            .beat
            .iter()
            .flat_map(heartbeats)
            .flat_map(|b| b.markets())
            .map(|m| m.book.after(TTL_MS));
        // Permits stop waiting on an unproven start when this passes.
        let probe = self
            .cloud
            .recovery
            .iter()
            .filter_map(|r| r.pending.map(|(_, until)| until));
        waits
            .chain(cards)
            .chain(bans)
            .chain(blocks)
            .chain(stale)
            .chain(probe)
            .chain(self.cloud.pacing)
            .chain(self.cloud.credits)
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
                let model = (req.cloud_book, (route.venue, route.model.clone()));
                match cloud_failure(cause) {
                    CloudFailure::SkipModel
                        if route.venue == Venue::UnusedMarket && cause == Cause::Status(400) =>
                    {
                        req.blocked_venues |= route.venue.bit()
                    }
                    CloudFailure::Throttled
                        if req.throttles[route.venue.index()] < MAX_THROTTLE_RETRIES =>
                    {
                        req.throttles[route.venue.index()] += 1;
                        if req.models.last() == Some(&model) {
                            req.retry_after = first.cloned();
                        }
                    }
                    CloudFailure::SkipVenue | CloudFailure::Throttled => {
                        req.blocked_venues |= route.venue.bit()
                    }
                    failure => {
                        if matches!(failure, CloudFailure::Retry) && !req.models.contains(&model) {
                            req.retry_after = seller.as_ref().or(first).cloned();
                        }
                        req.models.push(model);
                    }
                }
                if self.recent_failures.len() == RECENT_FAILURES {
                    self.recent_failures.pop_front();
                }
                self.recent_failures.push_back(CloudFault {
                    venue: route.venue,
                    at: now,
                    model: route.model.clone(),
                    cause,
                    seller,
                    first_choice: first.cloned(),
                });
            }
            Attempt::Local(g) => {
                self.release(Some(g));
                if matches!(
                    cause,
                    Cause::Connect | Cause::Timeout | Cause::Status(429) | Cause::Stream
                ) {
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
        let Some(req) = self.requests.get(&id) else {
            return;
        };
        let Phase::Trying(Attempt::Cloud(route)) = &req.phase else {
            return;
        };
        let route = Arc::clone(route);
        let book = req.cloud_book;
        let seller = seller.filter(|s| route.serves(s));
        self.audit(&route, seller, usage, book, out);
    }

    fn forgive(&mut self, beat: &Heartbeat) {
        for book in heartbeats(beat) {
            for market in book.markets() {
                if self
                    .cloud
                    .ejected
                    .get(&key(market))
                    .is_some_and(|&until| book.at.since(until) > -EJECT_MAX_MS)
                {
                    self.cloud.ejected.remove(&key(market));
                }
            }
        }
    }

    fn committed(&mut self, now: Millis, id: RequestId, seller: Option<SellerId>) {
        let Some(req) = self.requests.get_mut(&id) else {
            return;
        };
        let Phase::Trying(attempt) = &req.phase else {
            return;
        };
        if let Attempt::Cloud(route) = attempt
            && let Some(probe) = req.probe_wave.take()
            && let Some(wave) = &self.cloud.recovery[route.venue.index()].wave
            && Arc::ptr_eq(&probe, wave)
        {
            self.cloud.recovery[route.venue.index()] = Recovery::default();
        }
        let seller = match attempt {
            Attempt::Cloud(route) => seller.filter(|s| route.serves(s)),
            Attempt::Local(_) => None,
        };
        if let Some(session) = req.session.take() {
            let book = req.cloud_book;
            self.sessions.touch(session, |a| {
                match attempt {
                    Attempt::Cloud(route) => {
                        a.committed_at_ms = now.get();
                        let previous = a
                            .cloud
                            .take()
                            .filter(|(old_book, old, _)| {
                                *old_book == book && old.0 == route.venue && old.1 == route.model
                            })
                            .and_then(|(_, _, prior)| prior);
                        a.cloud = Some((
                            book,
                            (route.venue, route.model.clone()),
                            seller.clone().or(previous),
                        ));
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
        let book = req.cloud_book;
        match (req.phase, usage) {
            (
                Phase::Streaming {
                    attempt: Attempt::Cloud(route),
                    seller,
                },
                Some(u),
            ) => {
                self.audit(&route, seller, u, book, out);
            }
            (Phase::Trying(Attempt::Cloud(route)), Some(u)) => {
                self.audit(&route, None, u, book, out)
            }
            _ => (),
        }
        self.release(gpu);
        self.wake(now, out);
    }

    fn audit(
        &mut self,
        route: &Route,
        seller: Option<SellerId>,
        u: Usage,
        book: Book,
        out: &mut Vec<Effect>,
    ) {
        let Some(charged) = u.charged.or_else(|| {
            (route.venue == Venue::UnusedMarket).then(|| {
                Spend::of(u.prompt, route.input_of(seller.as_ref()))
                    .plus(Spend::of(u.completion, route.output))
            })
        }) else {
            return;
        };
        self.ledger.spend = self.ledger.spend.plus(charged);
        let output_cap = match book {
            Book::Auto => CAP,
            Book::Main => MAIN_CAP,
        };
        let limit = Spend::of(u.prompt, route.input_of(seller.as_ref()))
            .plus(Spend::of(u.completion, output_cap));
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
        if let Phase::Granted { ref route, .. } = req.phase {
            self.pending[route.venue.index()] = None;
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
        self.cloud.ejected.retain(|_, until| now < *until);
        self.cloud.supply.retain(|model, supply| {
            let before = supply.blocked.len();
            supply.blocked.retain(|_, until| now < *until);
            if supply.blocked.is_empty() {
                return false;
            }
            if supply.blocked.len() != before {
                supply.refresh(self.cloud.beat.as_ref(), model);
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
                    || matches!(&r.phase, Phase::Granted { route, .. } if self.pending[route.venue.index()] == Some(*id))
            })
        });
        if queued + self.pending_count() != self.waiting.len() || !listed {
            return Err(Violation::Queue);
        }
        let local: usize = self.cards.iter().map(|c| usize::from(c.busy)).sum();
        let bounded = self.requests.len() <= MAX_INFLIGHT
            && self.cloud_busy <= self.cloud_cap()
            && queued + local + self.cloud_busy == self.requests.len()
            && self.waiting.len() <= MAX_WAITING
            && self.sessions.0.len() <= MAX_SESSIONS
            && self.cloud.ejected.len() <= MAX_PENALTIES
            && self.cloud.supply.len() <= MAX_PENALTIES;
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

    fn plan(&self, now: Millis, lane: Lane, book: Book) -> Vec<Arc<Route>> {
        let probe = Request {
            blocked_venues: 0,
            independent_credits: 0,
            root: None,
            session: None,
            lane,
            only: None,
            budget: Tokens::new(0),
            cloud_book: book,
            models: Vec::new(),
            throttles: [0; Venue::ALL.len()],
            retry_after: None,
            gpus: 0,
            probe_wave: None,
            phase: Phase::Waiting {
                since: now,
                ready: true,
            },
        };
        (0..3)
            .scan(probe, |probe, _| {
                let Choice::Cloud { route, .. } =
                    self.cloud
                        .choice_from(book, now, probe, &self.sessions, 0)?
                else {
                    return None;
                };
                let route = Arc::clone(route);
                probe
                    .models
                    .push((book, (route.venue, route.model.clone())));
                Some(route)
            })
            .collect()
    }

    pub fn status(&self, now: Millis) -> Status {
        let plan = self.plan(now, Lane::Auto, Book::Auto);
        let main_plan = self.plan(now, Lane::Main, Book::Main);
        let ejected_by_venue: Vec<_> = self
            .cloud
            .ejected
            .iter()
            .filter(|(_, until)| now < **until)
            .map(|((venue, model), &until)| (*venue, model.clone(), until))
            .collect();
        let supply_paused_by_venue: Vec<_> = self
            .cloud
            .supply
            .iter()
            .filter(|(_, supply)| supply.alternative.is_none())
            .filter_map(|((venue, model), supply)| {
                let end = supply.blocked.values().filter(|&&end| now < end).min()?;
                Some((*venue, model.clone(), *end))
            })
            .collect();
        Status {
            no_local: self.no_local,
            plan,
            main_plan,
            venue_paused: Venue::ALL
                .into_iter()
                .map(|v| (v, self.cloud.pacing[v.index()]))
                .filter(|(_, end)| *end > now)
                .collect(),
            credit_paused: Venue::ALL
                .into_iter()
                .map(|v| (v, self.cloud.credits[v.index()]))
                .filter(|(_, end)| *end > now)
                .collect(),
            local: self.cloud.beat.as_ref().map(|b| b.local.to_string()),
            books_at: self.cloud.beat.as_ref().map(|b| b.at),
            cards: self.cards,
            waiting: self.waiting.len().saturating_sub(self.pending_count()),
            waiting_roots: self.waiting.roots(),
            cloud_busy: self.cloud_busy,
            cloud_limit: self.cloud_cap(),
            inflight: self.requests.len(),
            ejected: ejected_by_venue
                .iter()
                .map(|(_, model, until)| (model.clone(), *until))
                .collect(),
            supply_paused: supply_paused_by_venue
                .iter()
                .map(|(_, model, until)| (model.clone(), *until))
                .collect(),
            ejected_by_venue,
            supply_paused_by_venue,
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
    pub main_plan: Vec<Arc<Route>>,
    pub local: Option<String>,
    pub books_at: Option<Millis>,
    pub cards: [Card; 2],
    pub waiting: usize,
    pub waiting_roots: usize,
    pub cloud_busy: usize,
    pub cloud_limit: usize,
    pub inflight: usize,
    pub venue_paused: Vec<(Venue, Millis)>,
    pub credit_paused: Vec<(Venue, Millis)>,
    pub ejected_by_venue: Vec<(Venue, ModelId, Millis)>,
    pub supply_paused_by_venue: Vec<(Venue, ModelId, Millis)>,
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
        domain::{Micro, Score, Tps},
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

    fn lane_books(auto: &[(&str, f64)], main: &[(&str, f64)]) -> Heartbeat {
        let main = beat(main);
        beat(auto).with_main(main.markets().to_vec(), RoutingPolicy::default())
    }

    fn arrive(id: u64, session: &str, lane: Lane) -> Input {
        Input::Arrive(Arrival {
            blocked_venues: 0,
            independent_credits: 0,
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

    fn dual() -> Heartbeat {
        let books = beat(&[("same", 50.0)]);
        let first = books.markets()[0].clone();
        let mut second = first.clone();
        second.venue = Venue::UnusedMarket;
        Heartbeat::new(T0, books.local, vec![first, second])
    }

    fn routed(out: &[Effect]) -> Arc<Route> {
        let [
            Effect::Dispatch {
                dispatch:
                    Dispatch {
                        attempt: Attempt::Cloud(route),
                        ..
                    },
                ..
            },
        ] = out
        else {
            panic!("{out:?}")
        };
        Arc::clone(route)
    }

    #[test]
    fn same_model_retries_and_skips_are_venue_scoped() {
        for code in [400, 401, 402, 403, 429, 503] {
            let mut c = Core::cloud_only();
            run(&mut c, T0, Input::Books(dual()));
            let Input::Arrive(mut a) = arrive(1, "s", Lane::Auto) else {
                unreachable!()
            };
            a.only = ModelId::try_from("same").ok();
            let id = a.id;
            let mut route = routed(&run(&mut c, T0, Input::Arrive(a)));
            let repeats = match code {
                429 => 6,
                503 => 2,
                _ => 1,
            };
            for venue in [Venue::UnusedMarket, Venue::Surplus] {
                for n in 1..=repeats {
                    assert_eq!(route.venue, venue);
                    let out = run(
                        &mut c,
                        T0,
                        Input::Failed {
                            id,
                            cause: Cause::Status(code),
                            seller: None,
                        },
                    );
                    assert_eq!(c.status(T0).recent_failures.back().unwrap().venue, venue);
                    if venue == Venue::Surplus && n == repeats {
                        assert_eq!(target(&out), ["1:Exhausted"]);
                    } else {
                        route = routed(&out);
                    }
                }
            }
        }
    }

    #[test]
    fn surplus_auth_or_credit_failure_can_switch_to_new_unused_supply() {
        for code in [401, 402] {
            let mut c = Core::cloud_only();
            run(&mut c, T0, Input::Books(beat(&[("same", 50.0)])));
            let first = routed(&run(&mut c, T0, arrive(1, "s", Lane::Auto)));
            assert_eq!(first.venue, Venue::Surplus);
            run(&mut c, T0, Input::Books(dual()));
            let out = run(
                &mut c,
                T0,
                Input::Failed {
                    id: RequestId::new(1),
                    cause: Cause::Status(code),
                    seller: None,
                },
            );
            assert_eq!(routed(&out).venue, Venue::UnusedMarket);
        }
    }

    #[test]
    fn pressure_matches_permit_masks_and_does_not_consume_grants() {
        let mut core = Core::paced(true);
        run(&mut core, T0, Input::Books(dual()));
        for id in 1..=3 {
            run(&mut core, T0.after(id as i64), arrive(id, "s", Lane::Auto));
        }
        let now = T0.after(10);
        let paused = core.pressure(now, 0);
        assert_eq!(paused.reasons["venue_pacing"], 3);
        assert_eq!((paused.p50_ms, paused.p95_ms, paused.oldest_ms), (8, 9, 9));
        assert_eq!(core.pressure(now, u8::MAX).eligible_idle_slots, 2);
        let mut out = Vec::new();
        assert!(core.grant_cloud_ready(now, Venue::Surplus.bit(), &mut out));
        let pressure = core.pressure(now, Venue::Surplus.bit());
        assert_eq!(pressure.reasons["pending_grant"], 2);
        assert_eq!(pressure.pending_grants, 1);
        assert_eq!(pressure.eligible_idle_slots, 0);
        let available = core.pressure(now, u8::MAX);
        assert_eq!(available.reasons["dispatch_ready"], 2);
        assert_eq!(available.eligible_idle_slots, 1);
        assert!(core.start_cloud(now, RequestId::new(1)));
        core.check().unwrap();
    }

    #[test]
    fn stalled_grant_does_not_reserve_the_other_venue() {
        for cancel in [false, true] {
            let mut core = Core::paced(true);
            run(&mut core, T0, Input::Books(dual()));
            for id in 1..=3 {
                run(&mut core, T0, arrive(id, "s", Lane::Auto));
            }
            let first = RequestId::new(1);
            let second = RequestId::new(2);
            let mut out = Vec::new();
            assert!(core.grant_cloud_ready(T0, Venue::UnusedMarket.bit(), &mut out));
            assert!(!core.grant_cloud_ready(T0, Venue::UnusedMarket.bit(), &mut out));
            out.clear();
            assert!(core.grant_cloud(T0, &mut out));
            assert_eq!(routed(&out).venue, Venue::Surplus);
            assert!(!core.grant_cloud(T0, &mut out));
            core.check().unwrap();
            assert_eq!(core.status(T0).waiting, 1);
            assert!(core.start_cloud(T0, second));
            if cancel {
                run(&mut core, T0, Input::Cancelled { id: first });
            } else {
                core.pause_venue(Venue::UnusedMarket, T0, 500, &mut out);
                assert!(!core.start_cloud(T0, first));
                core.revoke_cloud(T0, first, &mut out);
            }
            core.check().unwrap();
            assert_eq!(core.status(T0).cloud_busy, 1);
            assert!(core.grant_cloud(T0, &mut out));
            assert!(core.start_cloud(T0, if cancel { RequestId::new(3) } else { first }));
        }
    }

    #[test]
    fn slow_probe_commit_releases_only_its_own_supply_wave() {
        for newer_failure in [false, true] {
            let mut core = Core::paced(true);
            run(
                &mut core,
                T0,
                Input::Books(beat(&[("a", 50.0), ("b", 40.0)])),
            );
            let failed = core.status(T0).plan[0].clone();
            core.pause_supply(T0, &failed, None, 30_000, &mut Vec::new());
            for id in 1..=3 {
                run(&mut core, T0, arrive(id, "s", Lane::Auto));
            }
            for (id, now) in [(1, T0), (2, T0.after(2_000))] {
                let mut out = Vec::new();
                assert!(core.grant_cloud(now, &mut out));
                assert_ne!(routed(&out).model, failed.model);
                assert!(core.start_cloud(now, RequestId::new(id)));
                assert!(!core.can_grant_cloud(now.after(1_999)));
            }
            let now = T0.after(3_304);
            if newer_failure {
                core.pause_supply(now, &failed, None, 30_000, &mut Vec::new());
            }
            run(
                &mut core,
                now,
                Input::Committed {
                    id: RequestId::new(1),
                    seller: None,
                },
            );
            assert_eq!(core.can_grant_cloud(now), !newer_failure);
            assert!(core.can_grant_cloud(T0.after(4_000)));
        }
    }

    #[test]
    fn ready_mask_and_pauses_are_rechecked_before_start() {
        let mut c = Core::paced(true);
        run(&mut c, T0, Input::Books(dual()));
        let id = RequestId::new(1);
        run(&mut c, T0, arrive(1, "s", Lane::Auto));
        let mut out = Vec::new();
        assert!(c.grant_cloud_ready(T0, Venue::UnusedMarket.bit(), &mut out));
        assert_eq!(routed(&out).venue, Venue::UnusedMarket);
        assert!(c.start_cloud(T0, id));
        run(
            &mut c,
            T0,
            Input::Failed {
                id,
                cause: Cause::Timeout,
                seller: None,
            },
        );
        out.clear();
        assert!(c.grant_cloud(T0, &mut out));
        assert_eq!(routed(&out).venue, Venue::UnusedMarket);
        c.pause_venue_credits(Venue::UnusedMarket, T0, CREDIT_PAUSE_MS, &mut out);
        assert!(!c.start_cloud(T0, id));
        c.revoke_cloud(T0, id, &mut out);
        c.pause_venue(Venue::Surplus, T0, 10, &mut out);
        assert!(!c.can_grant_cloud(T0));
        assert_eq!(c.alarm(), Some(T0.after(10)));
        run(&mut c, T0.after(10), Input::Tick);
        out.clear();
        assert!(c.grant_cloud(T0.after(10), &mut out));
        assert_eq!(routed(&out).venue, Venue::Surplus);
        assert!(c.start_cloud(T0.after(10), id));
    }

    #[test]
    fn independent_funding_bypasses_only_its_own_shared_credit_pause() {
        for gated in [true, false] {
            let mut c = if gated {
                Core::paced(true)
            } else {
                Core::cloud_only()
            };
            run(&mut c, T0, Input::Books(dual()));
            let Input::Arrive(mut a) = arrive(1, "s", Lane::Auto) else {
                unreachable!()
            };
            a.independent_credits = Venue::UnusedMarket.bit();
            let id = a.id;
            let mut out = Vec::new();
            c.pause_cloud(T0, 10, &mut out);
            assert!(run(&mut c, T0, Input::Arrive(a)).is_empty());
            for venue in Venue::ALL {
                c.pause_venue_credits(venue, T0, CREDIT_PAUSE_MS, &mut out);
            }
            assert!(out.is_empty());
            assert!(c.holds(id));
            assert!(!c.can_grant_cloud(T0));
            let now = T0.after(10);
            out = run(&mut c, now, Input::Tick);
            assert!(c.status(now).plan.is_empty());
            assert_eq!(
                target(&run(&mut c, now, arrive(2, "shared", Lane::Auto))),
                ["2:Exhausted"]
            );
            if gated {
                assert!(c.can_grant_cloud(now));
                assert!(!c.grant_cloud_ready(now, Venue::Surplus.bit(), &mut out));
                assert!(c.grant_cloud_ready(now, Venue::UnusedMarket.bit(), &mut out));
                assert!(c.start_cloud(now, id));
            }
            assert_eq!(routed(&out).venue, Venue::UnusedMarket);
            assert_eq!(c.check(), Ok(()));
        }
    }

    #[test]
    fn credits_alone_never_keep_blocked_requests_waiting() {
        let mut c = Core::paced(true);
        run(&mut c, T0, Input::Books(dual()));
        let Input::Arrive(mut a) = arrive(1, "s", Lane::Auto) else {
            unreachable!()
        };
        a.blocked_venues = Venue::Surplus.bit();
        run(&mut c, T0, Input::Arrive(a.clone()));
        let mut out = Vec::new();
        c.pause_venue_credits(Venue::UnusedMarket, T0, CREDIT_PAUSE_MS, &mut out);
        assert_eq!(target(&out), ["1:Exhausted"]);
        assert_eq!(target(&run(&mut c, T0, Input::Arrive(a))), ["1:Exhausted"]);
        let status = c.status(T0);
        assert_eq!(status.ledger.credit_pauses, 1);
        assert_eq!(
            status.credit_paused,
            [(Venue::UnusedMarket, T0.after(CREDIT_PAUSE_MS))]
        );
        assert!(!c.credit_paused(Venue::UnusedMarket, T0.after(CREDIT_PAUSE_MS)));
    }

    #[test]
    fn supply_affinity_and_missing_charge_follow_the_actual_venue() {
        let mut c = Core::cloud_only();
        run(&mut c, T0, Input::Books(dual()));
        let id = RequestId::new(1);
        let usage = Some(Usage {
            prompt: Tokens::new(1_000_000),
            completion: Tokens::new(1_000_000),
            charged: None,
        });
        let first = routed(&run(&mut c, T0, arrive(1, "s", Lane::Auto)));
        run(&mut c, T0, Input::Finished { id, usage });
        assert_eq!(first.venue, Venue::UnusedMarket);
        let expected = first.max_input().get() + first.output.get();
        assert_eq!(c.ledger.spend.get(), expected);
        c.pause_supply(T0, &first, None, 1000, &mut Vec::new());
        let status = c.status(T0);
        assert_eq!(
            status.supply_paused_by_venue,
            [(Venue::UnusedMarket, first.model.clone(), T0.after(1000))]
        );
        assert_eq!(
            status.supply_paused,
            [(first.model.clone(), T0.after(1000))]
        );
        let second = routed(&run(&mut c, T0, arrive(1, "s", Lane::Auto)));
        assert_eq!(second.venue, Venue::Surplus);
        run(&mut c, T0, Input::Committed { id, seller: None });
        run(&mut c, T0, Input::Finished { id, usage });
        assert_eq!(c.ledger.spend.get(), expected);
        let now = T0.after(1000);
        run(&mut c, now, Input::Tick);
        assert_eq!(c.status(now).plan[0].venue, Venue::UnusedMarket);
        assert_eq!(
            routed(&run(&mut c, now, arrive(1, "s", Lane::Auto))).venue,
            Venue::UnusedMarket
        );
    }

    #[test]
    fn recovered_astra_supersedes_a_cached_equal_or_higher_score() {
        for score in [50.0, 60.0] {
            let mut c = Core::cloud_only();
            let books = beat(&[("gpt-6.3-astra", 50.0), ("aaa", score)]);
            run(&mut c, T0, Input::Books(books));
            let astra = routed(&run(&mut c, T0, arrive(1, "s", Lane::Auto)));
            assert_eq!(astra.model.as_str(), "gpt-6.3-astra");
            let id = RequestId::new(1);
            run(&mut c, T0, Input::Cancelled { id });
            c.pause_supply(T0, &astra, None, 1000, &mut Vec::new());
            assert_eq!(
                target(&run(&mut c, T0, arrive(1, "s", Lane::Auto))),
                ["1:aaa"]
            );
            run(&mut c, T0, Input::Committed { id, seller: None });
            run(&mut c, T0, Input::Finished { id, usage: None });
            let now = T0.after(1000);
            run(&mut c, now, Input::Tick);
            assert_eq!(
                target(&run(&mut c, now, arrive(2, "s", Lane::Auto))),
                ["2:gpt-6.3-astra"]
            );
        }
    }

    #[test]
    fn warmed_sessions_follow_live_sellers_and_upgrades_across_book_churn() {
        let market = |venue, model: &str, score: f64, offers: &[Offer]| {
            let mut m = Market::new(
                ModelId::try_from(model).unwrap(),
                Score::try_from(score).unwrap(),
                T0,
                offers,
                &Speeds::new(),
                T0,
            )
            .unwrap();
            m.venue = venue;
            m
        };
        let both = [offer("s1", 1_000), offer("s2", 2_000)];
        let astra = "gpt-6.3-astra";
        for venue in Venue::ALL {
            let mut c = Core::cloud_only();
            let base = market(venue, "base", 40.0, &both);
            let stronger = market(venue, "stronger", 60.0, &both);
            let fallback = market(venue, "fallback", 25.0, &both);
            let preferred = market(Venue::Surplus, astra, 25.0, &both);
            let tied = market(Venue::UnusedMarket, astra, 25.0, &both);
            let mut stale = base.clone();
            stale.book = T0.after(-TTL_MS);
            let mut next = 0;
            let mut round = |markets, expected: &Market, sticky: bool| {
                let books = Heartbeat::new(T0, Score::try_from(24.0).unwrap(), markets);
                run(&mut c, T0, Input::Books(books));
                for i in 0..128 {
                    next += 1;
                    let session = format!("session-{i}");
                    let id = RequestId::new(next);
                    let route = routed(&run(&mut c, T0, arrive(next, &session, Lane::Auto)));
                    assert_eq!(
                        (route.venue, &route.model),
                        (expected.venue, &expected.model)
                    );
                    let seller = &expected.sellers[i % expected.sellers.len()].id;
                    let first = if sticky {
                        seller
                    } else {
                        &expected.sellers[0].id
                    };
                    assert_eq!(route.ids().next(), Some(first), "{session} request {next}");
                    assert_eq!(route.ids().len(), expected.sellers.len());
                    assert!(route.serves(seller));
                    run(
                        &mut c,
                        T0,
                        Input::Committed {
                            id,
                            seller: Some(seller.clone()),
                        },
                    );
                    run(&mut c, T0, Input::Finished { id, usage: None });
                }
            };
            round(vec![base.clone()], &base, false);
            for _ in 0..8 {
                round(vec![base.clone()], &base, true);
                let single = market(venue, "base", 40.0, &both[..1]);
                round(vec![single.clone()], &single, true);
                round(vec![base.clone()], &base, false);
                let capped = market(
                    venue,
                    "base",
                    40.0,
                    &[offer("s1", 1_000), offer("s2", 50_001)],
                );
                round(vec![capped], &single, true);
                round(vec![base.clone()], &base, false);
            }
            round(vec![stale, fallback.clone()], &fallback, false);
            round(vec![base.clone(), fallback.clone()], &base, false);
            let expensive = market(venue, "base", 40.0, &[offer("s2", 50_001)]);
            round(vec![expensive, fallback.clone()], &fallback, false);
            round(vec![fallback, stronger.clone()], &stronger, false);
            let qualified = market(venue, astra, 25.0, &both);
            round(vec![stronger.clone(), qualified.clone()], &qualified, false);
            let below = market(venue, astra, 24.99, &both);
            round(vec![below, stronger.clone()], &stronger, false);
            round(vec![stronger.clone(), preferred.clone()], &preferred, false);
            round(vec![preferred, tied.clone()], &tied, false);
            round(vec![tied.clone(), stronger.clone()], &tied, true);
        }
    }

    #[test]
    fn ejection_applies_only_to_the_associated_venue() {
        let mut c = Core::cloud_only();
        run(&mut c, T0, Input::Books(dual()));
        let model = ModelId::try_from("same").unwrap();
        let until = T0.after(1_000);
        c.cloud
            .ejected
            .insert((Venue::Surplus, model.clone()), until);
        c.arm(until);
        let status = c.status(T0);
        assert_eq!(
            status.ejected_by_venue,
            [(Venue::Surplus, model.clone(), until)]
        );
        assert_eq!(status.ejected, [(model, until)]);
        assert_eq!(
            routed(&run(&mut c, T0, arrive(1, "s", Lane::Auto))).venue,
            Venue::UnusedMarket
        );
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
    fn failover_walks_score_ranked_models_meeting_aa_floor_within_five_cent_cap() {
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
            ["1:model-c"]
        );
        assert_eq!(target(&run(&mut c, T0, fail())), ["1:model-c"]);
        assert_eq!(target(&run(&mut c, T0, fail())), ["1:model-b"]);
        assert_eq!(target(&run(&mut c, T0, fail())), ["1:model-b"]);
        assert_eq!(target(&run(&mut c, T0, fail())), ["1:model-d"]);
        assert_eq!(target(&run(&mut c, T0, fail())), ["1:model-d"]);
        assert_eq!(target(&run(&mut c, T0, fail())), ["1:model-a"]);
        assert_eq!(target(&run(&mut c, T0, fail())), ["1:model-a"]);
        assert_eq!(target(&run(&mut c, T0, fail())), ["1:at-floor"]);
        assert_eq!(target(&run(&mut c, T0, fail())), ["1:at-floor"]);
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
        let session: SessionId = "s".parse().unwrap();
        assert_eq!(
            c.sessions
                .0
                .peek(&recovery::session_hash(&session))
                .unwrap()
                .committed_at_ms,
            T0.get()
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
        assert!(
            !c.cloud
                .ejected
                .contains_key(&(Venue::Surplus, kimi.clone()))
        );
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
            blocked_venues: 0,
            independent_credits: 0,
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
    fn unused_client_error_skips_the_venue_only_for_the_failed_request() {
        for other_venue in [false, true] {
            let mut c = Core::default();
            let books = beat(&[
                ("unused-best", 60.0),
                ("unused-second", 50.0),
                ("surplus-fallback", 40.0),
            ]);
            let mut markets = books.markets().to_vec();
            markets[0].venue = Venue::UnusedMarket;
            markets[1].venue = Venue::UnusedMarket;
            markets[2].venue = Venue::Surplus;
            if !other_venue {
                markets.truncate(2);
            }
            run(
                &mut c,
                T0,
                Input::Books(Heartbeat::new(T0, books.local, markets)),
            );
            assert_eq!(
                target(&run(&mut c, T0, arrive(1, "", Lane::Auto))),
                ["1:unused-best"]
            );
            let failed = run(
                &mut c,
                T0,
                Input::Failed {
                    id: RequestId::new(1),
                    cause: Cause::Status(400),
                    seller: None,
                },
            );
            assert_eq!(
                target(&failed),
                [if other_venue {
                    "1:surplus-fallback"
                } else {
                    "1:RTX 5090"
                }]
            );
            assert_eq!(
                target(&run(&mut c, T0, arrive(2, "", Lane::Auto))),
                ["2:unused-best"]
            );
        }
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
    fn heartbeat_policy_gates_session_reuse_and_seller_affinity() {
        let market = || {
            Market::new(
                ModelId::try_from("best").unwrap(),
                Score::try_from(50.0).unwrap(),
                T0,
                &[offer("s1", 1_000), offer("s2", 2_000)],
                &Speeds::new(),
                T0,
            )
            .unwrap()
        };
        for (reuse, seller_affinity, expected) in
            [(false, true, "s1"), (true, false, "s1"), (true, true, "s2")]
        {
            let mut c = Core::cloud_only();
            run(
                &mut c,
                T0,
                Input::Books(Heartbeat::new(
                    T0,
                    Score::try_from(24.0).unwrap(),
                    vec![market()],
                )),
            );
            let first = routed(&run(&mut c, T0, arrive(1, "s", Lane::Auto)));
            assert_eq!(first.ids().next().map(SellerId::as_str), Some("s1"));
            run(
                &mut c,
                T0,
                Input::Committed {
                    id: RequestId::new(1),
                    seller: Some(SellerId::try_from("s2").unwrap()),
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
            let policy = RoutingPolicy {
                reuse,
                seller_affinity,
                ..RoutingPolicy::default()
            };
            run(
                &mut c,
                T0,
                Input::Books(Heartbeat::with_policy(
                    T0,
                    Score::try_from(24.0).unwrap(),
                    vec![market()],
                    policy,
                )),
            );
            let route = routed(&run(&mut c, T0, arrive(2, "s", Lane::Auto)));
            assert_eq!(
                route.ids().next().map(SellerId::as_str),
                Some(expected),
                "reuse={reuse} seller_affinity={seller_affinity}"
            );
        }
    }

    #[test]
    fn failure_retry_avoids_seller_even_when_affinity_is_off_and_keeps_tighter_cap() {
        let market = Market::new(
            ModelId::try_from("best").unwrap(),
            Score::try_from(50.0).unwrap(),
            T0,
            &[offer("s1", 1_000), offer("s2", 1_200), offer("s3", 2_000)],
            &Speeds::new(),
            T0,
        )
        .unwrap();
        let mut c = Core::cloud_only();
        run(
            &mut c,
            T0,
            Input::Books(Heartbeat::with_policy(
                T0,
                Score::try_from(24.0).unwrap(),
                vec![market],
                RoutingPolicy {
                    maximum_output_price: Micro::new(1_500),
                    seller_affinity: false,
                    ..RoutingPolicy::default()
                },
            )),
        );
        let first = routed(&run(&mut c, T0, arrive(1, "s", Lane::Auto)));
        assert_eq!(first.ids().next().map(SellerId::as_str), Some("s1"));
        let retry = routed(&run(
            &mut c,
            T0,
            Input::Failed {
                id: RequestId::new(1),
                cause: Cause::Status(503),
                seller: Some(SellerId::try_from("s1").unwrap()),
            },
        ));
        assert_eq!(retry.ids().next().map(SellerId::as_str), Some("s2"));
        assert!(retry.output.get() <= 1_500);
        assert!(!retry.serves(&SellerId::try_from("s3").unwrap()));
    }

    #[test]
    fn supply_alternate_never_dispatches_above_the_heartbeat_cap() {
        let market = Market::new(
            ModelId::try_from("best").unwrap(),
            Score::try_from(50.0).unwrap(),
            T0,
            &[offer("s1", 1_000), offer("s2", 2_000)],
            &Speeds::new(),
            T0,
        )
        .unwrap();
        let mut c = Core::cloud_only();
        run(
            &mut c,
            T0,
            Input::Books(Heartbeat::with_policy(
                T0,
                Score::try_from(24.0).unwrap(),
                vec![market],
                RoutingPolicy {
                    maximum_output_price: Micro::new(1_500),
                    ..RoutingPolicy::default()
                },
            )),
        );
        let first = routed(&run(&mut c, T0, arrive(1, "s", Lane::Auto)));
        assert_eq!(first.ids().next().map(SellerId::as_str), Some("s1"));
        let mut out = Vec::new();
        c.pause_supply(
            T0,
            &first,
            Some(&SellerId::try_from("s1").unwrap()),
            1_000,
            &mut out,
        );
        assert!(out.is_empty());
        let id = RequestId::new(2);
        assert!(run(&mut c, T0, arrive(2, "t", Lane::Auto)).is_empty());
        assert_eq!(c.waiting.len(), 1);
        assert!(matches!(
            c.requests.get(&id),
            Some(Request {
                phase: Phase::Waiting { since, ready: true },
                ..
            }) if *since == T0
        ));
        let resumed = routed(&run(&mut c, T0.after(1_000), Input::Tick));
        assert_eq!(resumed.ids().next().map(SellerId::as_str), Some("s1"));
        assert!(resumed.output.get() <= 1_500);
        assert_eq!(c.waiting.len(), 0);
        assert!(matches!(
            c.requests.get(&id),
            Some(Request {
                phase: Phase::Trying(Attempt::Cloud(_)),
                ..
            })
        ));
        assert_eq!(c.cloud_busy, 2);
    }

    #[test]
    fn cached_models_follow_astra_and_venue_policy() {
        let mk = |model: &str, venue: Venue| {
            let mut m = Market::new(
                ModelId::try_from(model).unwrap(),
                Score::try_from(50.0).unwrap(),
                T0,
                &[offer("s1", 1_000), offer("s2", 2_000)],
                &Speeds::new(),
                T0,
            )
            .unwrap();
            m.venue = venue;
            m
        };
        // prefer_astra=false lets an equal-score cached Astra model win.
        let mut c = Core::cloud_only();
        run(
            &mut c,
            T0,
            Input::Books(Heartbeat::new(
                T0,
                Score::try_from(24.0).unwrap(),
                vec![
                    mk("aaa", Venue::Surplus),
                    mk("gpt-6.3-astra", Venue::Surplus),
                ],
            )),
        );
        assert_eq!(
            target(&run(&mut c, T0, arrive(1, "s", Lane::Auto))),
            ["1:gpt-6.3-astra"]
        );
        run(
            &mut c,
            T0,
            Input::Committed {
                id: RequestId::new(1),
                seller: Some(SellerId::try_from("s1").unwrap()),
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
        run(
            &mut c,
            T0,
            Input::Books(Heartbeat::with_policy(
                T0,
                Score::try_from(24.0).unwrap(),
                vec![
                    mk("aaa", Venue::Surplus),
                    mk("gpt-6.3-astra", Venue::Surplus),
                ],
                RoutingPolicy {
                    prefer_astra: false,
                    ..RoutingPolicy::default()
                },
            )),
        );
        assert_eq!(
            target(&run(&mut c, T0, arrive(2, "s", Lane::Auto))),
            ["2:gpt-6.3-astra"]
        );

        // With no venue preference, a cached venue survives equal-score
        // sorting; an explicit Surplus preference overrides it.
        let mut c = Core::cloud_only();
        run(
            &mut c,
            T0,
            Input::Books(Heartbeat::new(
                T0,
                Score::try_from(24.0).unwrap(),
                vec![mk("same", Venue::Surplus), mk("same", Venue::UnusedMarket)],
            )),
        );
        assert_eq!(
            routed(&run(&mut c, T0, arrive(1, "s", Lane::Auto))).venue,
            Venue::UnusedMarket
        );
        run(
            &mut c,
            T0,
            Input::Committed {
                id: RequestId::new(1),
                seller: Some(SellerId::try_from("s1").unwrap()),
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
        run(
            &mut c,
            T0,
            Input::Books(Heartbeat::with_policy(
                T0,
                Score::try_from(24.0).unwrap(),
                vec![mk("same", Venue::Surplus), mk("same", Venue::UnusedMarket)],
                RoutingPolicy {
                    venue_preference: VenuePreference::None,
                    ..RoutingPolicy::default()
                },
            )),
        );
        assert_eq!(
            routed(&run(&mut c, T0, arrive(2, "s", Lane::Auto))).venue,
            Venue::UnusedMarket
        );
        run(
            &mut c,
            T0,
            Input::Books(Heartbeat::with_policy(
                T0,
                Score::try_from(24.0).unwrap(),
                vec![mk("same", Venue::Surplus), mk("same", Venue::UnusedMarket)],
                RoutingPolicy {
                    venue_preference: VenuePreference::Surplus,
                    ..RoutingPolicy::default()
                },
            )),
        );
        assert_eq!(
            routed(&run(&mut c, T0, arrive(3, "s", Lane::Auto))).venue,
            Venue::Surplus
        );
    }

    #[test]
    fn a_local_commit_does_not_set_committed_at_ms() {
        let mut c = Core::default();
        run(&mut c, T0, arrive(1, "s", Lane::Local));
        run(
            &mut c,
            T0.after(1_000),
            Input::Committed {
                id: RequestId::new(1),
                seller: None,
            },
        );
        let session: SessionId = "s".parse().unwrap();
        let affinity = c
            .sessions
            .0
            .peek(&recovery::session_hash(&session))
            .unwrap();
        assert_eq!(affinity.committed_at_ms, 0);
        assert_eq!(affinity.cloud, None);
        assert!(affinity.fallback_gpu.is_some());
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
        assert!(!c.cloud.ejected.contains_key(&(Venue::Surplus, glm.clone())));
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
    fn local_rate_limit_cools_down_the_gpu() {
        let mut c = Core::default();
        assert_eq!(
            target(&run(&mut c, T0, arrive(1, "", Lane::Local))),
            ["1:RTX 5090"]
        );
        assert_eq!(
            target(&run(
                &mut c,
                T0,
                Input::Failed {
                    id: RequestId::new(1),
                    cause: Cause::Status(429),
                    seller: None,
                },
            )),
            ["1:RTX 3090"]
        );
        assert_eq!(c.cards()[0].down_until, T0.after(GPU_DOWN_MS));
        assert_eq!(
            target(&run(&mut c, T0, arrive(2, "", Lane::Pinned(Gpu::Rtx5090)),)),
            ["2:Exhausted"]
        );
        assert_eq!(
            target(&run(
                &mut c,
                T0.after(GPU_DOWN_MS),
                arrive(3, "", Lane::Pinned(Gpu::Rtx5090)),
            )),
            ["3:RTX 5090"]
        );
    }

    #[test]
    fn auto_recovers_from_local_with_the_strongest_cloud_model_and_keeps_gpu_affinity() {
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
        turn(108, &[flash, fable], fable.0);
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
    fn main_and_auto_books_and_session_affinity_are_isolated() {
        let mut c = Core::cloud_only();
        run(
            &mut c,
            T0,
            Input::Books(lane_books(&[("auto-model", 50.0)], &[("main-model", 60.0)])),
        );
        assert_eq!(
            target(&run(&mut c, T0, arrive(1, "shared", Lane::Auto))),
            ["1:auto-model"]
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
        assert_eq!(
            target(&run(&mut c, T0, arrive(2, "shared", Lane::Main))),
            ["2:main-model"]
        );
        run(
            &mut c,
            T0,
            Input::Committed {
                id: RequestId::new(2),
                seller: None,
            },
        );
        run(
            &mut c,
            T0,
            Input::Finished {
                id: RequestId::new(2),
                usage: None,
            },
        );
        assert_eq!(
            target(&run(&mut c, T0, arrive(3, "shared", Lane::Auto))),
            ["3:auto-model"]
        );
    }

    #[test]
    fn main_falls_back_to_auto_when_the_main_book_has_no_route() {
        for books in [
            beat(&[("auto-model", 50.0)]),
            lane_books(&[("auto-model", 50.0)], &[]),
        ] {
            let mut c = Core::cloud_only();
            run(&mut c, T0, Input::Books(books));
            assert_eq!(
                target(&run(&mut c, T0, arrive(1, "s", Lane::Main))),
                ["1:auto-model"]
            );
        }
    }

    #[test]
    fn a_failed_main_attempt_can_use_the_same_model_in_auto() {
        let mut c = Core::cloud_only();
        run(
            &mut c,
            T0,
            Input::Books(lane_books(
                &[("shared-model", 50.0)],
                &[("shared-model", 60.0)],
            )),
        );
        assert_eq!(
            target(&run(&mut c, T0, arrive(1, "s", Lane::Main))),
            ["1:shared-model"]
        );
        assert_eq!(c.requests[&RequestId::new(1)].cloud_book, Book::Main);
        assert_eq!(
            target(&run(
                &mut c,
                T0,
                Input::Failed {
                    id: RequestId::new(1),
                    cause: Cause::Status(400),
                    seller: None,
                },
            )),
            ["1:shared-model"]
        );
        assert_eq!(c.requests[&RequestId::new(1)].cloud_book, Book::Auto);
    }

    #[test]
    fn economy_prefers_available_gpus_and_falls_back_to_auto() {
        let mut c = Core::default();
        run(&mut c, T0, Input::Books(beat(&[("auto-model", 50.0)])));
        assert_eq!(
            target(&run(&mut c, T0, arrive(1, "s", Lane::Economy))),
            ["1:RTX 5090"]
        );
        assert_eq!(
            target(&run(&mut c, T0, arrive(2, "s", Lane::Auto))),
            ["2:auto-model"]
        );
        for id in 10..10 + Gpu::TOTAL_SLOTS as u64 - 1 {
            run(&mut c, T0, arrive(id, &format!("busy{id}"), Lane::Local));
        }
        assert_eq!(c.cards().map(|card| card.busy), [16, 4]);
        assert_eq!(
            target(&run(&mut c, T0, arrive(100, "s", Lane::Economy))),
            ["100:auto-model"]
        );
    }

    #[test]
    fn economy_waiters_use_freed_gpus_before_falling_back_to_auto() {
        let mut c = Core::default().with_cloud_cap(1);
        run(&mut c, T0, Input::Books(beat(&[("auto-model", 50.0)])));
        for id in 0..Gpu::TOTAL_SLOTS as u64 {
            run(&mut c, T0, arrive(id, &format!("busy{id}"), Lane::Local));
        }
        assert_eq!(
            target(&run(&mut c, T0, arrive(100, "cloud", Lane::Auto))),
            ["100:auto-model"]
        );
        assert!(run(&mut c, T0, arrive(101, "e1", Lane::Economy)).is_empty());
        assert!(run(&mut c, T0, arrive(102, "e2", Lane::Economy)).is_empty());
        assert_eq!(
            target(&run(
                &mut c,
                T0,
                Input::Finished {
                    id: RequestId::new(0),
                    usage: None,
                },
            )),
            ["101:RTX 5090"]
        );
        assert_eq!(
            target(&run(
                &mut c,
                T0,
                Input::Finished {
                    id: RequestId::new(100),
                    usage: None,
                },
            )),
            ["102:auto-model"]
        );
        assert_eq!(c.waiting.len(), 0);
    }

    #[test]
    fn cached_sessions_keep_score_ties_but_upgrade_when_a_stronger_model_arrives() {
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
        run(&mut c, T0, Input::Books(beat(&[("aaa", flash.1), flash])));
        assert_eq!(
            target(&run(&mut c, T0, arrive(6, "old", Lane::Auto))),
            ["6:deepseek-v4.1-flash-1017"]
        );
        run(
            &mut c,
            T0,
            Input::Cancelled {
                id: RequestId::new(6),
            },
        );
        run(&mut c, T0, Input::Books(beat(&[luna, opus, fable, flash])));
        assert_eq!(
            target(&run(&mut c, T0, arrive(2, "old", Lane::Auto))),
            ["2:claude-fable-5.2"]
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
                blocked_venues: 0,
                independent_credits: 0,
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
                    c.cloud.ejected.insert((Venue::Surplus, m), T0);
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
        assert!(
            s.0.peek(&recovery::session_hash(&id(0))).is_some()
                && s.0.peek(&recovery::session_hash(&id(1))).is_none()
        );
    }

    #[test]
    fn session_keys_are_saved_digests_and_end_hashes_once() {
        let mut s = Sessions::default();
        let id = SessionId::try_from("session").unwrap();
        let digest = recovery::session_hash(&id);
        assert_eq!(digest.len(), 64);
        assert!(
            digest
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        );
        // Restore inserts the saved digest directly; lookup hashes the
        // original SessionId once to reach that same key.
        s.0.insert(digest.clone(), Affinity::default());
        assert!(s.get(&id).is_some());
        assert_eq!(s.0.len(), 1);
        s.remove(&id);
        assert!(s.0.is_empty());
        s.touch(id.clone(), |_| ());
        assert!(s.0.contains_key(&digest));
        assert!(!s.0.contains_key(id.as_str()));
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
