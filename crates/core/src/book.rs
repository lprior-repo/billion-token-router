use crate::domain::{
    CAP, Discount, Exposure, Floor, MAIN_CAP, Micro, Millis, ModelId, Score, SellerId, Tps, Venue,
};
use arrayvec::ArrayVec;
use serde::{Deserialize, Serialize};
use serde_json::Number;
use std::{borrow::Cow, cmp::Reverse, collections::BTreeMap, sync::Arc};

pub const MAX_SELLERS: usize = 8;
pub const MAX_OFFERS: usize = 4_096;
pub const TTL_MS: i64 = 90_000;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VenuePreference {
    #[default]
    Unused,
    Surplus,
    None,
}

impl VenuePreference {
    fn rank(self, venue: Venue) -> u8 {
        match self {
            Self::Unused => u8::from(venue != Venue::UnusedMarket),
            Self::Surplus => u8::from(venue != Venue::Surplus),
            Self::None => 0,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct RoutingPolicy {
    pub maximum_output_price: Micro,
    pub minimum_discount: Floor,
    pub prefer_astra: bool,
    pub venue_preference: VenuePreference,
    pub reuse: bool,
    pub seller_affinity: bool,
}

impl Default for RoutingPolicy {
    fn default() -> Self {
        Self {
            maximum_output_price: CAP,
            minimum_discount: Floor::ROUTE,
            prefer_astra: true,
            venue_preference: VenuePreference::Unused,
            reuse: true,
            seller_affinity: true,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BookError {
    #[error("book is for another model")]
    Mismatch,
    #[error("book is stale or from the future")]
    Stale,
    #[error("book has more than {MAX_OFFERS} offers")]
    Oversized,
    #[error("unreadable book: {0}")]
    Json(String),
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct Offer {
    #[serde(default)]
    pub provider_id: Option<String>,
    #[serde(default)]
    pub effective_input_per_1m: Option<Number>,
    #[serde(default)]
    pub effective_output_per_1m: Option<Number>,
    #[serde(default)]
    pub direct_input_per_1m: Option<Number>,
    #[serde(default)]
    pub direct_output_per_1m: Option<Number>,
    #[serde(default)]
    pub cache_write_per_1m: Option<Number>,
    #[serde(default)]
    pub healthy: bool,
    #[serde(default)]
    pub available: bool,
    #[serde(default)]
    pub pricing_mode: Option<String>,
    #[serde(default)]
    pub cap_remaining: Option<Number>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UnusedOffer {
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub input_price_per_m: Option<Number>,
    #[serde(default)]
    pub output_price_per_m: Option<Number>,
    #[serde(default)]
    pub available_tokens: Option<Number>,
    #[serde(default)]
    pub rate_limited: bool,
    #[serde(default)]
    pub untrusted_provider: bool,
}

#[derive(Deserialize)]
struct Page {
    model: String,
    book_as_of: i64,
    offers: Vec<Offer>,
}

#[derive(Deserialize)]
struct UnusedPage {
    model: UnusedModel,
    #[serde(default)]
    offers: Vec<UnusedOffer>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UnusedModel {
    id: String,
    #[serde(default)]
    context_tokens: Option<u64>,
}

#[derive(Deserialize)]
struct Performance {
    #[serde(default)]
    providers: Vec<ProviderSpeed>,
}

#[derive(Deserialize)]
struct ProviderSpeed {
    provider: String,
    #[serde(default)]
    tps_p50: Option<f64>,
    #[serde(default)]
    tps_samples: Option<u64>,
}

pub type Speeds = BTreeMap<SellerId, Tps>;

pub fn speeds(json: &[u8]) -> Result<Speeds, BookError> {
    let perf: Performance =
        serde_json::from_slice(json).map_err(|e| BookError::Json(e.to_string()))?;
    Ok(perf
        .providers
        .into_iter()
        .take(MAX_OFFERS)
        .filter_map(|p| {
            let tps = Tps::measured(p.tps_p50?, p.tps_samples?)?;
            Some((SellerId::try_from(p.provider).ok()?, tps))
        })
        .collect())
}

fn micro(n: &Option<Number>) -> Option<Micro> {
    n.as_ref()?.as_u64().map(Micro::new)
}

fn scaled_decimal(digits: &str, scale: i64) -> Option<Micro> {
    if scale >= 0 {
        let scale = usize::try_from(scale).ok()?;
        if scale > 19 || digits.len() > 20usize.checked_sub(scale)? {
            return None;
        }
        let value = digits.parse::<u64>().ok()?;
        let factor = 10u64.checked_pow(u32::try_from(scale).ok()?)?;
        Some(Micro::new(value.checked_mul(factor)?))
    } else {
        let places = scale.unsigned_abs();
        if places >= u64::try_from(digits.len()).ok()? {
            return Some(Micro::new(1));
        }
        let places = usize::try_from(places).ok()?;
        let split = digits.len() - places;
        let mut value = digits[..split].parse::<u64>().ok()?;
        if digits[split..].bytes().any(|b| b != b'0') {
            value = value.checked_add(1)?;
        }
        Some(Micro::new(value))
    }
}

pub fn usd_to_micro(n: &Number) -> Option<Micro> {
    let text = n.as_str();
    if text.is_empty() || text.len() > 48 || text.starts_with('-') {
        return None;
    }
    let (mantissa, exponent) = match text.find(['e', 'E']) {
        Some(i) => (&text[..i], &text[i + 1..]),
        None => (text, "0"),
    };
    if mantissa.is_empty() || exponent.is_empty() {
        return None;
    }
    let exponent = exponent.parse::<i64>().ok()?;
    let (whole, fraction) = match mantissa.split_once('.') {
        Some((whole, fraction)) if !whole.is_empty() && !fraction.is_empty() => (whole, fraction),
        Some(_) => return None,
        None => (mantissa, ""),
    };
    if whole.is_empty()
        || !whole.bytes().all(|b| b.is_ascii_digit())
        || !fraction.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let mut digits = String::with_capacity(whole.len() + fraction.len());
    digits.push_str(whole);
    digits.push_str(fraction);
    let digits = digits.trim_start_matches('0');
    if digits.is_empty() {
        return Some(Micro::default());
    }
    let scale = exponent
        .checked_sub(i64::try_from(fraction.len()).ok()?)?
        .checked_add(6)?;
    scaled_decimal(digits, scale)
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Ask {
    seller: SellerId,
    input: Micro,
    output: Micro,
    floor: Option<Floor>,
    exposure: Exposure,
    live: bool,
}

impl Ask {
    fn read(o: &Offer) -> Option<Self> {
        let seller = SellerId::try_from(o.provider_id.as_deref()?).ok()?;
        let (Some(input), Some(output)) = (
            micro(&o.effective_input_per_1m),
            micro(&o.effective_output_per_1m),
        ) else {
            return Some(Self {
                seller,
                input: Micro::default(),
                output: Micro::new(u64::MAX),
                floor: None,
                exposure: Exposure::Total,
                live: false,
            });
        };
        let list_in = micro(&o.direct_input_per_1m).unwrap_or_default();
        let list_out = micro(&o.direct_output_per_1m).unwrap_or_default();
        let write = micro(&o.cache_write_per_1m).unwrap_or_default();
        let into = Discount::between(list_in, input);
        let floor = into
            .zip(Discount::between(list_out, output))
            .and_then(|(i, o)| Floor::try_from(i.min(o)).ok());
        let live = o.healthy
            && o.available
            && o.pricing_mode.as_deref() == Some("per_token")
            && o.cap_remaining
                .as_ref()
                .is_none_or(|n| n.as_f64().is_some_and(|n| n > 0.0));
        Some(Self {
            seller,
            input: input.max(write),
            output,
            floor,
            exposure: into.map_or(Exposure::Total, |d| Exposure::Upto(d.get())),
            live,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Seller {
    pub id: SellerId,
    pub input: Micro,
    pub output: Micro,
    pub floor: Floor,
    pub exposure: Exposure,
    pub tps: Option<Tps>,
    #[serde(skip)]
    prices: Vec<(Floor, Micro)>,
    #[serde(skip)]
    asks: Vec<Ask>,
}

impl Seller {
    pub fn input_at(&self, floor: Floor) -> Micro {
        self.prices
            .iter()
            .filter_map(|&(discount, price)| (discount >= floor).then_some(price))
            .max()
            .unwrap_or(self.input)
    }

    fn required_floor(&self) -> Option<Floor> {
        match self.exposure {
            Exposure::Clear => Some(Floor::ROUTE),
            Exposure::Upto(pct) => Floor::try_from(pct.checked_add(1)?).ok(),
            Exposure::Total => None,
        }
    }

    fn rank(&self) -> (Reverse<Option<Tps>>, Micro, Micro, &SellerId) {
        (Reverse(self.tps), self.output, self.input, &self.id)
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct Market {
    pub model: ModelId,
    pub score: Score,
    pub book: Millis,
    pub venue: Venue,
    pub sellers: Vec<Seller>,
    #[serde(skip)]
    cap: Micro,
}

struct Tally {
    best: Option<(Floor, Micro)>,
    exposure: Exposure,
    input: Micro,
    prices: Vec<(Floor, Micro)>,
    asks: Vec<Ask>,
}

fn merge_with_policy(
    tally: &mut BTreeMap<SellerId, Tally>,
    ask: Ask,
    cap: Micro,
    minimum_discount: Floor,
) {
    let entry = tally.entry(ask.seller.clone()).or_insert(Tally {
        best: None,
        exposure: Exposure::Clear,
        input: Micro::default(),
        prices: Vec::new(),
        asks: Vec::new(),
    });
    entry.asks.push(ask.clone());
    if ask.output > cap {
        entry.exposure = entry.exposure.worst(ask.exposure);
        return;
    }
    if let (true, Some(floor)) = (ask.live, ask.floor)
        && floor >= minimum_discount
    {
        if let Some((previous, _)) = entry.best {
            if entry.prices.is_empty() {
                entry.prices.push((previous, entry.input));
            }
            entry.prices.push((floor, ask.input));
        }
        entry.input = entry.input.max(ask.input);
        let better = entry
            .best
            .is_none_or(|(f, o)| (floor, Reverse(ask.output)) > (f, Reverse(o)));
        if better {
            entry.best = Some((floor, ask.output));
        }
    }
}

fn build_seller(
    id: SellerId,
    tally: Tally,
    tps: Option<Tps>,
    minimum_discount: Floor,
) -> Option<Seller> {
    let (floor, output) = tally.best?;
    let exposure = tally.exposure;
    (floor >= minimum_discount && !exposure.admits(floor)).then_some(Seller {
        id,
        input: tally.input,
        output,
        floor,
        exposure,
        tps,
        prices: tally.prices,
        asks: tally.asks,
    })
}

impl Market {
    pub fn new(
        model: ModelId,
        score: Score,
        book: Millis,
        offers: &[Offer],
        speeds: &Speeds,
        now: Millis,
    ) -> Result<Self, BookError> {
        Self::new_with_cap(model, score, book, offers, speeds, now, CAP)
    }

    fn new_with_cap(
        model: ModelId,
        score: Score,
        book: Millis,
        offers: &[Offer],
        speeds: &Speeds,
        now: Millis,
        cap: Micro,
    ) -> Result<Self, BookError> {
        if offers.len() > MAX_OFFERS {
            return Err(BookError::Oversized);
        }
        if !(0..TTL_MS).contains(&now.since(book)) {
            return Err(BookError::Stale);
        }
        let mut tally = BTreeMap::new();
        offers.iter().filter_map(Ask::read).for_each(|a| {
            merge_with_policy(&mut tally, a, cap, Floor::ROUTE);
        });
        let mut sellers: Vec<Seller> = tally
            .into_iter()
            .filter_map(|(id, t)| {
                let tps = speeds.get(&id).copied();
                build_seller(id, t, tps, Floor::ROUTE)
            })
            .collect();
        sellers.sort_by(|a, b| a.rank().cmp(&b.rank()));
        Ok(Self {
            model,
            score,
            book,
            venue: Venue::Surplus,
            sellers,
            cap,
        })
    }

    pub fn new_unused(
        model: ModelId,
        score: Score,
        book: Millis,
        offers: &[UnusedOffer],
        now: Millis,
    ) -> Result<Self, BookError> {
        Self::new_unused_with_cap(model, score, book, offers, now, CAP)
    }

    fn new_unused_with_cap(
        model: ModelId,
        score: Score,
        book: Millis,
        offers: &[UnusedOffer],
        now: Millis,
        cap: Micro,
    ) -> Result<Self, BookError> {
        if offers.len() > MAX_OFFERS {
            return Err(BookError::Oversized);
        }
        if !(0..TTL_MS).contains(&now.since(book)) {
            return Err(BookError::Stale);
        }
        let mut by_seller = BTreeMap::new();
        for offer in offers.iter().filter_map(|offer| {
            if offer.untrusted_provider || offer.rate_limited {
                return None;
            }
            let id = SellerId::try_from(offer.id.as_deref()?).ok()?;
            let input = usd_to_micro(offer.input_price_per_m.as_ref()?)?;
            let output = usd_to_micro(offer.output_price_per_m.as_ref()?)?;
            if input.get() == 0 || output.get() == 0 {
                return None;
            }
            if let Some(tokens) = offer.available_tokens.as_ref() {
                tokens.as_u64()?;
            }
            (output <= cap).then_some((id, input, output))
        }) {
            let replace = by_seller
                .get(&offer.0)
                .is_none_or(|seller: &Seller| (offer.2, offer.1) < (seller.output, seller.input));
            if replace {
                by_seller.insert(
                    offer.0.clone(),
                    Seller {
                        id: offer.0,
                        input: offer.1,
                        output: offer.2,
                        floor: Floor::MAX,
                        exposure: Exposure::Clear,
                        tps: None,
                        prices: Vec::new(),
                        asks: Vec::new(),
                    },
                );
            }
        }
        let mut sellers: Vec<Seller> = by_seller.into_values().collect();
        sellers.sort_by(|a, b| (a.output, a.input, &a.id).cmp(&(b.output, b.input, &b.id)));
        Ok(Self {
            model,
            score,
            book,
            venue: Venue::UnusedMarket,
            sellers,
            cap,
        })
    }

    pub fn parse(
        model: ModelId,
        score: Score,
        json: &[u8],
        speeds: &Speeds,
        now: Millis,
    ) -> Result<Self, BookError> {
        Self::parse_with_cap(model, score, json, speeds, now, CAP)
    }

    pub fn parse_main(
        model: ModelId,
        score: Score,
        json: &[u8],
        speeds: &Speeds,
        now: Millis,
    ) -> Result<Self, BookError> {
        Self::parse_with_cap(model, score, json, speeds, now, MAIN_CAP)
    }

    fn parse_with_cap(
        model: ModelId,
        score: Score,
        json: &[u8],
        speeds: &Speeds,
        now: Millis,
        cap: Micro,
    ) -> Result<Self, BookError> {
        let page: Page =
            serde_json::from_slice(json).map_err(|e| BookError::Json(e.to_string()))?;
        if page.model != model.as_str() {
            return Err(BookError::Mismatch);
        }
        Self::new_with_cap(
            model,
            score,
            Millis::new(page.book_as_of),
            &page.offers,
            speeds,
            now,
            cap,
        )
    }

    pub fn parse_unused(
        model: ModelId,
        score: Score,
        json: &[u8],
        now: Millis,
    ) -> Result<Self, BookError> {
        Self::parse_unused_with_cap(model, score, json, now, CAP)
    }

    pub fn parse_unused_main(
        model: ModelId,
        score: Score,
        json: &[u8],
        now: Millis,
    ) -> Result<Self, BookError> {
        Self::parse_unused_with_cap(model, score, json, now, MAIN_CAP)
    }

    fn parse_unused_with_cap(
        model: ModelId,
        score: Score,
        json: &[u8],
        now: Millis,
        cap: Micro,
    ) -> Result<Self, BookError> {
        let page: UnusedPage =
            serde_json::from_slice(json).map_err(|e| BookError::Json(e.to_string()))?;
        if page.model.id != model.as_str() {
            return Err(BookError::Mismatch);
        }
        if page.offers.len() > MAX_OFFERS {
            return Err(BookError::Oversized);
        }
        let below_window = page
            .model
            .context_tokens
            .is_some_and(|context| context < u64::from(crate::core::WINDOW));
        let offers = if below_window {
            &[]
        } else {
            page.offers.as_slice()
        };
        Self::new_unused_with_cap(model, score, now, offers, now, cap)
    }

    pub fn fresh(&self, now: Millis) -> bool {
        (0..TTL_MS).contains(&now.since(self.book))
    }

    fn sellers_with_policy<'a>(&'a self, policy: &RoutingPolicy) -> Cow<'a, [Seller]> {
        let cap = policy.maximum_output_price.min(MAIN_CAP).min(self.cap);
        let minimum_discount = Floor::ROUTE.max(policy.minimum_discount);
        if cap == self.cap && minimum_discount == Floor::ROUTE {
            return Cow::Borrowed(&self.sellers);
        }
        let mut sellers: Vec<Seller> = match self.venue {
            Venue::Surplus => self
                .sellers
                .iter()
                .filter_map(|seller| {
                    let mut tally = BTreeMap::new();
                    for ask in &seller.asks {
                        merge_with_policy(&mut tally, ask.clone(), cap, minimum_discount);
                    }
                    let (id, tally) = tally.into_iter().next()?;
                    build_seller(id, tally, seller.tps, minimum_discount)
                })
                .collect(),
            Venue::UnusedMarket => self
                .sellers
                .iter()
                .filter(|seller| seller.output <= cap && seller.floor >= minimum_discount)
                .cloned()
                .collect(),
        };
        sellers.sort_by(|a, b| a.rank().cmp(&b.rank()));
        Cow::Owned(sellers)
    }

    pub fn reach(&self, route: &Route) -> (Option<Tps>, Micro) {
        self.reach_with_policy(route, &RoutingPolicy::default())
    }

    fn reach_with_policy(&self, route: &Route, policy: &RoutingPolicy) -> (Option<Tps>, Micro) {
        self.sellers_with_policy(policy)
            .iter()
            .filter(|s| route.serves(&s.id))
            .fold((None, Micro::new(u64::MAX)), |(tps, out), s| {
                (tps.max(s.tps), out.min(s.output))
            })
    }

    pub fn route(&self, affinity: Option<&SellerId>) -> Option<Route> {
        self.route_with_policy(affinity, &RoutingPolicy::default())
    }

    pub fn route_with_policy(
        &self,
        affinity: Option<&SellerId>,
        policy: &RoutingPolicy,
    ) -> Option<Route> {
        let sellers = self.sellers_with_policy(policy);
        let affinity = affinity.filter(|_| policy.seller_affinity);
        let minimum_discount = Floor::ROUTE.max(policy.minimum_discount);
        self.route_sellers(affinity, &sellers, minimum_discount)
    }

    fn route_sellers(
        &self,
        affinity: Option<&SellerId>,
        sellers: &[Seller],
        minimum_discount: Floor,
    ) -> Option<Route> {
        // A single gateway discount must exclude every expensive ask while
        // still admitting at least one in-budget ask from each selected seller.
        let preferred = affinity.and_then(|id| sellers.iter().find(|s| s.id == *id));
        let others = sellers.iter().filter(|s| Some(&s.id) != affinity);
        let mut floor = minimum_discount;
        let mut ceiling = Floor::MAX;
        let mut chosen: ArrayVec<&Seller, MAX_SELLERS> = ArrayVec::new();
        for seller in preferred.into_iter().chain(others) {
            let Some(required) = seller.required_floor() else {
                continue;
            };
            let lower = floor.max(required);
            let upper = ceiling.min(seller.floor);
            if lower > upper {
                continue;
            }
            floor = lower;
            ceiling = upper;
            chosen.push(seller);
            if chosen.is_full() {
                break;
            }
        }
        chosen.first()?;
        Some(Route {
            model: self.model.clone(),
            score: self.score,
            venue: self.venue,
            floor,
            output: chosen.iter().map(|s| s.output).max().unwrap_or_default(),
            sellers: chosen
                .into_iter()
                .map(|s| Pick {
                    id: s.id.clone(),
                    input: s.input_at(floor),
                })
                .collect(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Pick {
    pub id: SellerId,
    pub input: Micro,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Route {
    pub model: ModelId,
    pub score: Score,
    pub venue: Venue,
    pub floor: Floor,
    pub sellers: ArrayVec<Pick, MAX_SELLERS>,
    pub output: Micro,
}

impl Route {
    pub fn ids(&self) -> impl ExactSizeIterator<Item = &SellerId> {
        self.sellers.iter().map(|p| &p.id)
    }

    pub fn serves(&self, seller: &SellerId) -> bool {
        self.sellers.iter().any(|p| &p.id == seller)
    }

    pub fn max_input(&self) -> Micro {
        self.sellers
            .iter()
            .map(|p| p.input)
            .max()
            .unwrap_or_default()
    }

    pub fn input_of(&self, seller: Option<&SellerId>) -> Micro {
        let known = seller.and_then(|s| self.sellers.iter().find(|p| &p.id == s));
        known.map_or_else(|| self.max_input(), |p| p.input)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct ValueRank(Score, Reverse<Micro>);

pub fn is_astra_63(model: &ModelId) -> bool {
    model.as_str() == "gpt-6.3-astra"
}

impl ValueRank {
    pub fn of(score: Score, price: Micro) -> Self {
        Self(score, Reverse(price))
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct Heartbeat {
    pub at: Millis,
    pub local: Score,
    markets: Vec<Market>,
    #[serde(skip)]
    ready: Vec<(usize, Arc<Route>)>,
    #[serde(skip)]
    pub(crate) quality_filtered: u8,
    #[serde(skip)]
    pub(crate) price_filtered: u8,
    #[serde(skip)]
    policy: RoutingPolicy,
    #[serde(skip)]
    policy_revision: u64,
    #[serde(skip)]
    main: Option<Box<Heartbeat>>,
}

impl Heartbeat {
    pub fn new(at: Millis, local: Score, markets: Vec<Market>) -> Self {
        Self::with_policy_revision(at, local, markets, RoutingPolicy::default(), 0)
    }

    pub fn with_policy(
        at: Millis,
        local: Score,
        markets: Vec<Market>,
        policy: RoutingPolicy,
    ) -> Self {
        Self::with_policy_revision(at, local, markets, policy, 0)
    }

    pub fn with_policy_revision(
        at: Millis,
        local: Score,
        markets: Vec<Market>,
        policy: RoutingPolicy,
        policy_revision: u64,
    ) -> Self {
        Self::with_cap(at, local, markets, policy, policy_revision, CAP)
    }

    fn with_cap(
        at: Millis,
        local: Score,
        mut markets: Vec<Market>,
        policy: RoutingPolicy,
        policy_revision: u64,
        cap: Micro,
    ) -> Self {
        let policy = RoutingPolicy {
            maximum_output_price: policy.maximum_output_price.min(cap),
            ..policy
        };
        let mut quality_filtered = 0;
        let mut price_filtered = 0;
        markets.retain(|m| {
            if !m.score.qualifies(local) {
                quality_filtered |= m.venue.bit();
                return false;
            }
            !m.sellers.is_empty()
        });
        let mut pairs: Vec<(Market, Arc<Route>)> = markets
            .into_iter()
            .filter_map(|m| {
                let Some(route) = m.route_with_policy(None, &policy) else {
                    price_filtered |= m.venue.bit();
                    return None;
                };
                Some((m, Arc::new(route)))
            })
            .collect();
        pairs.sort_by(|(am, ar), (bm, br)| {
            let (a_speed, a_min) = am.reach_with_policy(ar, &policy);
            let (b_speed, b_min) = bm.reach_with_policy(br, &policy);
            (
                Reverse(policy.prefer_astra && is_astra_63(&am.model)),
                Reverse(am.score),
                policy.venue_preference.rank(am.venue),
                ar.output,
                Reverse(a_speed),
                a_min,
                &am.model,
                am.venue,
            )
                .cmp(&(
                    Reverse(policy.prefer_astra && is_astra_63(&bm.model)),
                    Reverse(bm.score),
                    policy.venue_preference.rank(bm.venue),
                    br.output,
                    Reverse(b_speed),
                    b_min,
                    &bm.model,
                    bm.venue,
                ))
        });
        let mut markets = Vec::with_capacity(pairs.len());
        let mut ready = Vec::with_capacity(pairs.len());
        for (i, (m, route)) in pairs.into_iter().enumerate() {
            markets.push(m);
            ready.push((i, route));
        }
        Self {
            at,
            local,
            markets,
            ready,
            quality_filtered,
            price_filtered,
            policy,
            policy_revision,
            main: None,
        }
    }

    pub fn with_main(self, markets: Vec<Market>, policy: RoutingPolicy) -> Self {
        let main = Self::with_cap(
            self.at,
            self.local,
            markets,
            policy,
            self.policy_revision,
            MAIN_CAP,
        );
        Self {
            main: Some(Box::new(main)),
            ..self
        }
    }

    pub fn main(&self) -> Option<&Heartbeat> {
        self.main.as_deref()
    }

    pub fn policy(&self) -> &RoutingPolicy {
        &self.policy
    }

    pub fn policy_revision(&self) -> u64 {
        self.policy_revision
    }

    pub(crate) fn routes(&self, now: Millis) -> impl Iterator<Item = (&Market, &Arc<Route>)> {
        self.ready.iter().filter_map(move |(i, route)| {
            let market = self.markets.get(*i)?;
            market.fresh(now).then_some((market, route))
        })
    }

    pub fn markets(&self) -> &[Market] {
        &self.markets
    }

    pub fn candidates(&self, now: Millis) -> impl Iterator<Item = &Market> {
        self.markets.iter().filter(move |m| m.fresh(now))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    const NOW: Millis = Millis::new(1_000_000);

    fn offer(seller: &str, input: u64, output: u64) -> Offer {
        serde_json::from_value(json!({"provider_id":seller,"healthy":true,"available":true,
            "pricing_mode":"per_token","direct_input_per_1m":100_000,"direct_output_per_1m":500_000,
            "effective_input_per_1m":input,"effective_output_per_1m":output}))
        .unwrap()
    }

    fn main_offer_json(seller: &str, input: u64, output: u64) -> Value {
        json!({"provider_id":seller,"healthy":true,"available":true,
            "pricing_mode":"per_token","direct_input_per_1m":100_000,"direct_output_per_1m":5_000_000,
            "effective_input_per_1m":input,"effective_output_per_1m":output})
    }

    fn surplus_page(offers: &[Value]) -> Vec<u8> {
        serde_json::to_vec(&json!({"model":"gpt-6-luna","book_as_of":NOW.get(),"offers":offers}))
            .unwrap()
    }

    fn unused_page(offers: &[Value]) -> Vec<u8> {
        serde_json::to_vec(&json!({"model":{"id":"gpt-6-luna"},"offers":offers})).unwrap()
    }

    fn main_policy() -> RoutingPolicy {
        RoutingPolicy {
            maximum_output_price: MAIN_CAP,
            ..RoutingPolicy::default()
        }
    }

    fn market(offers: &[Offer], speeds: &Speeds) -> Market {
        let model = ModelId::try_from("gpt-6-luna").unwrap();
        Market::new(
            model,
            Score::try_from(30.0).unwrap(),
            NOW,
            offers,
            speeds,
            NOW,
        )
        .unwrap()
    }

    fn ids(r: &Route) -> Vec<&str> {
        r.ids().map(SellerId::as_str).collect()
    }

    fn seller(id: &str) -> SellerId {
        SellerId::try_from(id).unwrap()
    }

    #[test]
    fn only_healthy_available_per_token_asks_with_capacity_are_listed() {
        let gated = |seller: &str, field: &str, value: serde_json::Value| -> Offer {
            let mut v = json!({"provider_id":seller,"healthy":true,"available":true,
                "pricing_mode":"per_token","direct_input_per_1m":100_000,"direct_output_per_1m":500_000,
                "effective_input_per_1m":100,"effective_output_per_1m":1_000});
            v[field] = value;
            serde_json::from_value(v).unwrap()
        };
        let offers = [
            gated("sick", "healthy", json!(false)),
            gated("away", "available", json!(false)),
            gated("flat", "pricing_mode", json!("flat")),
            gated("unpriced", "pricing_mode", serde_json::Value::Null),
            gated("spent", "cap_remaining", json!(0)),
            gated("owed", "cap_remaining", json!(-1)),
            gated("sliver", "cap_remaining", json!(0.5)),
            gated("open", "cap_remaining", serde_json::Value::Null),
        ];
        let m = market(&offers, &Speeds::new());
        let mut listed: Vec<&str> = m.sellers.iter().map(|s| s.id.as_str()).collect();
        listed.sort_unstable();
        assert_eq!(listed, ["open", "sliver"]);
    }

    #[test]
    fn floor_is_the_weaker_discount_rounded_down() {
        let m = market(&[offer("a", 20_000, 10_000)], &Speeds::new());
        assert_eq!(m.sellers[0].floor.get(), 80);
        let m = market(&[offer("a", 20_001, 10_000)], &Speeds::new());
        assert!(
            m.sellers.is_empty(),
            "a 79%-off best ask misses the min80 gate"
        );
        let m = market(&[offer("a", 2_001, 1_000)], &Speeds::new());
        assert_eq!(m.sellers[0].floor.get(), 97);
        let m = market(&[offer("a", 0, 0)], &Speeds::new());
        assert_eq!(m.sellers[0].floor, Floor::MAX);
        let m = market(&[offer("a", 100_000, 0)], &Speeds::new());
        assert!(
            m.sellers.is_empty(),
            "no input discount would need min0, which admits all"
        );
    }

    #[test]
    fn the_cap_is_inclusive_and_dead_asks_never_route() {
        let mut dead = offer("c", 0, 0);
        dead.healthy = false;
        let m = market(
            &[offer("a", 0, 50_000), offer("b", 0, 50_001), dead],
            &Speeds::new(),
        );
        assert_eq!(
            m.sellers.iter().map(|s| s.id.as_str()).collect::<Vec<_>>(),
            ["a"]
        );
    }

    #[test]
    fn an_ask_above_list_price_does_not_exclude_its_seller() {
        let m = market(
            &[offer("ih", 2_000, 10_000), offer("ih", 200_000, 900_000)],
            &Speeds::new(),
        );
        assert_eq!(m.sellers.len(), 1);
        assert_eq!(m.sellers[0].exposure, Exposure::Upto(0));
    }

    #[test]
    fn a_single_micro_over_cap_requires_a_stricter_gate_or_another_route() {
        for (risk, expected) in [(8_500, 92), (12_000, 89), (20_000, 81), (20_001, 80)] {
            let m = market(
                &[offer("ih", 2_000, 10_000), offer("ih", risk, 50_001)],
                &Speeds::new(),
            );
            let r = m.route(None).unwrap();
            assert_eq!((r.floor.get(), r.output), (expected, Micro::new(10_000)));
        }
        let m = market(
            &[offer("ih", 12_000, 50_000), offer("ih", 11_000, 50_001)],
            &Speeds::new(),
        );
        assert!(m.route(None).is_none());
    }

    #[test]
    fn a_pricier_ask_from_the_same_seller_is_gated_out_by_the_floor() {
        let m = market(
            &[offer("ih", 210, 1_050), offer("ih", 70_000, 350_000)],
            &Speeds::new(),
        );
        assert_eq!(m.sellers[0].exposure, Exposure::Upto(30));
        assert_eq!(m.route(None).unwrap().floor, Floor::ROUTE);
        let m = market(
            &[offer("ih", 210, 1_050), offer("ih", 20_000, 160_000)],
            &Speeds::new(),
        );
        assert_eq!(m.route(None).unwrap().floor.get(), 81);
        let m = market(
            &[offer("ih", 210, 1_050), offer("ih", 20_001, 160_000)],
            &Speeds::new(),
        );
        assert_eq!(m.sellers.len(), 1, "a 79%-off pricey ask stays below min80");
        let mut sick = offer("ih", 900, 160_000);
        sick.healthy = false;
        assert!(
            market(&[offer("ih", 210, 1_050), sick], &Speeds::new())
                .sellers
                .is_empty()
        );
        let mut unpriced = offer("ih", 900, 160_000);
        unpriced.effective_output_per_1m = None;
        assert!(
            market(&[offer("ih", 210, 1_050), unpriced], &Speeds::new())
                .sellers
                .is_empty(),
            "an ask with no price must not leave its seller listed"
        );
        let mut unknown = offer("ih", 900, 160_000);
        unknown.direct_input_per_1m = None;
        assert!(
            market(&[offer("ih", 210, 1_050), unknown], &Speeds::new())
                .sellers
                .is_empty()
        );
    }

    #[test]
    fn a_sellers_deepest_discount_then_lowest_price_wins() {
        let m = market(
            &[
                offer("ih", 100, 9_000),
                offer("ih", 100, 2_000),
                offer("ih", 300, 1_000),
                offer("ih", 100, 1_500),
            ],
            &Speeds::new(),
        );
        assert_eq!(
            (m.sellers.len(), m.sellers[0].output, m.sellers[0].input),
            (1, Micro::new(1_000), Micro::new(300))
        );
    }

    #[test]
    fn input_prices_follow_the_seller_that_served() {
        let r = market(
            &[offer("a", 100, 1_000), offer("b", 300, 1_000)],
            &Speeds::new(),
        )
        .route(None)
        .unwrap();
        assert_eq!(r.input_of(Some(&seller("b"))), Micro::new(300));
        assert_eq!(r.input_of(Some(&seller("a"))), Micro::new(100));
        assert_eq!(r.input_of(Some(&seller("zz"))), Micro::new(300));
        assert_eq!(r.input_of(None), Micro::new(300));
    }

    #[test]
    fn billing_allowance_only_includes_asks_reachable_at_the_route_floor()
    -> Result<(), &'static str> {
        let mut offline = offer("a", 2_000, 1_000);
        offline.available = false;
        let m = market(
            &[
                offer("a", 1_000, 1_000),
                offer("a", 100_000, 1_000),
                offline,
                offer("a", 15_000, 1_000),
                offer("a", 3_000, 160_000),
            ],
            &Speeds::new(),
        );
        let route = m.route(None).ok_or("missing eligible route")?;
        assert_eq!(route.floor.get(), 98);
        assert_eq!(route.max_input(), Micro::new(1_000));
        Ok(())
    }

    #[test]
    fn faster_sellers_go_first_then_cheaper() {
        let speeds: Speeds = [
            (seller("slow"), Tps::measured(50.0, 100).unwrap()),
            (seller("fast"), Tps::measured(600.0, 100).unwrap()),
        ]
        .into();
        let m = market(
            &[
                offer("cheap", 100, 100),
                offer("slow", 100, 50),
                offer("fast", 100, 900),
            ],
            &speeds,
        );
        assert_eq!(ids(&m.route(None).unwrap()), ["fast", "slow", "cheap"]);
        let r = m.route(Some(&seller("cheap"))).unwrap();
        assert_eq!(ids(&r), ["cheap", "fast", "slow"]);
        assert_eq!(
            (r.max_input(), r.output),
            (Micro::new(100), Micro::new(900))
        );
    }

    #[test]
    fn incompatible_gates_keep_the_preferred_seller_safe() {
        let m = market(
            &[
                offer("a", 500, 2_000),
                offer("b", 2_500, 3_000),
                offer("a", 3_000, 160_000),
                offer("c", 4_000, 4_000),
            ],
            &Speeds::new(),
        );
        let r = m.route(None).unwrap();
        assert_eq!((ids(&r), r.floor.get()), (vec!["a"], 98));
        let cached = m.route(Some(&seller("c"))).unwrap();
        assert_eq!((ids(&cached), cached.floor.get()), (vec!["c", "b"], 80));
    }

    #[test]
    fn surplus_price_cap_filters_affinity_and_fallback_routes() {
        let m = market(
            &[offer("cheap", 0, 1_000), offer("pricey", 0, 10_000)],
            &Speeds::new(),
        );
        let policy = RoutingPolicy {
            maximum_output_price: Micro::new(2_000),
            ..RoutingPolicy::default()
        };
        for affinity in [None, Some(&seller("pricey"))] {
            let route = m.route_with_policy(affinity, &policy).unwrap();
            assert_eq!(ids(&route), ["cheap"]);
            assert_eq!(route.output, Micro::new(1_000));
        }
    }

    #[test]
    fn surplus_minimum_discount_filters_affinity_and_fallback_routes() {
        let m = market(
            &[offer("deep", 0, 1_000), offer("shallow", 20_000, 1_000)],
            &Speeds::new(),
        );
        let policy = RoutingPolicy {
            minimum_discount: Floor::try_from(90).unwrap(),
            ..RoutingPolicy::default()
        };
        for affinity in [None, Some(&seller("shallow"))] {
            let route = m.route_with_policy(affinity, &policy).unwrap();
            assert_eq!(ids(&route), ["deep"]);
            assert_eq!(route.floor.get(), 90);
        }
    }

    #[test]
    fn sellers_per_route_are_bounded() {
        let offers: Vec<_> = (0..20)
            .map(|i| offer(&format!("s{i:02}"), 100, 100 + i))
            .collect();
        assert_eq!(
            market(&offers, &Speeds::new())
                .route(None)
                .unwrap()
                .sellers
                .len(),
            MAX_SELLERS
        );
    }

    #[test]
    fn stale_future_mismatched_and_oversized_books_are_refused() {
        let model = || ModelId::try_from("gpt-6-luna").unwrap();
        let score = Score::try_from(30.0).unwrap();
        let at = |book: i64| {
            Market::new(model(), score, Millis::new(book), &[], &Speeds::new(), NOW).err()
        };
        assert_eq!(at(NOW.get() - TTL_MS), Some(BookError::Stale));
        assert_eq!(at(NOW.get() + 1), Some(BookError::Stale));
        let page = br#"{"model":"glm-5.4","book_as_of":1000000,"offers":[]}"#;
        assert_eq!(
            Market::parse(model(), score, page, &Speeds::new(), NOW).err(),
            Some(BookError::Mismatch)
        );
        let dotted = ModelId::try_from("claude-sonnet-5.6").unwrap();
        let hyphenated = br#"{"model":"claude-sonnet-5-6","book_as_of":1000000,"offers":[]}"#;
        assert_eq!(
            Market::parse(dotted.clone(), score, hyphenated, &Speeds::new(), NOW).err(),
            Some(BookError::Mismatch)
        );
        assert_eq!(
            Market::parse_main(dotted, score, hyphenated, &Speeds::new(), NOW).err(),
            Some(BookError::Mismatch)
        );
        let many = vec![Offer::default(); MAX_OFFERS + 1];
        assert_eq!(
            Market::new(model(), score, NOW, &many, &Speeds::new(), NOW).err(),
            Some(BookError::Oversized)
        );
    }

    #[test]
    fn performance_feeds_need_enough_samples() {
        let s = speeds(br#"{"providers":[{"provider":"inferhub","tps_p50":598.8,"tps_samples":442331},
            {"provider":"openrouter","tps_p50":null,"tps_samples":12},{"provider":"a/b","tps_p50":9,"tps_samples":99}]}"#)
        .unwrap();
        assert_eq!(s.len(), 1);
        assert_eq!(s[&seller("inferhub")].tenths(), 5_988);
    }

    #[test]
    fn heartbeat_ranks_score_then_price_then_speed_and_enforces_aa_floor() {
        let mk = |id: &str, score: f64, tps: f64, out: u64| {
            let speeds: Speeds = [(seller("s"), Tps::measured(tps, 100).unwrap())].into();
            Market::new(
                ModelId::try_from(id).unwrap(),
                Score::try_from(score).unwrap(),
                NOW,
                &[offer("s", 0, out)],
                &speeds,
                NOW,
            )
            .unwrap()
        };
        let beat = Heartbeat::new(
            NOW,
            Score::try_from(24.0).unwrap(),
            vec![
                mk("glm-5.4", 37.2, 70.0, 10_000),
                mk("dsk", 37.2, 300.0, 10_000),
                mk("sub-floor-free", 24.99, 600.0, 0),
                mk("at-floor-free", 25.0, 600.0, 0),
                mk("qwen-free", 37.2, 70.0, 0),
                mk("sol-free", 53.8, 1.0, 0),
                mk("local-ish", 23.9, 900.0, 0),
                mk("sol-paid", 53.8, 1.0, 20_000),
            ],
        );
        let order: Vec<_> = beat.candidates(NOW).map(|m| m.model.as_str()).collect();
        assert_eq!(
            order,
            [
                "sol-free",
                "sol-paid",
                "qwen-free",
                "dsk",
                "glm-5.4",
                "at-floor-free"
            ]
        );
        assert_eq!(beat.candidates(NOW.after(TTL_MS)).count(), 0);
    }

    #[test]
    fn heartbeat_prefers_astra_at_the_cap_over_cheaper_and_free_models() {
        let mk = |id: &str, score: f64, out: u64| {
            Market::new(
                ModelId::try_from(id).unwrap(),
                Score::try_from(score).unwrap(),
                NOW,
                &[offer("s", 1_000, out)],
                &Speeds::new(),
                NOW,
            )
            .unwrap()
        };
        let beat = Heartbeat::new(
            NOW,
            Score::try_from(23.9).unwrap(),
            vec![
                mk("too-pricey", 60.0, 50_001),
                mk("weaker-free", 53.8, 0),
                mk("gpt-6.3-astra-preview", 61.0, 50_000),
                mk("gpt-6.3-astra", 59.0, 50_000),
                mk("gpt-6.3-astra", 62.0, 50_001),
                mk("gpt-6.3-astra", 25.0, 0),
                mk("gpt-6.3-astra", 24.99, 1),
                mk("flash-lite", 24.9, 100),
                mk("exact-floor", 25.0, 100),
                mk("inkling", 27.8, 50_000),
                mk("mistral-flash", 36.7, 45_560),
                mk("mistral-nano", 33.5, 20_954),
                mk("luna-steal", 26.92, 100),
                mk("local-or-worse", 23.9, 100),
            ],
        );
        let order: Vec<_> = beat
            .routes(NOW)
            .map(|(m, r)| (m.model.as_str(), r.output.get()))
            .collect();
        assert_eq!(
            order,
            [
                ("gpt-6.3-astra", 50_000),
                ("gpt-6.3-astra", 0),
                ("gpt-6.3-astra-preview", 50_000),
                ("weaker-free", 0),
                ("mistral-flash", 45_560),
                ("mistral-nano", 20_954),
                ("inkling", 50_000),
                ("luna-steal", 100),
                ("exact-floor", 100),
            ]
        );
    }

    #[test]
    fn usd_prices_round_up_exactly_and_reject_invalid_values() {
        let number = |text: &str| serde_json::from_str::<Number>(text).unwrap();
        assert_eq!(
            usd_to_micro(&number("1.2345678")),
            Some(Micro::new(1_234_568))
        );
        assert_eq!(usd_to_micro(&number("0.0000001")), Some(Micro::new(1)));
        assert_eq!(usd_to_micro(&number("1e-7")), Some(Micro::new(1)));
        assert_eq!(
            usd_to_micro(&number("1.2e3")),
            Some(Micro::new(1_200_000_000))
        );
        assert_eq!(usd_to_micro(&number("1e-100")), Some(Micro::new(1)));
        assert_eq!(usd_to_micro(&number("0e100")), Some(Micro::default()));
        assert_eq!(
            usd_to_micro(&number("18446744073709.551615")),
            Some(Micro::new(u64::MAX))
        );
        assert_eq!(usd_to_micro(&number("-0.1")), None);
        assert_eq!(usd_to_micro(&number("18446744073709.551616")), None);
        assert_eq!(usd_to_micro(&number("1e100")), None);
        assert_eq!(
            usd_to_micro(&number(&("0.".to_string() + &"1".repeat(47)))),
            None
        );
    }

    fn unused_offer(id: &str, input: f64, output: f64, available: u64) -> UnusedOffer {
        serde_json::from_value(json!({"id":id,"inputPricePerM":input,
            "outputPricePerM":output,"availableTokens":available}))
        .unwrap()
    }

    #[test]
    fn unused_offers_are_filtered_and_cheapest_per_seller_wins() {
        let mut limited = unused_offer("limited", 0.001, 0.001, 1);
        limited.rate_limited = true;
        let mut untrusted = unused_offer("untrusted", 0.001, 0.001, 1);
        untrusted.untrusted_provider = true;
        let missing = serde_json::from_value(json!({"id":"missing",
            "inputPricePerM":0.001}))
        .unwrap();
        let over_cap = unused_offer("over", 0.001, 0.050001, 1);
        let offers = [
            unused_offer("a", 0.002, 0.003, 0),
            unused_offer("a", 0.001, 0.004, 1),
            unused_offer("a", 0.0005, 0.003, 1),
            unused_offer("b", 0.001, 0.002, 1),
            limited,
            untrusted,
            missing,
            over_cap,
        ];
        let market = Market::new_unused(
            ModelId::try_from("gpt-6-luna").unwrap(),
            Score::try_from(30.0).unwrap(),
            NOW,
            &offers,
            NOW,
        )
        .unwrap();
        assert_eq!(market.venue, Venue::UnusedMarket);
        assert_eq!(market.sellers.len(), 2);
        assert_eq!(market.sellers[0].id, seller("b"));
        assert_eq!(market.sellers[1].id, seller("a"));
        assert_eq!(market.sellers[1].input, Micro::new(500));
        assert_eq!(market.sellers[1].output, Micro::new(3_000));
        assert!(market.sellers.iter().all(|s| s.floor == Floor::MAX));
        assert!(market.sellers.iter().all(|s| s.exposure == Exposure::Clear));
        assert!(market.sellers.iter().all(|s| s.tps.is_none()));
        assert_eq!(market.route(None).unwrap().venue, Venue::UnusedMarket);
    }

    #[test]
    fn unused_pages_require_matching_models_and_respect_the_context_window() {
        let model = ModelId::try_from("gpt-6-luna").unwrap();
        let score = Score::try_from(30.0).unwrap();
        let page = |context| {
            serde_json::to_vec(
                &json!({"model":{"id":model.as_str(),"contextTokens":context},
                "offers":[{"id":"a","inputPricePerM":0.001,"outputPricePerM":0.001,
                "availableTokens":0}]}),
            )
            .unwrap()
        };
        let below = Market::parse_unused(model.clone(), score, &page(crate::core::WINDOW - 1), NOW)
            .unwrap();
        assert!(below.sellers.is_empty());
        let at =
            Market::parse_unused(model.clone(), score, &page(crate::core::WINDOW), NOW).unwrap();
        assert_eq!(at.sellers.len(), 1);
        let mismatch = serde_json::to_vec(&json!({"model":{"id":"other","contextTokens":0},
            "offers":[]}))
        .unwrap();
        assert_eq!(
            Market::parse_unused(model, score, &mismatch, NOW).err(),
            Some(BookError::Mismatch)
        );
    }

    #[test]
    fn unused_pages_allow_optional_capacity_context_and_offers() {
        let parse = |page: &[u8]| {
            Market::parse_unused(
                ModelId::try_from("gpt-6-luna").unwrap(),
                Score::try_from(30.0).unwrap(),
                page,
                NOW,
            )
            .unwrap()
        };
        let empty = parse(br#"{"model":{"id":"gpt-6-luna","contextTokens":null}}"#);
        assert!(empty.sellers.is_empty());
        let page = parse(
            br#"{"model":{"id":"gpt-6-luna"},"offers":[
            {"id":"missing","inputPricePerM":0.000001,"outputPricePerM":0.001},
            {"id":"null","inputPricePerM":0.000001,"outputPricePerM":0.002,"availableTokens":null},
            {"id":"zero","inputPricePerM":0.000001,"outputPricePerM":0.003,"availableTokens":0},
            {"id":"over","inputPricePerM":0.000001,"outputPricePerM":0.050000000000000001}
        ]}"#,
        );
        assert_eq!(ids(&page.route(None).unwrap()), ["missing", "null", "zero"]);
    }

    #[test]
    fn unused_rejects_zero_and_out_of_bounds_prices_but_allows_free_cache_and_zero_capacity() {
        let model = ModelId::try_from("gpt-6-luna").unwrap();
        let score = Score::try_from(30.0).unwrap();
        let offer = |input: Value, output: Value| {
            serde_json::from_value(json!({"id":"seller","inputPricePerM":input,
                "outputPricePerM":output,"availableTokens":1}))
            .unwrap()
        };
        let invalid = [
            offer(json!(0), json!(0.001)),
            offer(json!(0.001), json!(0)),
            offer(json!(-0.001), json!(0.001)),
            offer(json!(0.001), json!(-0.001)),
            offer(json!(1e100), json!(0.001)),
            offer(json!(0.001), json!(1e100)),
        ];
        for offer in invalid {
            let market = Market::new_unused(model.clone(), score, NOW, &[offer], NOW).unwrap();
            assert!(market.sellers.is_empty());
            assert!(market.route(None).is_none());
        }
        let free: UnusedOffer = serde_json::from_value(json!({"id":"free",
            "inputPricePerM":0.000001,"outputPricePerM":0.001,"cachedInputPricePerM":0,
            "freeCache":true,"availableTokens":0}))
        .unwrap();
        let market = Market::new_unused(model, score, NOW, &[free], NOW).unwrap();
        assert_eq!(ids(&market.route(None).unwrap()), ["free"]);
    }

    #[test]
    fn main_cap_is_inclusive_and_auto_parse_remains_at_the_old_cap() {
        let model = ModelId::try_from("gpt-6-luna").unwrap();
        let score = Score::try_from(30.0).unwrap();
        let surplus = surplus_page(&[
            main_offer_json("cheap", 20_000, 1_000),
            main_offer_json("at", 20_000, 400_000),
            main_offer_json("over", 20_000, 400_001),
        ]);
        let auto = Market::parse(model.clone(), score, &surplus, &Speeds::new(), NOW).unwrap();
        assert_eq!(ids(&auto.route(None).unwrap()), ["cheap"]);
        let main = Market::parse_main(model.clone(), score, &surplus, &Speeds::new(), NOW).unwrap();
        assert_eq!(
            ids(&main.route_with_policy(None, &main_policy()).unwrap()),
            ["cheap", "at"]
        );
        assert_eq!(ids(&main.route(None).unwrap()), ["cheap"]);

        let unused = unused_page(&[
            json!({"id":"cheap","inputPricePerM":0.00002,"outputPricePerM":0.001,
                "availableTokens":1}),
            json!({"id":"at","inputPricePerM":0.00002,"outputPricePerM":0.4,
                "availableTokens":1}),
            json!({"id":"over","inputPricePerM":0.00002,"outputPricePerM":0.400001,
                "availableTokens":1}),
        ]);
        let auto = Market::parse_unused(model.clone(), score, &unused, NOW).unwrap();
        assert_eq!(ids(&auto.route(None).unwrap()), ["cheap"]);
        let main = Market::parse_unused_main(model, score, &unused, NOW).unwrap();
        assert_eq!(
            ids(&main.route_with_policy(None, &main_policy()).unwrap()),
            ["cheap", "at"]
        );
        assert_eq!(ids(&main.route(None).unwrap()), ["cheap"]);
    }

    #[test]
    fn main_surplus_high_only_and_mixed_sellers_are_refiltered() {
        let model = ModelId::try_from("gpt-6-luna").unwrap();
        let score = Score::try_from(30.0).unwrap();
        let high_only = surplus_page(&[main_offer_json("high", 20_000, 300_000)]);
        let main =
            Market::parse_main(model.clone(), score, &high_only, &Speeds::new(), NOW).unwrap();
        assert_eq!(
            ids(&main.route_with_policy(None, &main_policy()).unwrap()),
            ["high"]
        );
        assert!(main.route(None).is_none());

        let mixed = surplus_page(&[
            main_offer_json("cheap", 20_000, 1_000),
            main_offer_json("high", 20_000, 300_000),
        ]);
        let main = Market::parse_main(model, score, &mixed, &Speeds::new(), NOW).unwrap();
        assert_eq!(
            ids(&main.route_with_policy(None, &main_policy()).unwrap()),
            ["cheap", "high"]
        );
        let route = main.route(None).unwrap();
        assert_eq!(ids(&route), ["cheap"]);
        assert_eq!(route.output, Micro::new(1_000));
    }

    #[test]
    fn main_surplus_low_cap_rebuilds_exposure_from_every_ask() {
        let page = surplus_page(&[
            main_offer_json("both", 0, 1_000),
            main_offer_json("both", 20_000, 300_000),
        ]);
        let main = Market::parse_main(
            ModelId::try_from("gpt-6-luna").unwrap(),
            Score::try_from(30.0).unwrap(),
            &page,
            &Speeds::new(),
            NOW,
        )
        .unwrap();
        let route = main.route(None).unwrap();
        assert_eq!(route.floor.get(), 81);
        assert_eq!(route.output, Micro::new(1_000));
        assert_eq!(
            main.route_with_policy(None, &main_policy()).unwrap().floor,
            Floor::ROUTE
        );
    }

    #[test]
    fn main_heartbeat_is_independent_and_auto_policy_is_clipped() {
        let model = ModelId::try_from("gpt-6-luna").unwrap();
        let score = Score::try_from(30.0).unwrap();
        let auto_market = Market::parse(
            model.clone(),
            score,
            &surplus_page(&[main_offer_json("cheap", 20_000, 1_000)]),
            &Speeds::new(),
            NOW,
        )
        .unwrap();
        let main_market = Market::parse_main(
            model,
            score,
            &surplus_page(&[main_offer_json("high", 20_000, 300_000)]),
            &Speeds::new(),
            NOW,
        )
        .unwrap();
        let auto = Heartbeat::with_policy_revision(
            NOW,
            Score::try_from(24.0).unwrap(),
            vec![auto_market],
            main_policy(),
            7,
        );
        assert_eq!(auto.policy().maximum_output_price, CAP);
        assert!(auto.main().is_none());
        let beat = auto.with_main(vec![main_market], main_policy());
        assert_eq!(beat.policy_revision(), 7);
        assert_eq!(beat.routes(NOW).count(), 1);
        let main = beat.main().unwrap();
        assert_eq!(main.at, NOW);
        assert_eq!(main.local, beat.local);
        assert_eq!(main.policy_revision(), 7);
        assert_eq!(main.policy().maximum_output_price, MAIN_CAP);
        assert_eq!(main.routes(NOW).count(), 1);
        assert!(serde_json::to_value(&beat).unwrap().get("main").is_none());
    }

    #[test]
    fn heartbeat_prefers_unused_for_the_same_model_even_when_surplus_is_cheaper() {
        for price in [0.0009, 0.001, 0.0011] {
            let surplus = market(&[offer("s", 0, 1_000)], &Speeds::new());
            let unused = Market::new_unused(
                surplus.model.clone(),
                surplus.score,
                NOW,
                &[unused_offer("s", 0.000001, price, 0)],
                NOW,
            )
            .unwrap();
            let beat = Heartbeat::new(NOW, Score::try_from(24.0).unwrap(), vec![unused, surplus]);
            let venues: Vec<_> = beat.routes(NOW).map(|(_, r)| r.venue).collect();
            assert_eq!(venues, [Venue::UnusedMarket, Venue::Surplus]);
        }
    }
}
