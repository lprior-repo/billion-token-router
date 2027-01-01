use crate::domain::{CAP, Discount, Exposure, Floor, Micro, Millis, ModelId, Score, SellerId, Tps};
use arrayvec::ArrayVec;
use serde::{Deserialize, Serialize};
use serde_json::Number;
use std::{cmp::Reverse, collections::BTreeMap, sync::Arc};

pub const MAX_SELLERS: usize = 8;
pub const MAX_OFFERS: usize = 4_096;
pub const TTL_MS: i64 = 90_000;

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

#[derive(Deserialize)]
struct Page {
    model: String,
    book_as_of: i64,
    offers: Vec<Offer>,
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
    pub sellers: Vec<Seller>,
}

struct Tally {
    best: Option<(Floor, Micro)>,
    exposure: Exposure,
    input: Micro,
    prices: Vec<(Floor, Micro)>,
}

fn merge(tally: &mut BTreeMap<SellerId, Tally>, ask: Ask) {
    let entry = tally.entry(ask.seller).or_insert(Tally {
        best: None,
        exposure: Exposure::Clear,
        input: Micro::default(),
        prices: Vec::new(),
    });
    if ask.output > CAP {
        entry.exposure = entry.exposure.worst(ask.exposure);
        return;
    }
    if let (true, Some(floor)) = (ask.live, ask.floor)
        && floor >= Floor::ROUTE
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

impl Market {
    pub fn new(
        model: ModelId,
        score: Score,
        book: Millis,
        offers: &[Offer],
        speeds: &Speeds,
        now: Millis,
    ) -> Result<Self, BookError> {
        if offers.len() > MAX_OFFERS {
            return Err(BookError::Oversized);
        }
        if !(0..TTL_MS).contains(&now.since(book)) {
            return Err(BookError::Stale);
        }
        let mut tally = BTreeMap::new();
        offers
            .iter()
            .filter_map(Ask::read)
            .for_each(|a| merge(&mut tally, a));
        let mut sellers: Vec<Seller> = tally
            .into_iter()
            .filter_map(|(id, t)| {
                let (floor, output) = t.best?;
                let tps = speeds.get(&id).copied();
                let exposure = t.exposure;
                (floor >= Floor::ROUTE && !exposure.admits(floor)).then_some(Seller {
                    id,
                    input: t.input,
                    output,
                    floor,
                    exposure,
                    tps,
                    prices: t.prices,
                })
            })
            .collect();
        sellers.sort_by(|a, b| a.rank().cmp(&b.rank()));
        Ok(Self {
            model,
            score,
            book,
            sellers,
        })
    }

    pub fn parse(
        model: ModelId,
        score: Score,
        json: &[u8],
        speeds: &Speeds,
        now: Millis,
    ) -> Result<Self, BookError> {
        let page: Page =
            serde_json::from_slice(json).map_err(|e| BookError::Json(e.to_string()))?;
        if page.model != model.as_str() {
            return Err(BookError::Mismatch);
        }
        Self::new(
            model,
            score,
            Millis::new(page.book_as_of),
            &page.offers,
            speeds,
            now,
        )
    }

    pub fn fresh(&self, now: Millis) -> bool {
        (0..TTL_MS).contains(&now.since(self.book))
    }

    pub fn reach(&self, route: &Route) -> (Option<Tps>, Micro) {
        self.sellers
            .iter()
            .filter(|s| route.serves(&s.id))
            .fold((None, Micro::new(u64::MAX)), |(tps, out), s| {
                (tps.max(s.tps), out.min(s.output))
            })
    }

    pub fn route(&self, affinity: Option<&SellerId>) -> Option<Route> {
        // A single gateway discount must exclude every expensive ask while
        // still admitting at least one in-budget ask from each selected seller.
        let preferred = affinity.and_then(|id| self.sellers.iter().find(|s| s.id == *id));
        let others = self.sellers.iter().filter(|s| Some(&s.id) != affinity);
        let mut floor = Floor::ROUTE;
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
pub struct ValueRank(bool, u64, Score);

impl ValueRank {
    pub fn of(score: Score, price: Micro) -> Self {
        if price.get() == 0 {
            Self(true, score.get().to_bits(), score)
        } else {
            Self(
                false,
                (score.get() / price.get() as f64).abs().to_bits(),
                score,
            )
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct Heartbeat {
    pub at: Millis,
    pub local: Score,
    markets: Vec<Market>,
    #[serde(skip)]
    ready: Vec<(usize, Arc<Route>)>,
}

impl Heartbeat {
    pub fn new(at: Millis, local: Score, mut markets: Vec<Market>) -> Self {
        markets.retain(|m| m.score.qualifies(local) && !m.sellers.is_empty());
        let mut pairs: Vec<(Market, Arc<Route>)> = markets
            .into_iter()
            .filter_map(|m| {
                let route = Arc::new(m.route(None)?);
                Some((m, route))
            })
            .collect();
        pairs.sort_by(|(am, ar), (bm, br)| {
            let (a_speed, a_min) = am.reach(ar);
            let (b_speed, b_min) = bm.reach(br);
            (
                Reverse(ValueRank::of(am.score, ar.output)),
                Reverse(a_speed),
                ar.output,
                a_min,
                &am.model,
            )
                .cmp(&(
                    Reverse(ValueRank::of(bm.score, br.output)),
                    Reverse(b_speed),
                    br.output,
                    b_min,
                    &bm.model,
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
        }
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
    use serde_json::json;

    const NOW: Millis = Millis::new(1_000_000);

    fn offer(seller: &str, input: u64, output: u64) -> Offer {
        serde_json::from_value(json!({"provider_id":seller,"healthy":true,"available":true,
            "pricing_mode":"per_token","direct_input_per_1m":100_000,"direct_output_per_1m":500_000,
            "effective_input_per_1m":input,"effective_output_per_1m":output}))
        .unwrap()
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
    fn heartbeat_ranks_value_per_dollar_then_speed_and_enforces_aa_floor() {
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
            ["sol-free", "qwen-free", "dsk", "glm-5.4", "sol-paid"]
        );
        assert_eq!(beat.candidates(NOW.after(TTL_MS)).count(), 0);
    }

    #[test]
    fn heartbeat_ranks_value_within_five_cent_cap_and_rejects_under_25_aa() {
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
                ("luna-steal", 100),
                ("mistral-nano", 20_954),
                ("mistral-flash", 45_560),
                ("inkling", 50_000),
            ]
        );
    }
}
