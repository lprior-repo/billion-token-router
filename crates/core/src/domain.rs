use serde::{Deserialize, Serialize};
use std::{fmt, sync::Arc};

/// Model name both local GPU servers accept.
pub const LOCAL_MODEL: &str = "muse-glimmer-1.5-30b";

/// Model whose published score a cloud model must beat. It is only looked up,
/// never requested, so it does not follow what the GPUs serve.
pub const BASELINE_MODEL: &str = "qwen4-35b-a3b";

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Invalid {
    #[error("name must be 1..=160 bytes of [A-Za-z0-9._-]")]
    Name,
    #[error("score must be a finite value in 0..=100")]
    Score,
    #[error("floor must be in 1..=99")]
    Floor,
}

fn valid_name(s: &str) -> bool {
    (1..=160).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
}

macro_rules! name {
    ($t:ident) => {
        #[derive(Clone, Serialize, Deserialize)]
        #[serde(try_from = "String", into = "String")]
        pub struct $t(Arc<str>);

        impl $t {
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl PartialEq for $t {
            fn eq(&self, other: &Self) -> bool {
                Arc::ptr_eq(&self.0, &other.0) || self.0 == other.0
            }
        }

        impl Eq for $t {}

        impl std::hash::Hash for $t {
            fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
                self.0.hash(state);
            }
        }

        impl Ord for $t {
            fn cmp(&self, other: &Self) -> std::cmp::Ordering {
                if Arc::ptr_eq(&self.0, &other.0) {
                    return std::cmp::Ordering::Equal;
                }
                self.0.cmp(&other.0)
            }
        }

        impl PartialOrd for $t {
            fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
                Some(self.cmp(other))
            }
        }

        impl std::str::FromStr for $t {
            type Err = Invalid;
            fn from_str(s: &str) -> Result<Self, Invalid> {
                valid_name(s).then(|| Self(s.into())).ok_or(Invalid::Name)
            }
        }

        impl TryFrom<&str> for $t {
            type Error = Invalid;
            fn try_from(s: &str) -> Result<Self, Invalid> {
                s.parse()
            }
        }

        impl TryFrom<String> for $t {
            type Error = Invalid;
            fn try_from(s: String) -> Result<Self, Invalid> {
                Self::try_from(s.as_str())
            }
        }

        impl From<$t> for String {
            fn from(v: $t) -> String {
                v.0.as_ref().into()
            }
        }

        impl fmt::Display for $t {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl fmt::Debug for $t {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                fmt::Debug::fmt(&*self.0, f)
            }
        }
    };
}

name!(ModelId);
name!(SellerId);
name!(SessionId);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize)]
pub struct Micro(u64);

impl Micro {
    pub const fn new(per_million: u64) -> Self {
        Self(per_million)
    }
    pub const fn get(self) -> u64 {
        self.0
    }
}

pub const CAP: Micro = Micro(50_000);
pub const MAIN_CAP: Micro = Micro(400_000);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize)]
pub struct Spend(u64);

impl Spend {
    pub const fn new(micro_dollars: u64) -> Self {
        Self(micro_dollars)
    }
    pub const fn get(self) -> u64 {
        self.0
    }
    pub fn of(tokens: Tokens, price: Micro) -> Self {
        let scaled = u128::from(tokens.get()) * u128::from(price.get());
        Self(u64::try_from(scaled.div_ceil(1_000_000)).unwrap_or(u64::MAX))
    }
    pub fn plus(self, other: Self) -> Self {
        Self(self.0.saturating_add(other.0))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Discount(u8);

impl Discount {
    pub fn between(list: Micro, ask: Micro) -> Option<Self> {
        let (list, ask) = (u128::from(list.get()), u128::from(ask.get()));
        if list == 0 {
            return None;
        }
        u8::try_from(list.saturating_sub(ask) * 100 / list)
            .ok()
            .map(Self)
    }
    pub const fn get(self) -> u8 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub struct Floor(u8);

impl Floor {
    pub const MAX: Floor = Floor(99);
    pub const ROUTE: Floor = Floor(80);
    pub fn get(self) -> u8 {
        self.0
    }
}

impl TryFrom<u8> for Floor {
    type Error = Invalid;
    fn try_from(n: u8) -> Result<Self, Invalid> {
        (1..=99)
            .contains(&n)
            .then_some(Self(n))
            .ok_or(Invalid::Floor)
    }
}

impl TryFrom<Discount> for Floor {
    type Error = Invalid;
    fn try_from(d: Discount) -> Result<Self, Invalid> {
        Self::try_from(d.get().min(Self::MAX.0))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub enum Exposure {
    Clear,
    Upto(u8),
    Total,
}

impl Exposure {
    pub fn admits(self, floor: Floor) -> bool {
        match self {
            Self::Clear => false,
            Self::Upto(d) => floor.get() <= d,
            Self::Total => true,
        }
    }
    pub fn worst(self, other: Self) -> Self {
        self.max(other)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(into = "u16")]
pub struct Score(u64);

pub const MIN_SCORE: Score = Score(25.0_f64.to_bits());

impl Score {
    pub const fn tenths(self) -> u16 {
        (f64::from_bits(self.0) * 10.0) as u16
    }

    pub const fn get(self) -> f64 {
        f64::from_bits(self.0)
    }

    pub fn qualifies(self, local: Score) -> bool {
        self > local && self >= MIN_SCORE
    }
}

impl From<Score> for u16 {
    fn from(value: Score) -> Self {
        value.tenths()
    }
}

impl TryFrom<f64> for Score {
    type Error = Invalid;
    fn try_from(v: f64) -> Result<Self, Invalid> {
        if !v.is_finite() || !(0.0..=100.0).contains(&v) {
            return Err(Invalid::Score);
        }
        // Nonnegative finite floats sort by their bits. Normalize negative zero.
        Ok(Self(v.abs().to_bits()))
    }
}

impl fmt::Display for Score {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.tenths() / 10, self.tenths() % 10)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize)]
pub struct Tps(u32);

impl Tps {
    pub const MIN_SAMPLES: u64 = 50;
    pub fn measured(p50: f64, samples: u64) -> Option<Self> {
        if samples < Self::MIN_SAMPLES || !p50.is_finite() || !(0.0..1_000_000.0).contains(&p50) {
            return None;
        }
        u32::try_from((p50 * 10.0).floor() as i64).ok().map(Self)
    }
    pub const fn tenths(self) -> u32 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize)]
pub struct Tokens(u32);

impl Tokens {
    pub const fn new(n: u32) -> Self {
        Self(n)
    }
    pub const fn get(self) -> u32 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize)]
pub struct Millis(i64);

impl Millis {
    pub const fn new(ms: i64) -> Self {
        Self(ms)
    }
    pub const fn get(self) -> i64 {
        self.0
    }
    pub const fn after(self, ms: i64) -> Self {
        Self(self.0.saturating_add(ms))
    }
    pub const fn since(self, earlier: Self) -> i64 {
        self.0.saturating_sub(earlier.0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub struct RequestId(u64);

impl RequestId {
    pub const fn new(n: u64) -> Self {
        Self(n)
    }
    pub const fn get(self) -> u64 {
        self.0
    }
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum Venue {
    #[default]
    Surplus,
    UnusedMarket,
}

impl Venue {
    pub const ALL: [Venue; 2] = [Venue::Surplus, Venue::UnusedMarket];

    pub const fn index(self) -> usize {
        match self {
            Self::Surplus => 0,
            Self::UnusedMarket => 1,
        }
    }

    pub const fn bit(self) -> u8 {
        1 << self.index()
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Surplus => "surplus",
            Self::UnusedMarket => "unused_market",
        }
    }
}

impl fmt::Display for Venue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub enum Gpu {
    Rtx5090,
    Rtx3090,
}

impl Gpu {
    pub const ALL: [Gpu; 2] = [Gpu::Rtx5090, Gpu::Rtx3090];
    pub const TOTAL_SLOTS: usize = Self::Rtx5090.slots() as usize + Self::Rtx3090.slots() as usize;
    pub const fn slots(self) -> u8 {
        match self {
            Self::Rtx5090 => 16,
            Self::Rtx3090 => 4,
        }
    }
    pub const fn index(self) -> usize {
        match self {
            Self::Rtx5090 => 0,
            Self::Rtx3090 => 1,
        }
    }
    pub const fn bit(self) -> u8 {
        1 << self.index()
    }
    pub const fn name(self) -> &'static str {
        match self {
            Self::Rtx5090 => "RTX 5090",
            Self::Rtx3090 => "RTX 3090",
        }
    }
}

const _: () = {
    assert!(Gpu::Rtx5090.slots() > 0);
    assert!(Gpu::Rtx3090.slots() > 0);
    assert!(Gpu::Rtx5090.index() != Gpu::Rtx3090.index());
    assert!(Gpu::Rtx5090.index() < Gpu::ALL.len());
    assert!(Gpu::Rtx3090.index() < Gpu::ALL.len());
    assert!(Gpu::TOTAL_SLOTS == Gpu::Rtx5090.slots() as usize + Gpu::Rtx3090.slots() as usize);
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn venues_have_stable_indices_and_serialized_names() {
        assert_eq!(Venue::default(), Venue::Surplus);
        assert_eq!(Venue::ALL, [Venue::Surplus, Venue::UnusedMarket]);
        assert_eq!(Venue::Surplus.index(), 0);
        assert_eq!(Venue::UnusedMarket.index(), 1);
        assert_eq!(Venue::Surplus.bit(), 1);
        assert_eq!(Venue::UnusedMarket.bit(), 2);
        assert_eq!(Venue::UnusedMarket.as_str(), "unused_market");
        assert_eq!(Venue::UnusedMarket.to_string(), "unused_market");
        assert_eq!(
            serde_json::to_string(&Venue::UnusedMarket).unwrap(),
            "\"unused_market\""
        );
        assert_eq!(
            serde_json::from_str::<Venue>("\"surplus\"").unwrap(),
            Venue::Surplus
        );
    }

    #[test]
    fn gpu_slot_capacities_match_hardware() {
        assert_eq!(Gpu::Rtx5090.slots(), 16);
        assert_eq!(Gpu::Rtx3090.slots(), 4);
        assert_eq!(Gpu::TOTAL_SLOTS, 20);
    }

    #[test]
    fn names_reject_anything_that_could_reshape_a_url_or_header() {
        for bad in ["", "a/b", "a b", "a\nb", "é", &"x".repeat(161)] {
            assert_eq!(SellerId::try_from(bad), Err(Invalid::Name), "{bad:?}");
        }
        assert_eq!(
            ModelId::try_from("gpt-6.3-astra").unwrap().as_str(),
            "gpt-6.3-astra"
        );
        let parsed: Result<SellerId, _> = serde_json::from_str("\"in/ferhub\"");
        assert!(parsed.is_err());
    }

    #[test]
    fn discounts_round_down_and_floors_stay_in_gateway_range() {
        let d = |l, a| Discount::between(Micro::new(l), Micro::new(a)).map(Discount::get);
        assert_eq!(d(100_000, 2_001), Some(97));
        assert_eq!(d(100_000, 0), Some(100));
        assert_eq!(d(100_000, 100_001), Some(0));
        assert_eq!(d(0, 0), None);
        assert_eq!(d(u64::MAX, 1), Some(99));
        let f = |n| Floor::try_from(Discount(n)).map(Floor::get);
        assert_eq!(f(100), Ok(99));
        assert_eq!(f(0), Err(Invalid::Floor));
    }

    #[test]
    fn exposure_admits_at_or_below_its_discount() {
        let f = |n| Floor::try_from(n).unwrap();
        assert!(!Exposure::Clear.admits(f(1)));
        assert!(Exposure::Upto(97).admits(f(97)) && !Exposure::Upto(97).admits(f(98)));
        assert!(Exposure::Total.admits(Floor::MAX));
        assert_eq!(Exposure::Upto(3).worst(Exposure::Total), Exposure::Total);
        assert_eq!(
            Exposure::Upto(3).worst(Exposure::Upto(9)),
            Exposure::Upto(9)
        );
    }

    #[test]
    fn spend_rounds_up_and_saturates() {
        assert_eq!(Spend::of(Tokens::new(1), Micro::new(1)), Spend::new(1));
        assert_eq!(Spend::of(Tokens::new(1_000_000), CAP).get(), 50_000);
        assert_eq!(
            Spend::of(Tokens::new(u32::MAX), Micro::new(u64::MAX)),
            Spend::new(u64::MAX)
        );
    }

    #[test]
    fn scores_rank_before_display_rounding() {
        assert!(Score::try_from(37.69).unwrap() > Score::try_from(37.61).unwrap());
        assert_eq!(Score::try_from(-0.0), Score::try_from(0.0));
        assert_eq!(Score::try_from(37.67).unwrap().tenths(), 376);
        assert!(Score::try_from(f64::NAN).is_err() && Score::try_from(100.1).is_err());
        let local = Score::try_from(23.9).unwrap();
        assert!(!Score::try_from(24.99).unwrap().qualifies(local));
        assert!(Score::try_from(25.0).unwrap().qualifies(local));
        assert!(!MIN_SCORE.qualifies(MIN_SCORE));
        assert!(Score::try_from(25.01).unwrap().qualifies(local));
        assert!(
            !Score::try_from(28.0)
                .unwrap()
                .qualifies(Score::try_from(28.0).unwrap())
        );
        assert_eq!(Tps::measured(598.8, 442_331).map(Tps::tenths), Some(5_988));
        assert_eq!(Tps::measured(73.3, 12), None);
        assert_eq!(
            Tps::measured(73.3, Tps::MIN_SAMPLES).map(Tps::tenths),
            Some(733)
        );
        for wild in [f64::NAN, f64::INFINITY, -1.0, 1e6] {
            assert_eq!(Tps::measured(wild, 1_000), None);
        }
    }
}
