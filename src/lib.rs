#![forbid(unsafe_code)]

mod worker;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
pub use worker::{Assignment, Failure, Router, configuration, failure, reply_budget};

pub const FLOOR: f64 = 35.0;
pub const LOCAL_MODEL: &str = "qwen4-35b-a3b";
pub const MART: &str = "openai/gpt-6-luna";
pub const FREE_GLM: &str = "z-ai/glm-5.3:free";
pub const HUB: &str = "coding-glm-5.4-free";
pub const NIM: &str = "moonshotai/kimi-k3.1-pro";
pub const MART_INPUT_MICRO: u64 = 200;
pub const MART_OUTPUT_MICRO: u64 = 1_000;

pub fn beats_local(score: f64, local: f64) -> bool {
    (20.0..=100.0).contains(&score) && local > 0.0 && score > local
}

// Only these exact provider/model pairs may use supplemental capacity.
#[derive(Serialize)]
pub struct Source {
    pub model: &'static str,
    pub provider: &'static str,
    pub key: &'static str,
    pub url: &'static str,
}

pub const SOURCES: [Source; 4] = [
    Source {
        model: MART,
        provider: "deals-mart",
        key: "MARTLLM_API_KEY",
        url: "https://api.martllm.com/v1",
    },
    Source {
        model: FREE_GLM,
        provider: "openrouter",
        key: "OPENROUTER_API_KEY",
        url: "https://openrouter.ai/api/v1",
    },
    Source {
        model: HUB,
        provider: "deals-hub",
        key: "AIHUBMIX_API_KEY",
        url: "https://aihubmix.com/v1",
    },
    Source {
        model: NIM,
        provider: "deals-nim",
        key: "NVIDIA_API_KEY",
        url: "https://integrate.api.nvidia.com/v1",
    },
];

pub fn source(id: &str) -> Option<&'static Source> {
    SOURCES.iter().find(|s| s.model == id)
}
pub const OCTOBER: &str = "deepseek-v4.1-flash-1017";
pub const LUNA: &str = "gpt-6-luna";
// Hard ceiling in micro-dollars per million output tokens: $0.01/M.
pub const MAX_OUTPUT: u64 = 10_000;
pub const TTL_MS: i64 = 90_000;
// Surplus minNN routes. Each offer is routed through the tightest floor its own discount
// satisfies, so a seller that slips from 99% to 98% stays usable instead of dropping out.
pub const MIN_FLOOR: u8 = 90;
pub const MAX_FLOOR: u8 = 99;
// Only configured OMP worker routes, never a model supplied by a marketplace.
pub const TARGETS: [&str; 7] = [
    LUNA,
    OCTOBER,
    "deepseek-v4.1-flash-1214",
    "glm-5.4",
    "gpt-6.2-sol",
    "gpt-6.1-sol",
    "gpt-6-sol",
];

fn discount(list: u128, ask: u128) -> Option<u128> {
    (list > 0 && ask <= list).then(|| (list - ask) * 100 / list)
}

/// Highest minNN floor an offer clears. The gateway gates every request at both ends of its
/// output range: the prompt alone (input prices only) and the prompt plus `max_tokens` of
/// output. Any blend lies between the two per-side discounts, so the weaker side is a floor
/// the gateway never rejects. Integer percent, rounded down, so it never overstates a discount.
pub fn floor_for(list_in: u128, ask_in: u128, list_out: u128, ask_out: u128) -> Option<u8> {
    let percent = discount(list_in, ask_in)?.min(discount(list_out, ask_out)?);
    let floor = u8::try_from(percent.min(u128::from(MAX_FLOOR))).ok()?;
    (floor >= MIN_FLOOR).then_some(floor)
}

fn rank(a: &Sale, b: &Sale) -> std::cmp::Ordering {
    // Intelligence first; among equals the cheaper offer, then a stable seller order.
    a.score
        .total_cmp(&b.score)
        .then_with(|| b.output_micro.cmp(&a.output_micro))
        .then_with(|| b.provider_id.cmp(&a.provider_id))
}

pub fn valid(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 160
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b".-_".contains(&b))
}

pub fn fresh(ms: i64, now: i64) -> bool {
    (0..TTL_MS).contains(&now.saturating_sub(ms))
}

#[derive(Serialize, Deserialize)]
pub struct Sale {
    pub model: String,
    pub provider_id: String,
    pub output_micro: u64,
    pub score: f64,
    pub book_ms: i64,
    #[serde(default)]
    pub since_ms: i64,
    /// minNN floor for Surplus targets; zero for supplemental sources.
    #[serde(default)]
    pub floor: u8,
}

impl Sale {
    fn eligible(&self, issued: i64, now: i64, local: f64) -> bool {
        self.since_ms > 0
            && self.since_ms <= issued
            && self.book_ms <= issued
            && issued <= now
            && fresh(self.book_ms, now)
            && self.output_micro <= MAX_OUTPUT
            && beats_local(self.score, local)
            && valid(&self.provider_id)
            && match source(&self.model) {
                Some(s) => {
                    self.provider_id == s.provider
                        && self.output_micro
                            <= if s.model == MART {
                                MART_OUTPUT_MICRO
                            } else {
                                0
                            }
                }
                None => {
                    TARGETS.contains(&self.model.as_str())
                        && (MIN_FLOOR..=MAX_FLOOR).contains(&self.floor)
                }
            }
    }
}

#[derive(Default, Serialize, Deserialize)]
pub struct Heartbeat {
    pub at_ms: i64,
    #[serde(default)]
    pub local_score: Option<f64>,
    pub sale: Option<Sale>,
    #[serde(default)]
    pub retained: Vec<Sale>,
}

impl Heartbeat {
    fn offers(&self) -> impl Iterator<Item = &Sale> {
        self.sale.iter().chain(&self.retained)
    }

    /// The smartest eligible offer under the price ceiling; the cheaper one breaks ties.
    pub fn winner(&self, now: i64, allowed: impl Fn(&Sale) -> bool) -> Option<&Sale> {
        let local = self.local_score?;
        self.offers()
            .filter(|s| s.eligible(self.at_ms, now, local) && allowed(s))
            .max_by(|a, b| rank(a, b))
    }

    pub fn renewals(&self, offers: &mut [Sale], at_ms: i64) {
        // An interruption ends a pin even if its worker slept through the entire gap.
        // A floor change is not an interruption: identity is model and seller only.
        let prior: BTreeMap<_, _> = self
            .offers()
            .filter(|s| {
                self.local_score
                    .is_some_and(|local| s.eligible(self.at_ms, at_ms, local))
            })
            .map(|s| ((s.model.as_str(), s.provider_id.as_str()), s.since_ms))
            .collect();
        for sale in offers {
            sale.since_ms = prior
                .get(&(sale.model.as_str(), sale.provider_id.as_str()))
                .copied()
                .unwrap_or(at_ms);
        }
    }

    pub fn choose(mut offers: Vec<Sale>, at_ms: i64, local: f64) -> Self {
        offers.retain(|s| s.eligible(at_ms, at_ms, local));
        // Timers never need credentials. A worker chooses optional sources in its own process,
        // so the headline sale is always a Surplus offer; everything else stays retained.
        let best = offers
            .iter()
            .enumerate()
            .filter(|(_, s)| source(&s.model).is_none())
            .max_by(|(_, a), (_, b)| rank(a, b))
            .map(|(i, _)| i);
        let sale = best.map(|i| offers.swap_remove(i));
        Self {
            at_ms,
            local_score: Some(local),
            sale,
            retained: offers,
        }
    }
}
