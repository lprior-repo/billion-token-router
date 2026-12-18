#![forbid(unsafe_code)]

mod worker;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
pub use worker::{Assignment, Failure, Router, configuration, failure, reply_budget, tier};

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
pub const MAX_OUTPUT: u64 = 50_000;
pub const TTL_MS: i64 = 90_000;
// Only configured OMP worker routes, never a model supplied by a marketplace.
pub const TARGETS: [(&str, u64); 7] = [
    (LUNA, 99),
    (OCTOBER, 90),
    ("deepseek-v4.1-flash-1214", 90),
    ("glm-5.4", 90),
    ("gpt-6.2-sol", 99),
    ("gpt-6.1-sol", 99),
    ("gpt-6-sol", 99),
];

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
}

impl Sale {
    fn quality(&self) -> bool {
        !matches!(self.model.as_str(), OCTOBER | LUNA | MART | FREE_GLM) && self.score >= FLOOR
    }

    fn eligible(&self, bulk: bool, issued: i64, now: i64, local: f64) -> bool {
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
                None => TARGETS.iter().any(|(id, _)| *id == self.model),
            }
            && (self.quality()
                || (bulk && matches!(self.model.as_str(), LUNA | OCTOBER | MART | FREE_GLM)))
    }
}

#[derive(Default, Serialize, Deserialize)]
pub struct Heartbeat {
    pub at_ms: i64,
    #[serde(default)]
    pub local_score: Option<f64>,
    pub sale: Option<Sale>,
    #[serde(default)]
    pub bulk: Option<Sale>,
    #[serde(default)]
    pub retained: Vec<Sale>,
}

impl Heartbeat {
    fn offers(&self) -> impl Iterator<Item = &Sale> {
        self.sale.iter().chain(&self.bulk).chain(&self.retained)
    }

    pub fn winner(&self, bulk: bool, now: i64, allowed: impl Fn(&Sale) -> bool) -> Option<&Sale> {
        let local = self.local_score?;
        let primary = if bulk && self.bulk.as_ref().is_some_and(|s| fresh(s.book_ms, now)) {
            self.bulk
                .as_ref()
                .filter(|s| s.eligible(true, self.at_ms, now, local))
        } else {
            self.sale
                .as_ref()
                .filter(|s| s.eligible(false, self.at_ms, now, local))
        };
        let extra = self
            .retained
            .iter()
            .filter(|s| source(&s.model).is_some() && s.eligible(bulk, self.at_ms, now, local));
        primary
            .into_iter()
            .chain(extra)
            .filter(|s| allowed(s))
            .max_by(|a, b| {
                let price = b.output_micro.cmp(&a.output_micro);
                let quality = a.score.total_cmp(&b.score);
                if bulk {
                    price.then(quality)
                } else {
                    quality.then(price)
                }
            })
    }

    pub fn renewals(&self, offers: &mut [Sale], at_ms: i64) {
        // An interruption ends a pin even if its worker slept through the entire gap.
        let prior: BTreeMap<_, _> = self
            .offers()
            .filter(|s| {
                self.local_score
                    .is_some_and(|local| s.eligible(true, self.at_ms, at_ms, local))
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
        offers.retain(|s| s.eligible(true, at_ms, at_ms, local));
        // Timers never need credentials. A worker chooses optional sources in its own process.
        let quality = offers
            .iter()
            .enumerate()
            .filter(|(_, s)| s.quality() && source(&s.model).is_none())
            .max_by(|(_, a), (_, b)| {
                a.score
                    .total_cmp(&b.score)
                    .then_with(|| b.output_micro.cmp(&a.output_micro))
            })
            .map(|(i, _)| i);
        let sale = quality.map(|i| offers.swap_remove(i));
        // No override when the quality winner is also cheapest.
        let cheapest = offers
            .iter()
            .enumerate()
            .filter(|(_, s)| {
                source(&s.model).is_none()
                    && sale
                        .as_ref()
                        .is_none_or(|q| s.output_micro < q.output_micro)
            })
            .min_by(|(_, a), (_, b)| {
                a.output_micro
                    .cmp(&b.output_micro)
                    .then_with(|| b.score.total_cmp(&a.score))
            })
            .map(|(i, _)| i);
        let bulk = cheapest.map(|i| offers.swap_remove(i));
        Self {
            at_ms,
            local_score: Some(local),
            sale,
            bulk,
            retained: offers,
        }
    }
}
