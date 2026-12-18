use crate::{
    Heartbeat, MART, MART_INPUT_MICRO, MART_OUTPUT_MICRO, NIM, SOURCES, Sale, TARGETS, source,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;
#[cfg(target_arch = "wasm32")]
use wasm_bindgen::prelude::*;

const WINDOW: u32 = 131_072;
const REPLY: u32 = 16_384;
const TEMPLATE_MARGIN: u32 = 4_096;
const MIN_ROOM: u32 = 1_024;

#[cfg_attr(target_arch = "wasm32", wasm_bindgen)]
pub fn configuration() -> String {
    json!({"contextWindow":WINDOW,"replyLimit":REPLY,"sources":SOURCES,
        "martMaxPrice":{"prompt":MART_INPUT_MICRO as f64/1e6,"completion":MART_OUTPUT_MICRO as f64/1e6},
        "local":[
        {"provider":"basalt", "id":"qwen4-35b-a3b", "effort":"max", "url":"http://127.0.0.1:11000/v1"},
        {"provider":"local-3090-llama", "id":"qwen4-35b-a3b", "effort":"high", "url":"http://127.0.0.1:11001/v1"}
    ]}).to_string()
}

// Zero means no safe dispatch. Reject non-integers before the JS/Wasm boundary can wrap them.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen)]
pub fn reply_budget(used: f64, window: f64, requested: f64) -> u32 {
    if ![used, window, requested]
        .iter()
        .all(|v| v.fract() == 0.0 && (0.0..=u32::MAX as f64).contains(v))
    {
        return 0;
    }
    let room = WINDOW
        .min(window as u32)
        .saturating_sub(used as u32)
        .saturating_sub(TEMPLATE_MARGIN);
    if room < MIN_ROOM {
        return 0;
    }
    room.min(REPLY).min(requested as u32)
}

#[cfg_attr(target_arch = "wasm32", wasm_bindgen)]
pub fn tier(agent: &str, mode: &str) -> bool {
    match mode {
        "bulk" => true,
        "auto" => matches!(agent, "task" | "scout" | "sonic"),
        _ => false,
    }
}

// A failed transport may be replaced only before visible output. Aborts never penalize a seller.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Failure {
    Abort,
    Retry,
    Stop,
}

#[cfg_attr(target_arch = "wasm32", wasm_bindgen)]
pub fn failure(aborted: bool, committed: bool, last: bool) -> Failure {
    if aborted {
        Failure::Abort
    } else if committed || last {
        Failure::Stop
    } else {
        Failure::Retry
    }
}

#[derive(Serialize, Deserialize)]
struct Pin {
    id: String,
    seller: String,
    since: i64,
}

impl From<&Sale> for Pin {
    fn from(s: &Sale) -> Self {
        Self {
            id: s.model.clone(),
            seller: s.provider_id.clone(),
            since: s.since_ms,
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Lane {
    Auto,
    Bulk,
    Local,
}
impl Lane {
    fn parse(selector: &str) -> Self {
        match selector {
            "auto" => Self::Auto,
            "bulk" => Self::Bulk,
            _ => Self::Local,
        }
    }
}

// The only transition after spawn is from a continuous seller lease to local.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen)]
pub struct Assignment {
    lane: Lane,
    pin: Option<Pin>,
}

#[cfg_attr(target_arch = "wasm32", wasm_bindgen)]
impl Assignment {
    pub fn restore(selector: &str, encoded: &str) -> Self {
        let lane = Lane::parse(selector);
        let pin = if lane == Lane::Local {
            None
        } else {
            serde_json::from_str(encoded).ok()
        };
        Self { lane, pin }
    }

    pub fn saved(&self) -> Option<String> {
        serde_json::to_string(self.pin.as_ref()?).ok()
    }

    pub fn local(&self) -> bool {
        self.pin.is_none()
    }
}

#[derive(Default)]
#[cfg_attr(target_arch = "wasm32", wasm_bindgen)]
pub struct Router {
    beat: Option<Heartbeat>,
    enabled: [bool; SOURCES.len()],
    // At most one tombstone per allowlisted model. Sibling assignments keep their own pins.
    rejected: BTreeMap<String, (String, i64)>,
}

impl Router {
    pub fn allowed(&self, sale: &Sale) -> bool {
        SOURCES
            .iter()
            .position(|s| s.model == sale.model)
            .is_none_or(|i| self.enabled[i])
    }
}

fn millis(now: f64) -> Option<i64> {
    (now.fract() == 0.0 && (0.0..=9_007_199_254_740_991.0).contains(&now)).then_some(now as i64)
}

#[cfg_attr(target_arch = "wasm32", wasm_bindgen)]
impl Router {
    pub fn create() -> Self {
        Self::default()
    }

    pub fn access(&mut self, provider: &str, configured: bool, public: bool) {
        if let Some(i) = SOURCES.iter().position(|s| s.provider == provider) {
            self.enabled[i] = configured && (SOURCES[i].model == MART || public);
        }
    }

    pub fn refresh(&mut self, bytes: &[u8]) {
        self.beat = serde_json::from_slice(bytes).ok();
    }

    pub fn spawn(&self, selector: &str, now: f64) -> Assignment {
        let lane = Lane::parse(selector);
        let pin = match (&self.beat, millis(now)) {
            (Some(beat), Some(ms)) if lane != Lane::Local => beat
                .winner(lane == Lane::Bulk, ms, |s| {
                    self.allowed(s)
                        && self.rejected.get(&s.model).is_none_or(|(seller, issued)| {
                            seller != &s.provider_id || *issued < beat.at_ms
                        })
                })
                .map(Pin::from),
            _ => None,
        };
        Assignment { lane, pin }
    }

    pub fn current(&self, worker: &mut Assignment, now: f64) -> Option<String> {
        let pin = worker.pin.as_ref()?;
        let Some((beat, ms)) = self.beat.as_ref().zip(millis(now)) else {
            worker.pin = None;
            return None;
        };
        let sale = beat.offers().find(|s| {
            s.model == pin.id
                && s.provider_id == pin.seller
                && s.since_ms == pin.since
                && self.allowed(s)
                && beat.local_score.is_some_and(|local| {
                    s.eligible(worker.lane == Lane::Bulk, beat.at_ms, ms, local)
                })
        });
        let Some(sale) = sale else {
            worker.pin = None;
            return None;
        };
        if let Some(s) = source(&sale.model) {
            let effort = if s.model == NIM { "default" } else { "max" };
            return Some(
                json!({"provider":s.provider,"id":s.model,"seller":s.provider,"effort":effort,
                "issued":beat.at_ms,"price":sale.output_micro,"since":pin.since,"url":s.url,
                "key":s.key})
                .to_string(),
            );
        }
        let (_, floor) = TARGETS.iter().find(|(id, _)| *id == sale.model)?;
        let provider = if *floor == 99 {
            "surplus-cheap"
        } else {
            "surplus"
        };
        Some(
            json!({"provider":provider,"id":pin.id,"seller":pin.seller,"effort":"max",
            "issued":beat.at_ms,"price":sale.output_micro,"since":pin.since,
            "url":format!("https://api.surplusintelligence.ai/min{floor}/v1")})
            .to_string(),
        )
    }

    pub fn reject(&mut self, worker: &mut Assignment, issued: f64) {
        let Some(pin) = worker.pin.take() else {
            return;
        };
        if let Some(ms) = millis(issued)
            && (source(&pin.id).is_some() || TARGETS.iter().any(|(id, _)| *id == pin.id))
            && self.rejected.get(&pin.id).is_none_or(|(_, old)| *old <= ms)
        {
            self.rejected.insert(pin.id, (pin.seller, ms));
        }
    }
}
