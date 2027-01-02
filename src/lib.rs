#![forbid(unsafe_code)]
#![deny(clippy::print_stderr)]

pub mod actors;
pub mod durable;
pub mod net;
mod observation;
pub mod policy;
pub mod supervisor;
pub use net::{load, save};

#[path = "benchmark.rs"]
pub mod benchmark;
#[path = "markets/heartbeat.rs"]
pub mod heartbeat;
pub mod plan;
pub mod scrub;
pub mod serve;

use serde::Serialize;

pub const FLOOR: f64 = 35.0;
pub const MART: &str = "openai/gpt-6-luna";
pub const FREE_GLM: &str = "z-ai/glm-5.3:free";
pub const HUB: &str = "coding-glm-5.4-free";
pub const NIM: &str = "moonshotai/kimi-k3.1-pro";
pub const MART_INPUT_MICRO: u64 = 200;
pub const MART_OUTPUT_MICRO: u64 = 1_000;
pub const OCTOBER: &str = "deepseek-v4.1-flash-1017";
pub const LUNA: &str = "gpt-6-luna";
pub const SURPLUS: &str = "https://api.surplusintelligence.ai";
pub const UNUSED: &str = "https://unused.market";
pub const MAX_TARGETS: usize = 128;

pub const TARGETS: [&str; 37] = [
    "claude-opus-5.6",
    "claude-fable-5.2",
    "claude-sonnet-5.6",
    "claude-opus-5.5",
    "claude-haiku-5.5",
    "gemini-4-neon",
    "gemini-4-carbon",
    "gemini-helium",
    "gemini-4-hydrogen",
    "gemini-3.8-flash",
    "gemini-3.1-pro",
    "gemini-3.1-pro-preview",
    "gemini-3-flash-preview",
    "gemini-3.1-flash-lite",
    "deepseek-v4.1-flash",
    LUNA,
    OCTOBER,
    "deepseek-v4.1-flash-1214",
    "glm-5.4",
    "glm-5.3-flash",
    "gpt-6.3-astra",
    "gpt-6.2-astra",
    "gpt-6-astra",
    "gpt-6.2-sol",
    "gpt-6.1-sol",
    "gpt-6-sol",
    "gpt-6.1-terra",
    "grok-4.7",
    "hy4",
    "kimi-k3.2-flash",
    "kimi-k3.1-pro",
    "minimax-m4",
    "mistral-5-flash",
    "mistral-5-nano",
    "muse-ember-1.1",
    "qwen4-max",
    "step-5",
];

pub fn beats_local(score: f64, local: f64) -> bool {
    score >= ai_deals_core::domain::MIN_SCORE.get()
        && score <= 100.0
        && local > 0.0
        && score > local
}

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

pub fn valid(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 160
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b".-_".contains(&b))
}

const NON_TEXT_TOKENS: [&str; 7] = [
    "tts", "image", "video", "audio", "voxtral", "whisper", "embed",
];

fn contains_ascii_ignore_case(haystack: &str, needle: &str) -> bool {
    let h = haystack.as_bytes();
    let n = needle.as_bytes();
    !n.is_empty() && h.len() >= n.len() && h.windows(n.len()).any(|w| w.eq_ignore_ascii_case(n))
}

// Version digits delimit family names (InternVL3), but "revision" is not "vision".
fn vision_model(s: &str) -> bool {
    s.split(|c: char| !c.is_ascii_alphabetic()).any(|part| {
        ["vision", "vl", "vlm", "ocr", "internvl"]
            .iter()
            .any(|token| part.eq_ignore_ascii_case(token))
    })
}

pub fn valid_text_model(s: &str) -> bool {
    valid(s)
        && !vision_model(s)
        && !NON_TEXT_TOKENS
            .iter()
            .any(|token| contains_ascii_ignore_case(s, token))
}
