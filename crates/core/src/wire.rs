use crate::{
    book::Route,
    core::{Attempt, Dispatch, Lane, Usage},
    domain::{LOCAL_MODEL, ModelId, SessionId, Spend, Tokens, Venue},
};
use arrayvec::ArrayString;
use bytes::Bytes;
use memchr::memchr;
use serde::{Deserialize, de::IgnoredAny};
use sonic_rs::JsonValueTrait as _;
use std::{borrow::Cow, fmt::Write as _, io::Write as _};

pub const MAX_BODY: usize = 64 * 1024 * 1024;
pub const PRECOMMIT_LIMIT: usize = 256 * 1024;
pub const TAIL: usize = 16 * 1024;
const MAX_FIELDS: usize = 256;
const TEMPLATE_UNITS: usize = 96;
const MESSAGE_UNITS: usize = 12;
const TOOL_UNITS: usize = 24;

const CONTROLS: [&str; 18] = [
    "ai_deals_root",
    "ai_deals_session",
    "model",
    "provider_url",
    "provider_base_url",
    "reasoning_effort",
    "reasoning",
    "enable_thinking",
    "thinking",
    "provider",
    "providers_blocked",
    "provider_order",
    "si_route",
    "max_price",
    "max_tokens",
    "max_completion_tokens",
    "stream_options",
    "chat_template_kwargs",
];
const TEMPLATE_CONTROLS: [&str; 4] = [
    "enable_thinking",
    "reasoning_effort",
    "thinking",
    "reasoning",
];

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BodyError {
    #[error("request body exceeds {MAX_BODY} bytes")]
    Oversized,
    #[error("request body is not a JSON object: {0}")]
    Json(String),
    #[error("request body has more than {MAX_FIELDS} fields")]
    Fields,
    #[error("request body has an invalid string escape at byte {0}")]
    Escape(usize),
    #[error("output token limits must be matching positive integers")]
    Limit,
    #[error("model after `only/` is not a valid model name")]
    Model,
}

mod unused;

#[derive(Debug)]
struct Field<'a> {
    key: Cow<'a, str>,
    raw: Raw<'a>,
}

#[derive(Debug)]
enum Raw<'a> {
    Borrowed(&'a str),
    Shared(&'a str, Bytes),
    Mended(Bytes),
}

impl Raw<'_> {
    fn as_str(&self) -> Option<&str> {
        match self {
            Self::Borrowed(raw) | Self::Shared(raw, _) => Some(raw),
            Self::Mended(bytes) => std::str::from_utf8(bytes).ok(),
        }
    }
}

#[derive(Debug)]
pub struct Body<'a> {
    shared: Vec<Field<'a>>,
    shared_len: usize,
    kwargs: Vec<u8>,
    pub root: Option<SessionId>,
    pub session: Option<SessionId>,
    pub stream: bool,
    pub lane: Lane,
    /// The model from `only/<model>`.
    pub only: Option<ModelId>,
    pub requested: Option<Tokens>,
}

fn tokens(raw: &str, prior: Option<Tokens>) -> Result<Option<Tokens>, BodyError> {
    let raw = raw.trim();
    if raw == "null" {
        return Ok(prior);
    }
    let count = raw.parse::<u32>().map_err(|_| BodyError::Limit)?;
    if count == 0 || prior.is_some_and(|n| n.get() != count) {
        return Err(BodyError::Limit);
    }
    Ok(Some(Tokens::new(count)))
}

fn hex4(json: &[u8], at: usize) -> Option<u16> {
    json.get(at + 2..at + 6)?.iter().try_fold(0u16, |acc, &b| {
        Some(acc << 4 | u16::from((b as char).to_digit(16)? as u8))
    })
}

pub fn mend_escapes(json: &[u8]) -> Result<Cow<'_, [u8]>, BodyError> {
    let mut mended: Option<Vec<u8>> = None;
    let mut next = 0;
    for at in memchr::memchr_iter(b'\\', json) {
        if at < next {
            continue;
        }
        next = match json.get(at + 1) {
            Some(b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't') => at + 2,
            Some(b'u') => {
                let code = hex4(json, at).ok_or(BodyError::Escape(at))?;
                let low = || {
                    (json.get(at + 6..at + 8) == Some(b"\\u"))
                        .then(|| hex4(json, at + 6))
                        .flatten()
                };
                match code {
                    0xD800..=0xDBFF if low().is_some_and(|l| (0xDC00..=0xDFFF).contains(&l)) => {
                        at + 12
                    }
                    0xD800..=0xDFFF => {
                        mended.get_or_insert_with(|| json.to_vec())[at..at + 6]
                            .copy_from_slice(b"\\ufffd");
                        at + 6
                    }
                    _ => at + 6,
                }
            }
            _ => return Err(BodyError::Escape(at)),
        };
    }
    Ok(mended.map_or(Cow::Borrowed(json), Cow::Owned))
}

impl<'a> Body<'a> {
    pub fn parse(json: &'a [u8]) -> Result<Self, BodyError> {
        Self::parse_input(json, None)
    }

    pub fn parse_shared(json: &'a Bytes) -> Result<Self, BodyError> {
        Self::parse_input(json, Some(json))
    }

    fn parse_input(json: &'a [u8], owner: Option<&Bytes>) -> Result<Self, BodyError> {
        if json.len() > MAX_BODY {
            return Err(BodyError::Oversized);
        }
        match mend_escapes(json)? {
            Cow::Borrowed(bytes) => Self::fields(
                bytes,
                |s| s,
                |raw| match (owner, raw) {
                    (Some(source), Cow::Borrowed(s)) if s.len() >= 4096 => {
                        Raw::Shared(s, source.slice_ref(s.as_bytes()))
                    }
                    (_, Cow::Borrowed(s)) => Raw::Borrowed(s),
                    (_, Cow::Owned(s)) => Raw::Mended(Bytes::from(s)),
                },
            ),
            Cow::Owned(bytes) => {
                let source = Bytes::from(bytes);
                Self::fields(
                    &source,
                    |s| Cow::Owned(s.into_owned()),
                    |raw| {
                        Raw::Mended(match raw {
                            Cow::Borrowed(s) => source.slice_ref(s.as_bytes()),
                            Cow::Owned(s) => Bytes::from(s),
                        })
                    },
                )
            }
        }
    }

    fn fields<'src>(
        json: &'src [u8],
        retain: impl Fn(Cow<'src, str>) -> Cow<'a, str>,
        retain_raw: impl Fn(Cow<'src, str>) -> Raw<'a>,
    ) -> Result<Self, BodyError> {
        let mut body = Body {
            shared: Vec::new(),
            root: None,
            session: None,
            shared_len: 0,
            kwargs: Vec::new(),
            stream: false,
            lane: Lane::Auto,
            only: None,
            requested: None,
        };
        let fields = sonic_rs::to_object_iter(json);
        for (n, field) in fields.enumerate() {
            if n >= MAX_FIELDS {
                return Err(BodyError::Fields);
            }
            let (key, value) = field.map_err(|e| BodyError::Json(e.to_string()))?;
            body.take(&key, value.as_raw_str())?;
            if !CONTROLS.contains(&key.as_ref()) {
                body.shared_len += key.len() + value.as_raw_str().len() + 4;
                body.shared.push(Field {
                    key: retain(key),
                    raw: retain_raw(value.as_raw_cow()),
                });
            }
        }
        Ok(body)
    }

    fn take(&mut self, key: &str, raw: &str) -> Result<(), BodyError> {
        match key {
            "ai_deals_root" => self.root = serde_json::from_str(raw).ok(),
            "ai_deals_session" => self.session = serde_json::from_str(raw).ok(),
            "model" => {
                let model = serde_json::from_str::<Cow<str>>(raw).unwrap_or_default();
                let mut path = model.rsplit('/');
                let name = path.next().unwrap_or_default();
                self.only = (path.next() == Some("only"))
                    .then(|| ModelId::try_from(name).map_err(|_| BodyError::Model))
                    .transpose()?;
                self.lane = if self.only.is_some() {
                    Lane::Auto
                } else {
                    match model.as_ref() {
                        "main" | "ai-deals/main" => Lane::Main,
                        "economy" | "ai-deals/economy" => Lane::Economy,
                        _ if name == "local" => Lane::Local,
                        _ => Lane::Auto,
                    }
                };
            }
            "stream" => self.stream = raw.trim() == "true",
            "max_tokens" | "max_completion_tokens" => {
                self.requested = tokens(raw, self.requested)?;
            }
            "chat_template_kwargs" => {
                self.kwargs.clear();
                for (n, field) in sonic_rs::to_object_iter(raw).enumerate() {
                    if n >= MAX_FIELDS {
                        return Err(BodyError::Fields);
                    }
                    let (key, value) = field.map_err(|e| BodyError::Json(e.to_string()))?;
                    if !TEMPLATE_CONTROLS.contains(&&*key) {
                        self.kwargs.push(b',');
                        write_str(&mut self.kwargs, &key);
                        self.kwargs.push(b':');
                        self.kwargs.extend_from_slice(value.as_raw_str().as_bytes());
                    }
                }
            }
            _ => (),
        }
        Ok(())
    }

    pub fn shared_len(&self) -> usize {
        self.shared_len
    }

    pub fn estimate_context(&self, len: usize) -> Tokens {
        let units = self.shared.iter().try_fold(0usize, |total, field| {
            let raw = field.raw.as_str()?;
            let mut units = plain_units(field.key.as_ref())
                .saturating_add(3)
                .saturating_add(json_units(raw)?);
            if field.key == "messages" {
                let messages = array_len(raw)?;
                units = units
                    .saturating_add(TEMPLATE_UNITS)
                    .saturating_add(messages.saturating_mul(MESSAGE_UNITS));
            }
            if field.key == "tools" && raw.trim() != "null" && array_len(raw)? > 0 {
                units = units.saturating_add(TOOL_UNITS);
            }
            Some(total.saturating_add(units))
        });
        let units = units.and_then(|units| {
            if self.kwargs.is_empty() {
                return Some(units);
            }
            let kwargs = std::str::from_utf8(&self.kwargs).ok()?;
            Some(units.saturating_add(json_units(kwargs)?))
        });
        units.map_or_else(|| estimate_context(len), tokens_from_units)
    }

    /// Identifies a conversation whose client sends no session id. The messages
    /// before the first reply stay the same on every later turn.
    pub fn opening(&self) -> Option<SessionId> {
        let messages = self.shared.iter().rfind(|f| f.key == "messages")?;
        let raw = match &messages.raw {
            Raw::Borrowed(raw) | Raw::Shared(raw, _) => raw,
            Raw::Mended(bytes) => std::str::from_utf8(bytes).ok()?,
        };
        let mut hasher = blake3::Hasher::new_derive_key("ai-deals-core.Body::opening/v1");
        let mut asked = false;
        for message in sonic_rs::to_array_iter(raw) {
            let message = message.ok()?;
            let role = message.get("role");
            match role.as_ref().and_then(|role| role.as_str()) {
                Some("assistant") => break,
                Some("user") => asked = true,
                _ => (),
            }
            let raw = message.as_raw_str();
            let len = u64::try_from(raw.len()).ok()?;
            hasher.update(&len.to_le_bytes());
            hasher.update(raw.as_bytes());
        }
        if !asked {
            return None;
        }
        let mut id = ArrayString::<72>::new();
        write!(id, "opening-{}", hasher.finalize().to_hex()).ok()?;
        SessionId::try_from(id.as_str()).ok()
    }

    pub fn render(&self, dispatch: &Dispatch, out: &mut Vec<u8>) {
        out.clear();
        out.reserve(self.shared_len + self.kwargs.len() + 512);
        self.render_parts(dispatch, out, |out, bytes| out.extend_from_slice(bytes));
    }

    pub fn unused_compatible(&self) -> bool {
        self.shared
            .iter()
            .any(|field| field.key.as_ref() == "messages")
            && self.shared.iter().all(|field| {
                let key = field.key.as_ref();
                if !matches!(
                    key,
                    "messages"
                        | "tools"
                        | "n"
                        | "modalities"
                        | "logit_bias"
                        | "logprobs"
                        | "top_logprobs"
                        | "audio"
                        | "temperature"
                        | "top_p"
                ) {
                    return true;
                }
                let raw = match &field.raw {
                    Raw::Borrowed(raw) | Raw::Shared(raw, _) => *raw,
                    Raw::Mended(bytes) => match std::str::from_utf8(bytes.as_ref()) {
                        Ok(raw) => raw,
                        Err(_) => return false,
                    },
                };
                match key {
                    "messages" => unused::messages(raw).is_ok(),
                    "tools" => unused::tools(raw),
                    "n" => raw.trim() == "1",
                    "modalities" => match sonic_rs::from_str::<Option<Vec<String>>>(raw) {
                        Ok(modalities) => modalities.as_ref().is_none_or(|modalities| {
                            modalities.len() == 1 && modalities[0] == "text"
                        }),
                        Err(_) => false,
                    },
                    "logit_bias" => match sonic_rs::from_str::<
                        Option<std::collections::BTreeMap<String, IgnoredAny>>,
                    >(raw)
                    {
                        Ok(bias) => bias.as_ref().is_none_or(|bias| bias.is_empty()),
                        Err(_) => false,
                    },
                    "logprobs" => matches!(raw.trim(), "false" | "null"),
                    "top_logprobs" | "audio" => raw.trim() == "null",
                    "temperature" => {
                        raw.trim() == "null"
                            || matches!(raw.parse::<f64>(), Ok(value) if value.is_finite() && (0.0..=2.0).contains(&value))
                    }
                    "top_p" => {
                        raw.trim() == "null"
                            || matches!(raw.parse::<f64>(), Ok(value) if value.is_finite() && (0.0..=1.0).contains(&value))
                    }
                    _ => true,
                }
            })
    }

    pub fn render_parts(
        &self,
        dispatch: &Dispatch,
        out: &mut Vec<u8>,
        mut shared: impl FnMut(&mut Vec<u8>, &Bytes),
    ) {
        let is_unused = matches!(&dispatch.attempt, Attempt::Cloud(route) if route.venue == Venue::UnusedMarket);
        let token_key = if is_unused {
            "max_completion_tokens"
        } else {
            "max_tokens"
        };
        let _ = write!(out, "{{\"{token_key}\":{}", dispatch.max_tokens.get());
        if self.stream {
            out.extend_from_slice(br#","stream_options":{"include_usage":true}"#);
        }
        out.extend_from_slice(br#","reasoning_effort":"medium","model":"#);
        match &dispatch.attempt {
            Attempt::Cloud(route) => Self::cloud(route, out),
            Attempt::Local(_) => write_str(out, LOCAL_MODEL),
        }
        self.template(matches!(dispatch.attempt, Attempt::Local(_)), out);
        for field in &self.shared {
            let key = field.key.as_ref();
            let raw = match &field.raw {
                Raw::Borrowed(raw) | Raw::Shared(raw, _) => Some(*raw),
                Raw::Mended(bytes) => std::str::from_utf8(bytes.as_ref()).ok(),
            };
            if is_unused
                && (matches!(
                    key,
                    "n" | "modalities" | "logit_bias" | "logprobs" | "top_logprobs" | "audio"
                ) || (matches!(key, "temperature" | "top_p")
                    && raw.map(str::trim) == Some("null")))
            {
                continue;
            }
            out.push(b',');
            write_str(out, &field.key);
            out.push(b':');
            if is_unused
                && key == "messages"
                && let Some(raw) = raw
                && let Ok(Some(bytes)) = unused::messages(raw)
            {
                out.extend_from_slice(&bytes);
                continue;
            }
            match &field.raw {
                Raw::Borrowed(raw) => out.extend_from_slice(raw.as_bytes()),
                Raw::Shared(_, bytes) | Raw::Mended(bytes) => shared(out, bytes),
            }
        }
        out.push(b'}');
    }

    fn cloud(route: &Route, out: &mut Vec<u8>) {
        write_str(out, route.model.as_str());
        if route.venue == Venue::Surplus {
            out.extend_from_slice(br#","si_route":{"objective":"price"}"#);
            for key in ["provider", "provider_order"] {
                out.extend_from_slice(b",\"");
                out.extend_from_slice(key.as_bytes());
                out.extend_from_slice(b"\":[");
                for (i, s) in route.ids().enumerate() {
                    if i > 0 {
                        out.push(b',');
                    }
                    write_str(out, s.as_str());
                }
                out.push(b']');
            }
        }
    }

    fn template(&self, local: bool, out: &mut Vec<u8>) {
        if self.kwargs.is_empty() && !local {
            return;
        }
        out.extend_from_slice(b",\"chat_template_kwargs\":{");
        out.extend_from_slice(self.kwargs.get(1..).unwrap_or_default());
        if local {
            if !self.kwargs.is_empty() {
                out.push(b',');
            }
            out.extend_from_slice(br#""enable_thinking":true,"reasoning_effort":"medium""#);
        }
        out.push(b'}');
    }
}

fn write_str(out: &mut Vec<u8>, s: &str) {
    if serde_json::to_writer(&mut *out, s).is_err() {
        out.extend_from_slice(b"\"\"");
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event {
    Quiet,
    Visible,
    Failed,
}

#[derive(Deserialize)]
struct Chunk {
    #[serde(default)]
    choices: Choices,
    #[serde(default)]
    error: Option<IgnoredAny>,
}

#[derive(Default)]
struct Choices {
    visible: bool,
    finished: bool,
}

impl<'de> Deserialize<'de> for Choices {
    fn deserialize<D: serde::Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = Choices;

            fn expecting(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                fmt.write_str("a sequence of completion choices")
            }

            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<Choices, A::Error> {
                let mut result = Choices::default();
                // Consume every choice: malformed trailing data invalidates the event.
                while let Some(choice) = seq.next_element::<Choice>()? {
                    result.finished |= choice.finish_reason.is_some();
                    result.visible |= choice.delta.is_some_and(Delta::shown)
                        || choice.message.is_some_and(Delta::shown);
                }
                Ok(result)
            }
        }
        de.deserialize_seq(Visitor)
    }
}

#[derive(Deserialize)]
struct Choice {
    delta: Option<Delta>,
    message: Option<Delta>,
    finish_reason: Option<Text>,
}

struct Text(bool);

impl<'de> Deserialize<'de> for Text {
    fn deserialize<D: serde::Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl serde::de::Visitor<'_> for Visitor {
            type Value = Text;

            fn expecting(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                fmt.write_str("a string")
            }

            fn visit_str<E>(self, text: &str) -> Result<Text, E> {
                Ok(Text(!text.is_empty()))
            }
        }
        de.deserialize_str(Visitor)
    }
}

struct Calls(bool);

impl<'de> Deserialize<'de> for Calls {
    fn deserialize<D: serde::Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = Calls;

            fn expecting(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                fmt.write_str("a sequence of tool calls")
            }

            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<Calls, A::Error> {
                let mut any = false;
                while seq.next_element::<IgnoredAny>()?.is_some() {
                    any = true;
                }
                Ok(Calls(any))
            }
        }
        de.deserialize_seq(Visitor)
    }
}

#[derive(Deserialize)]
struct Delta {
    content: Option<Text>,
    reasoning_content: Option<Text>,
    reasoning: Option<Text>,
    reasoning_details: Option<Calls>,
    tool_calls: Option<Calls>,
}

impl Delta {
    fn shown(self) -> bool {
        [self.content, self.reasoning_content, self.reasoning]
            .into_iter()
            .any(|text| text.is_some_and(|t| t.0))
            || self.reasoning_details.is_some_and(|calls| calls.0)
            || self.tool_calls.is_some_and(|calls| calls.0)
    }
}

fn error_matches(data: &[u8], codes: &[&str]) -> bool {
    #[derive(Deserialize)]
    struct Failure {
        error: Detail,
    }
    #[derive(Deserialize)]
    struct Detail {
        code: Option<serde_json::Value>,
        #[serde(rename = "type")]
        kind: Option<serde_json::Value>,
    }
    serde_json::from_slice::<Failure>(data).is_ok_and(|f| {
        [f.error.code, f.error.kind]
            .into_iter()
            .flatten()
            .any(|value| value.as_str().is_some_and(|code| codes.contains(&code)))
    })
}

pub fn supply_unavailable(data: &[u8]) -> bool {
    error_matches(
        data,
        &[
            "minimum_discount_supply_cooldown",
            "no_healthy_sellers",
            "no_healthy_trusted_sellers",
            "privacy_level_capacity_unavailable",
            "overloaded_error",
            "price_limit_exceeded",
            "no_available_offers",
            "insufficient_liquidity",
        ],
    )
}

pub fn credit_exhausted(data: &[u8]) -> bool {
    error_matches(
        data,
        &[
            "insufficient_credits",
            "insufficient_balance",
            "billing_error",
        ],
    )
}

pub fn classify(data: &[u8]) -> Event {
    let data = data.trim_ascii();
    if data == b"[DONE]" {
        return Event::Visible;
    }
    let Ok(chunk) = serde_json::from_slice::<Chunk>(data) else {
        return Event::Quiet;
    };
    if chunk.error.is_some() {
        return Event::Failed;
    }
    if chunk.choices.finished || chunk.choices.visible {
        Event::Visible
    } else {
        Event::Quiet
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    Pending,
    Commit,
    Failed,
}

#[derive(Debug, Default, Clone)]
pub struct Precommit {
    buf: Vec<u8>,
    scanned: usize,
}

impl Precommit {
    pub fn remaining(&self) -> usize {
        PRECOMMIT_LIMIT - self.buf.len()
    }

    /// Retain at most the scan window. The relay forwards the remainder separately.
    pub fn push(&mut self, chunk: &[u8]) -> Verdict {
        let take = chunk.len().min(self.remaining());
        self.buf.extend_from_slice(&chunk[..take]);
        let verdict = self.scan();
        if verdict == Verdict::Pending && take < chunk.len() {
            return Verdict::Commit;
        }
        verdict
    }

    fn scan(&mut self) -> Verdict {
        let window = self.buf.len().min(PRECOMMIT_LIMIT);
        while let Some(end) = memchr(b'\n', &self.buf[self.scanned..window]) {
            let line = &self.buf[self.scanned..self.scanned + end];
            self.scanned += end + 1;
            let Some(data) = line.strip_prefix(b"data:") else {
                continue;
            };
            match classify(data) {
                Event::Quiet => (),
                Event::Visible => return Verdict::Commit,
                Event::Failed => return Verdict::Failed,
            }
        }
        Verdict::Pending
    }

    /// The bytes held so far.
    pub fn bytes(&self) -> &[u8] {
        &self.buf
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.buf
    }
}

fn is_done(line: &[u8]) -> bool {
    line.strip_prefix(b"data:")
        .is_some_and(|data| data.trim_ascii() == b"[DONE]")
}

#[derive(Debug, Default, Clone)]
pub struct Tail {
    buf: Vec<u8>,
    done: bool,
    pending_done: bool,
}

impl Tail {
    pub fn reset(&mut self) {
        self.buf.clear();
        self.pending_done = false;
        self.done = false;
    }

    pub fn push(&mut self, chunk: &[u8]) {
        const KEEP: usize = TAIL + 1;
        let chunk = if chunk.len() >= KEEP {
            self.buf.clear();
            self.pending_done = false;
            &chunk[chunk.len() - KEEP..]
        } else {
            if self.buf.len() + chunk.len() > 2 * TAIL {
                let cut = self.buf.len() - (KEEP - chunk.len());
                self.buf.drain(..cut);
            }
            chunk
        };
        let old = self.buf.len();
        // Geometric Vec growth can otherwise retain almost twice the window budget.
        if old + chunk.len() > self.buf.capacity() && self.buf.capacity() > TAIL {
            self.buf.reserve_exact(2 * TAIL - old);
        }
        self.buf.extend_from_slice(chunk);
        let mut start = None;
        for end in memchr::memchr_iter(b'\n', chunk).map(|i| old + i) {
            let begin = match start {
                Some(i) => i,
                None => memchr::memrchr(b'\n', &self.buf[..old]).map_or(0, |i| i + 1),
            };
            let line = &self.buf[begin..end];
            if self.pending_done && line.trim_ascii().is_empty() {
                self.done = true;
                break;
            }
            self.pending_done = is_done(line);
            start = Some(end + 1);
        }
    }

    pub fn terminated(&self) -> bool {
        self.done
    }

    pub fn failed(&self) -> bool {
        self.lines().any(|data| {
            memchr::memmem::find(data, b"\"error\"").is_some() && classify(data) == Event::Failed
        })
    }

    pub fn completed(&self) -> bool {
        self.lines().any(|data| {
            let data = data.trim_ascii();
            data == b"[DONE]"
                || (memchr::memmem::find(data, b"\"finish_reason\"").is_some()
                    && serde_json::from_slice::<Chunk>(data)
                        .is_ok_and(|chunk| chunk.choices.finished))
        })
    }

    pub fn usage(&self) -> Option<Usage> {
        self.lines().find_map(usage)
    }

    fn lines(&self) -> impl Iterator<Item = &[u8]> {
        let start = self.buf.len().saturating_sub(TAIL);
        let window = &self.buf[start..];
        let whole = start == 0 || self.buf[start - 1] == b'\n';
        let mut lines = window.split(|&b| b == b'\n');
        if !whole {
            lines.next();
        }
        lines.rev().filter_map(|line| line.strip_prefix(b"data:"))
    }
}

#[derive(Deserialize)]
struct UsageHolder {
    #[serde(default)]
    usage: Option<UsageBody>,
}

#[derive(Deserialize)]
struct UsageBody {
    #[serde(default)]
    prompt_tokens: u32,
    #[serde(default)]
    completion_tokens: u32,
    #[serde(default)]
    buyer_cost_micro: Option<u64>,
}

pub fn usage(json: &[u8]) -> Option<Usage> {
    let json = json.trim_ascii();
    memchr::memmem::find(json, b"\"usage\"")?;
    let u = serde_json::from_slice::<UsageHolder>(json).ok()?.usage?;
    Some(Usage {
        prompt: Tokens::new(u.prompt_tokens),
        completion: Tokens::new(u.completion_tokens),
        charged: u.buyer_cost_micro.map(Spend::new),
    })
}

pub fn estimate_context(body_len: usize) -> Tokens {
    Tokens::new(u32::try_from(body_len / 3).unwrap_or(u32::MAX))
}

fn ascii_units(byte: u8) -> usize {
    match byte {
        b'!'..=b'/' | b':'..=b'@' | b'['..=b'`' | b'{'..=b'~' => 2,
        _ => 1,
    }
}

fn unicode_units(c: char) -> usize {
    if c.is_ascii() {
        ascii_units(c as u8)
    } else {
        3 + 3 * (c.len_utf8() - 2) / 2
    }
}

fn plain_units(text: &str) -> usize {
    text.chars()
        .fold(0usize, |units, c| units.saturating_add(unicode_units(c)))
}

fn json_string(bytes: &[u8], mut at: usize) -> Option<(usize, usize)> {
    if bytes.get(at) != Some(&b'"') {
        return None;
    }
    at += 1;
    let mut units = 3usize;
    while let Some(&byte) = bytes.get(at) {
        match byte {
            b'"' => return Some((at + 1, units)),
            b'\\' => match *bytes.get(at + 1)? {
                b'u' => {
                    let code = hex4(bytes, at)?;
                    let char_units = if (0xD800..=0xDFFF).contains(&code) {
                        3
                    } else {
                        char::from_u32(u32::from(code)).map_or(3, unicode_units)
                    };
                    units = units.saturating_add(char_units);
                    at = at.checked_add(6)?;
                }
                b'"' | b'\\' | b'/' => {
                    units = units.saturating_add(2);
                    at += 2;
                }
                b'b' | b'f' | b'n' | b'r' | b't' => {
                    units = units.saturating_add(1);
                    at += 2;
                }
                _ => return None,
            },
            0..=0x1f => return None,
            0x20..=0x7f => {
                units = units.saturating_add(ascii_units(byte));
                at += 1;
            }
            _ => {
                let width = match byte {
                    0xc2..=0xdf => 2,
                    0xe0..=0xef => 3,
                    0xf0..=0xf4 => 4,
                    _ => return None,
                };
                let end = at.checked_add(width)?;
                let text = std::str::from_utf8(bytes.get(at..end)?).ok()?;
                let c = text.chars().next()?;
                units = units.saturating_add(unicode_units(c));
                at = end;
            }
        }
    }
    None
}

fn json_units(json: &str) -> Option<usize> {
    let bytes = json.as_bytes();
    let mut at = 0usize;
    let mut units = 0usize;
    while let Some(&byte) = bytes.get(at) {
        match byte {
            b'"' => {
                let (next, string_units) = json_string(bytes, at)?;
                units = units.saturating_add(string_units);
                at = next;
            }
            b' ' | b'\t' | b'\r' | b'\n' => at += 1,
            b'{' | b'}' | b'[' | b']' | b',' | b':' => {
                units = units.saturating_add(3);
                at += 1;
            }
            b'-' | b'0'..=b'9' | b'a'..=b'z' | b'A'..=b'Z' => {
                let start = at;
                at += 1;
                while matches!(
                    bytes.get(at),
                    Some(b'-' | b'0'..=b'9' | b'a'..=b'z' | b'A'..=b'Z' | b'.')
                ) {
                    at += 1;
                }
                units = units.saturating_add((at - start).max(3));
            }
            _ => return None,
        }
    }
    Some(units)
}

fn array_len(raw: &str) -> Option<usize> {
    sonic_rs::to_array_iter(raw).try_fold(0usize, |len, item| {
        item.ok()?;
        Some(len.saturating_add(1))
    })
}

fn tokens_from_units(units: usize) -> Tokens {
    let tokens = units / 3 + usize::from(units % 3 != 0);
    u32::try_from(tokens).map_or(Tokens::new(u32::MAX), Tokens::new)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::book::Pick;
    use crate::domain::{Floor, Gpu, Micro, Score, SellerId, Venue};

    fn route() -> Route {
        Route {
            model: ModelId::try_from("glm-5.4").unwrap(),
            score: Score::try_from(37.2).unwrap(),
            floor: Floor::try_from(98).unwrap(),
            sellers: ["a", "b"]
                .into_iter()
                .map(|s| Pick {
                    id: SellerId::try_from(s).unwrap(),
                    input: Micro::new(1),
                })
                .collect(),
            output: Micro::new(2),
            venue: Venue::Surplus,
        }
    }

    fn render(body: &Body<'_>, attempt: Attempt) -> serde_json::Value {
        let mut out = Vec::new();
        body.render(
            &Dispatch {
                attempt,
                max_tokens: Tokens::new(500),
            },
            &mut out,
        );
        serde_json::from_slice(&out).unwrap()
    }

    const REQUEST: &[u8] =
        br#"{"model":"ai-deals/auto","messages":[{"role":"user","content":"hi \"there\""}],
        "stream":true,"reasoning_effort":"low","max_completion_tokens":99,"provider":"evil",
        "ai_deals_root":"root-1","ai_deals_session":"worker-2",
        "stream_options":{"include_usage":false},"max_price":123,"tools":[{"type":"function"}],
        "chat_template_kwargs":{"enable_thinking":false,"keep":1}}"#;

    #[test]
    fn each_target_gets_only_its_own_controls_and_the_conversation_is_untouched() {
        let body = Body::parse(REQUEST).unwrap();
        assert_eq!(body.root.as_ref().unwrap().as_str(), "root-1");
        assert_eq!(body.session.as_ref().unwrap().as_str(), "worker-2");
        assert_eq!(
            (body.stream, body.lane, body.requested),
            (true, Lane::Auto, Some(Tokens::new(99)))
        );
        assert_eq!(
            render(&body, Attempt::Cloud(route().into())),
            serde_json::json!({"model":"glm-5.4","messages":[{"role":"user","content":"hi \"there\""}],
                "stream":true,"stream_options":{"include_usage":true},"max_tokens":500,
                "reasoning_effort":"medium","provider":["a","b"],"provider_order":["a","b"],
                "si_route":{"objective":"price"},"tools":[{"type":"function"}],
                "chat_template_kwargs":{"keep":1}})
        );
        for gpu in Gpu::ALL {
            let local = render(&body, Attempt::Local(gpu));
            assert_eq!(local["model"], LOCAL_MODEL);
            assert_eq!(local["reasoning_effort"], "medium");
            assert_eq!(
                local["chat_template_kwargs"],
                serde_json::json!({"keep":1,"enable_thinking":true,"reasoning_effort":"medium"})
            );
            assert!(local.get("provider").is_none() && local.get("si_route").is_none());
        }
    }

    #[test]
    fn unused_markets_do_not_emit_routing_controls() {
        let body = Body::parse(REQUEST).unwrap();
        let mut route = route();
        route.venue = Venue::UnusedMarket;
        let rendered = render(&body, Attempt::Cloud(route.into()));
        assert_eq!(rendered["model"], "glm-5.4");
        for key in ["si_route", "provider", "provider_order"] {
            assert!(rendered.get(key).is_none(), "{key}");
        }
    }

    #[test]
    fn unused_render_strips_inert_fields_only_for_that_venue() {
        let body = Body::parse(
            br#"{"model":"auto","messages":[{"role":"user","content":"hi"}],
            "n":1,"modalities":["text"],"logit_bias":{},"logprobs":false,
            "top_logprobs":null,"audio":null,"temperature":null,"top_p":null}"#,
        )
        .unwrap();
        assert!(body.unused_compatible());
        let keys = [
            "n",
            "modalities",
            "logit_bias",
            "logprobs",
            "top_logprobs",
            "audio",
            "temperature",
            "top_p",
        ];
        let mut unused = route();
        unused.venue = Venue::UnusedMarket;
        let rendered = render(&body, Attempt::Cloud(unused.into()));
        assert_eq!(rendered["max_completion_tokens"], serde_json::json!(500));
        assert!(rendered.get("max_tokens").is_none());
        for key in keys {
            assert!(rendered.get(key).is_none(), "{key}");
        }
        let rendered = render(&body, Attempt::Cloud(route().into()));
        assert_eq!(rendered["max_tokens"], serde_json::json!(500));
        assert!(rendered.get("max_completion_tokens").is_none());
        for key in keys {
            assert!(rendered.get(key).is_some(), "{key}");
        }
    }

    #[test]
    fn unused_compatibility_skips_incompatible_fields() {
        for field in [
            r#""n":2"#,
            r#""modalities":["image"]"#,
            r#""logit_bias":{"50256":1}"#,
            r#""logprobs":true"#,
            r#""logprobs":0"#,
            r#""top_logprobs":0"#,
            r#""audio":{}"#,
            r#""temperature":2.1"#,
            r#""top_p":1.1"#,
        ] {
            let json = format!(
                r#"{{"model":"auto","messages":[{{"role":"user","content":"hi"}}],{field}}}"#
            );
            let body = Body::parse(json.as_bytes()).unwrap();
            assert!(!body.unused_compatible(), "{field}");
        }
        let body = Body::parse(br#"{"model":"auto","n":1}"#).unwrap();
        assert!(!body.unused_compatible());
    }

    #[test]
    fn a_conversation_without_a_session_id_is_known_by_its_opening() {
        let opening = |messages: &str| {
            let json = Bytes::from(format!(r#"{{"model":"auto","messages":{messages}}}"#));
            Body::parse_shared(&json).unwrap().opening()
        };
        let long = "x".repeat(5_000);
        let start = format!(
            r#"{{"role":"system","content":"{long}"}},{{"role":"user","content":"worker 1"}}"#
        );
        let first = opening(&format!("[{start}]"));
        let id = first.as_ref().unwrap().as_str();
        assert_eq!(id.len(), 72);
        let digest = id.strip_prefix("opening-").unwrap();
        assert_eq!(digest.len(), 64);
        assert!(
            digest
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        );
        assert!(!id.contains("worker 1") && !id.contains(&long));
        assert_eq!(opening(&format!("[{start}]")), first);
        let later = format!(
            r#"[{start},{{"role":"assistant","content":"ok"}},{{"role":"user","content":"more"}}]"#
        );
        assert_eq!(opening(&later), first);
        assert_ne!(
            opening(&format!("[{}]", start.replace("worker 1", "worker 2"))),
            first
        );
        for unknown in [
            "[]",
            "null",
            r#""text""#,
            r#"[{"role":"system","content":"s"}]"#,
            r#"[{"role":"assistant","content":"hi"},{"role":"user","content":"a"}]"#,
        ] {
            assert_eq!(opening(unknown), None, "{unknown}");
        }
        assert_eq!(Body::parse(b"{}").unwrap().opening(), None);
        let mended = r#"{"role":"user","content":"\ud800"}"#;
        let first = opening(&format!("[{mended}]"));
        assert!(first.is_some());
        assert_eq!(
            opening(&format!(r#"[{mended},{{"role":"assistant"}}]"#)),
            first
        );
    }

    #[test]
    fn template_kwargs_pass_through_raw_minus_controls() {
        for bad in [&b"null"[..], b"[1]", b"1", b"\"x\""] {
            let mut json = br#"{"chat_template_kwargs":"#.to_vec();
            json.extend_from_slice(bad);
            json.push(b'}');
            assert!(
                matches!(Body::parse(&json), Err(BodyError::Json(_))),
                "{}",
                String::from_utf8_lossy(bad)
            );
        }
        let body = Body::parse(
            br#"{"chat_template_kwargs":{"a\"b":1.50,"thinking":true,"$serde_json::private::Number":"7"}}"#,
        )
        .unwrap();
        let mut out = Vec::new();
        body.render(
            &Dispatch {
                attempt: Attempt::Local(Gpu::Rtx3090),
                max_tokens: Tokens::new(5),
            },
            &mut out,
        );
        let text = String::from_utf8(out).unwrap();
        assert!(
            text.ends_with(
                r#","chat_template_kwargs":{"a\"b":1.50,"$serde_json::private::Number":"7","enable_thinking":true,"reasoning_effort":"medium"}}"#
            ),
            "{text}"
        );
    }

    #[test]
    fn repaired_fields_survive_redispatch_without_rewriting_json_numbers() {
        let body = Body::parse(br#"{"m\u0065ssages":["\ud800"],"score":1.50}"#).unwrap();
        let mut out = Vec::new();
        for attempt in [Attempt::Cloud(route().into()), Attempt::Local(Gpu::Rtx5090)] {
            body.render(
                &Dispatch {
                    attempt,
                    max_tokens: Tokens::new(8),
                },
                &mut out,
            );
            assert!(out.ends_with(br#","messages":["\ufffd"],"score":1.50}"#));
        }
    }

    #[test]
    fn the_tail_window_knows_whether_it_starts_a_line() {
        let line = b"data: {\"usage\":{\"prompt_tokens\":9}}\n";
        for (lead, expect) in [(b'X', None), (b'\n', Some(9))] {
            let mut last = vec![lead];
            last.extend_from_slice(line);
            last.resize(TAIL + 1, b' ');
            for prefix in [0, 100, 3 * TAIL] {
                let mut stream = vec![b'y'; prefix];
                stream.extend_from_slice(&last);
                for size in [stream.len(), 7, 1_000, TAIL] {
                    let mut tail = Tail::default();
                    stream.chunks(size).for_each(|c| tail.push(c));
                    assert!(tail.buf.len() <= 2 * TAIL);
                    assert_eq!(
                        tail.usage().map(|u| u.prompt.get()),
                        expect,
                        "lead {lead} prefix {prefix} chunk {size}"
                    );
                }
            }
        }
    }

    #[test]
    fn lone_surrogates_are_mended_and_pairs_kept() {
        assert_eq!(
            mend_escapes(br#"{"a":"\ud83d\ude00\ud800x\u0041\\ud800"}"#)
                .unwrap()
                .as_ref(),
            br#"{"a":"\ud83d\ude00\ufffdx\u0041\\ud800"}"#
        );
        assert!(matches!(
            mend_escapes(br#""\u12""#),
            Err(BodyError::Escape(1))
        ));
    }

    #[test]
    fn context_is_estimated_at_three_bytes_a_token() {
        assert_eq!(estimate_context(0).get(), 0);
        assert_eq!(estimate_context(299).get(), 99);
        assert_eq!(estimate_context(usize::MAX).get(), u32::MAX);
    }

    #[test]
    fn body_context_decodes_escapes_and_ignores_stripped_controls() {
        let plain = br#"{"messages":[{"role":"user","content":"abcd"}]}"#;
        let escaped = br#"{"model":"local","provider":"ignored","reasoning_effort":"high","messages":[{"role":"user","content":"\u0061\u0062\u0063\u0064"}]}"#;
        let plain = Body::parse(plain).unwrap();
        let escaped_body = Body::parse(escaped).unwrap();
        assert_eq!(
            plain.estimate_context(0),
            escaped_body.estimate_context(escaped.len())
        );
    }

    #[test]
    fn body_context_conservatively_accounts_for_unicode_tools_and_templates() {
        for raw in [
            serde_json::to_vec(&serde_json::json!({
                "messages": [{"role": "user", "content": "你好，世界🌍"}]
            }))
            .unwrap(),
            serde_json::to_vec(&serde_json::json!({
                "messages": [],
                "tools": [{"type": "function", "function": {"name": "lookup", "parameters": {"type": "object"}}}]
            }))
            .unwrap(),
            br#"{"messages":[{"role":"user","content":""},{"role":"assistant","content":""}],"chat_template_kwargs":{"keep":1}}"#.to_vec(),
        ] {
            let body = Body::parse(&raw).unwrap();
            assert!(
                body.estimate_context(raw.len()).get() > estimate_context(raw.len()).get(),
                "{}",
                String::from_utf8_lossy(&raw)
            );
        }
    }

    #[test]
    fn body_context_uses_the_raw_length_when_accounting_is_unknown() {
        let mut body = Body::parse(b"{}").unwrap();
        body.shared.push(Field {
            key: Cow::Borrowed("messages"),
            raw: Raw::Mended(Bytes::from_static(b"\xff")),
        });
        assert_eq!(body.estimate_context(300), estimate_context(300));
        assert_eq!(Body::parse(b"{}").unwrap().estimate_context(0).get(), 0);
    }

    #[test]
    fn bodies_are_bounded_and_must_be_objects() {
        let huge = format!(
            "{{\"messages\":[{{\"role\":\"user\",\"content\":\"{}\"}}]}}",
            "x".repeat(8 << 20)
        );
        assert!(Body::parse(huge.as_bytes()).is_ok());
        let mut over = vec![b' '; MAX_BODY];
        assert!(matches!(Body::parse(&over), Err(BodyError::Json(_))));
        over.push(b' ');
        assert_eq!(Body::parse(&over).err(), Some(BodyError::Oversized));
        assert!(matches!(Body::parse(b"[1]"), Err(BodyError::Json(_))));
        assert!(matches!(Body::parse(b"{\"a\":"), Err(BodyError::Json(_))));
        let wide: String = (0..=MAX_FIELDS)
            .map(|i| format!("\"k{i}\":0"))
            .collect::<Vec<_>>()
            .join(",");
        assert_eq!(
            Body::parse(format!("{{{wide}}}").as_bytes()).err(),
            Some(BodyError::Fields)
        );
        let local = Body::parse(br#"{"model":"local","messages":[]}"#).unwrap();
        assert_eq!((local.lane, local.stream), (Lane::Local, false));
        let escaped = Body::parse(br#"{"model":"ai-deals/loc\u0061l","messages":[]}"#).unwrap();
        assert_eq!(escaped.lane, Lane::Local);
        let aliased =
            Body::parse(br#"{"provider_url":"x","provider_base_url":"y","messages":[]}"#).unwrap();
        let v = render(&aliased, Attempt::Local(Gpu::Rtx5090));
        assert!(v.get("provider_url").is_none() && v.get("provider_base_url").is_none());
        let v = render(&local, Attempt::Local(Gpu::Rtx5090));
        assert!(v.get("stream_options").is_none());
        assert_eq!(
            v["chat_template_kwargs"],
            serde_json::json!({"enable_thinking":true,"reasoning_effort":"medium"})
        );
    }

    #[test]
    fn tier_lanes_require_an_exact_model_name() {
        for (model, lane) in [
            ("main", Lane::Main),
            ("ai-deals/main", Lane::Main),
            ("economy", Lane::Economy),
            ("ai-deals/economy", Lane::Economy),
            ("local", Lane::Local),
            ("ai-deals/local", Lane::Local),
            ("prefix/local", Lane::Local),
            ("auto", Lane::Auto),
            ("ai-deals/auto", Lane::Auto),
            ("prefix/main", Lane::Auto),
            ("main/suffix", Lane::Auto),
            ("prefix/economy", Lane::Auto),
            ("economy/suffix", Lane::Auto),
            ("only/main", Lane::Auto),
            ("ai-deals/only/economy", Lane::Auto),
            ("only/local", Lane::Auto),
        ] {
            let raw = serde_json::to_vec(&serde_json::json!({"model": model})).unwrap();
            let body = Body::parse(&raw).unwrap();
            assert_eq!(body.lane, lane, "{model}");
        }
    }

    #[test]
    fn bad_or_conflicting_limits_do_not_expand_the_budget() -> Result<(), BodyError> {
        for input in [
            r#"{"max_tokens":1e2}"#,
            r#"{"max_tokens":0}"#,
            r#"{"max_tokens":-1}"#,
            r#"{"max_completion_tokens":1,"max_tokens":2}"#,
            r#"{"max_tokens":2,"max_completion_tokens":1}"#,
        ] {
            assert_eq!(Body::parse(input.as_bytes()).err(), Some(BodyError::Limit));
        }
        let body = Body::parse(br#"{"max_completion_tokens":12,"max_tokens":12}"#)?;
        assert_eq!(body.requested, Some(Tokens::new(12)));
        Ok(())
    }

    #[test]
    fn split_terminal_events_complete_the_stream() {
        for marker in ["[DONE]", r#"{"choices":[{"finish_reason":"stop"}]}"#] {
            let mut tail = Tail::default();
            tail.push(b"data: {\"choices\":[{\"finish_reason\":null}]}\n\n");
            assert!(!tail.completed());
            for b in format!("data: {marker}\r\n\r\n").bytes() {
                tail.push(&[b]);
            }
            assert!(tail.completed());
        }
    }

    #[test]
    fn only_output_or_a_final_result_commits_a_reply() {
        let mut pre = Precommit::default();
        assert_eq!(
            pre.push(
                b": keep-alive\n\ndata: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n"
            ),
            Verdict::Pending
        );
        assert_eq!(
            pre.push(b"data: {\"choices\":[{\"delta\":{\"content\":\"\"}}]}\n\ndata: {\"choi"),
            Verdict::Pending
        );
        assert_eq!(
            pre.push(b"ces\":[{\"delta\":{\"reasoning_content\":\"hm\"}}]}\n"),
            Verdict::Commit
        );
        let bytes = pre.into_bytes();
        assert!(bytes.starts_with(b": keep-alive") && bytes.ends_with(b"}]}\n"));
        for visible in [
            &br#"{"choices":[{"delta":{"tool_calls":[{"index":0}]}}]}"#[..],
            &br#"{"choices":[{"delta":{"reasoning_details":[{"type":"reasoning.text"}]}}]}"#[..],
            br#"{"choices":[{"delta":{},"finish_reason":"stop"}]}"#,
            br#"{"choices":[{"message":{"content":"x"}}]}"#,
            b" [DONE]",
        ] {
            assert_eq!(classify(visible), Event::Visible);
        }
        assert_eq!(classify(br#"{"error":{"message":"x"}}"#), Event::Failed);
        assert_eq!(classify(br#"{"error":null,"choices":[]}"#), Event::Quiet);
        for quiet in [
            &br#"{"choices":[{"delta":{"tool_calls":[]}}]}"#[..],
            &br#"{"choices":[{"delta":{"reasoning_details":[]}}]}"#[..],
            br#"{"choices":[{"delta":{"content":"yes"}},{"message":{"content":42}}]}"#,
            br#"{"choices":[{"finish_reason":false}]}"#,
        ] {
            assert_eq!(classify(quiet), Event::Quiet);
        }
        assert_eq!(
            classify(br#"{"choices":[{},{"delta":{"content":"\u2603"}}],"error":{}}"#),
            Event::Failed
        );
        let mut quiet = Precommit::default();
        assert_eq!(quiet.push(&b": keep-alive\n".repeat(400)), Verdict::Pending);
        let mut edge = Precommit::default();
        assert_eq!(edge.push(&vec![b' '; PRECOMMIT_LIMIT]), Verdict::Pending);
        assert_eq!(edge.push(b" "), Verdict::Commit);
        assert_eq!(edge.into_bytes().len(), PRECOMMIT_LIMIT);
        let mut oversized = Precommit::default();
        assert_eq!(
            oversized.push(&vec![b' '; PRECOMMIT_LIMIT * 2]),
            Verdict::Commit
        );
        assert_eq!(oversized.into_bytes().len(), PRECOMMIT_LIMIT);
        let mut bad = Precommit::default();
        assert_eq!(
            bad.push(b"data: {\"error\":{\"code\":503}}\n"),
            Verdict::Failed
        );
    }

    #[test]
    fn supply_and_credit_errors_accept_code_or_type() {
        for code in [
            "minimum_discount_supply_cooldown",
            "no_healthy_sellers",
            "no_healthy_trusted_sellers",
            "privacy_level_capacity_unavailable",
            "overloaded_error",
            "price_limit_exceeded",
            "no_available_offers",
            "insufficient_liquidity",
        ] {
            for json in [
                format!(r#"{{"error":{{"code":"{code}","type":null}}}}"#),
                format!(r#"{{"error":{{"code":null,"type":"{code}"}}}}"#),
                format!(r#"{{"error":{{"code":503,"type":"{code}"}}}}"#),
                format!(r#"{{"error":{{"code":"{code}","type":503}}}}"#),
            ] {
                assert!(supply_unavailable(json.as_bytes()), "{json}");
            }
        }
        for code in [
            "insufficient_credits",
            "insufficient_balance",
            "billing_error",
        ] {
            for json in [
                format!(r#"{{"error":{{"code":"{code}","type":null}}}}"#),
                format!(r#"{{"error":{{"code":null,"type":"{code}"}}}}"#),
                format!(r#"{{"error":{{"code":503,"type":"{code}"}}}}"#),
                format!(r#"{{"error":{{"code":"{code}","type":503}}}}"#),
            ] {
                assert!(credit_exhausted(json.as_bytes()), "{json}");
            }
        }
        assert!(!supply_unavailable(
            br#"{"error":{"code":"insufficient_credits","type":null}}"#
        ));
        assert!(!credit_exhausted(
            br#"{"error":{"code":"no_healthy_sellers","type":null}}"#
        ));
    }

    #[test]
    fn usage_comes_from_the_last_usage_chunk_in_a_bounded_tail() {
        let mut tail = Tail::default();
        tail.push(&vec![b'x'; TAIL * 2]);
        tail.push(b"\ndata: {\"choices\":[],\"usage\":{\"prompt_tokens\":7,\"completion_tokens\":3,\"buyer_cost_micro\":12}}\n\ndata: [DONE]\n\n");
        let u = tail.usage().unwrap();
        assert_eq!(
            (u.prompt.get(), u.completion.get(), u.charged),
            (7, 3, Some(Spend::new(12)))
        );
        assert!(tail.buf.len() <= 2 * TAIL);
        let pad = "p".repeat(3_000);
        let mut wide = Tail::default();
        wide.push(format!("data: {{\"usage\":{{\"prompt_tokens\":5,\"details\":\"{pad}\"}}}}\n\ndata: [DONE]\n").as_bytes());
        assert_eq!(wide.usage().map(|u| u.prompt.get()), Some(5));
        assert_eq!(usage(br#"{"usage":null}"#), None);
        assert_eq!(
            usage(br#"{"usage":{"prompt_tokens":1}}"#).unwrap().charged,
            None
        );
    }
}
