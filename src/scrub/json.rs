use super::Redactor;
use ai_deals_core::wire::mend_escapes;
use serde::de::IgnoredAny;
use std::{borrow::Cow, ops::Range};

const ROUTING: [&str; 3] = ["model", "ai_deals_root", "ai_deals_session"];

pub(super) type Edit = (Range<usize>, String);

pub(super) fn valid(text: &str) -> Option<&str> {
    let first = text.trim_ascii_start().bytes().next()?;
    (matches!(first, b'{' | b'[') && serde_json::from_str::<IgnoredAny>(text).is_ok())
        .then_some(text)
}

pub(super) fn encode(text: &str) -> String {
    serde_json::Value::from(text).to_string()
}

pub(super) fn decode(token: &str) -> Cow<'_, str> {
    let inner = token
        .strip_prefix('"')
        .and_then(|t| t.strip_suffix('"'))
        .unwrap_or(token);
    if !inner.contains('\\') {
        return Cow::Borrowed(inner);
    }
    mend_escapes(token.as_bytes())
        .ok()
        .and_then(|mended| serde_json::from_slice(&mended).ok())
        .map_or(Cow::Borrowed(inner), Cow::Owned)
}

pub(super) fn splice(raw: &[u8], mut edits: Vec<Edit>, out: &mut Vec<u8>) {
    edits.sort_unstable_by_key(|(at, _)| at.start);
    let mut done = 0;
    for (at, text) in edits {
        out.extend_from_slice(&raw[done..at.start]);
        out.extend_from_slice(text.as_bytes());
        done = at.end;
    }
    out.extend_from_slice(&raw[done..]);
}

pub(super) fn scrub(redactor: &Redactor, json: &str, skip: &[Range<usize>]) -> Vec<Edit> {
    let bytes = json.as_bytes();
    let mut edits = Vec::new();
    let mut open: Vec<Option<Cow<'_, str>>> = Vec::new();
    let mut key: Option<Cow<'_, str>> = None;
    let mut at = 0;
    while let Some(&byte) = bytes.get(at) {
        let start = at;
        at += 1;
        match byte {
            b'{' => open.push(key.take()),
            b'[' => open.push(key.clone()),
            b'}' | b']' => key = open.pop().flatten(),
            b'"' => {
                at = string_end(bytes, at);
                let token = &json[start..at];
                let is_key = bytes[at..]
                    .iter()
                    .find(|b| !b.is_ascii_whitespace())
                    .is_some_and(|b| *b == b':');
                if is_key {
                    let name = decode(token);
                    if let Some(clean) = redactor.text(&name) {
                        edits.push((start..at, encode(&clean)));
                    }
                    key = Some(name);
                    continue;
                }
                let routing =
                    open.len() == 1 && key.as_deref().is_some_and(|k| ROUTING.contains(&k));
                if !routing
                    && !skip.iter().any(|s| s.start == start)
                    && let Some(clean) = redactor.field(
                        key.as_deref().filter(|key| !is_model_token(key, &open)),
                        &decode(token),
                    )
                {
                    edits.push((start..at, encode(&clean)));
                }
            }
            b'-' | b'0'..=b'9' => {
                at += bytes[at..]
                    .iter()
                    .take_while(|b| matches!(b, b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-'))
                    .count();
                if let Some(name) = key.as_deref()
                    && let Some(clean) = redactor.field(Some(name), &json[start..at])
                {
                    edits.push((start..at, encode(&clean)));
                }
            }
            _ => (),
        }
    }
    edits
}

fn is_model_token(key: &str, open: &[Option<Cow<'_, str>>]) -> bool {
    key == "token" && open.iter().flatten().any(|name| name == "logprobs")
}

fn string_end(bytes: &[u8], mut at: usize) -> usize {
    while let Some(next) = memchr::memchr2(b'"', b'\\', &bytes[at..]) {
        at += next + 1;
        if bytes[at - 1] == b'"' {
            return at;
        }
        at += 1;
    }
    bytes.len()
}
