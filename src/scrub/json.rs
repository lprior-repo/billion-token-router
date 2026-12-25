use super::{
    Redactor,
    span::{Edit, string_end},
};
use ai_deals_core::wire::mend_escapes;
use memchr::memmem;
use scrubber::patterns::is_secret_field_name;
use serde::de::IgnoredAny;
use std::{borrow::Cow, ops::Range};

const ROUTING: [&str; 3] = ["model", "ai_deals_root", "ai_deals_session"];

/// Shorter payloads are scanned, since they rarely look like a key by chance.
const MIN_MEDIA: usize = 1024;

/// Exact types, so that nothing can hide in the name of one.
const MEDIA: [&str; 25] = [
    "image/png",
    "image/jpeg",
    "image/jpg",
    "image/gif",
    "image/webp",
    "image/bmp",
    "image/tiff",
    "image/avif",
    "image/heic",
    "image/heif",
    "audio/wav",
    "audio/x-wav",
    "audio/mpeg",
    "audio/mp3",
    "audio/mp4",
    "audio/m4a",
    "audio/aac",
    "audio/ogg",
    "audio/flac",
    "audio/webm",
    "video/mp4",
    "video/mpeg",
    "video/webm",
    "video/quicktime",
    "application/pdf",
];

/// Where the chat API puts base64 audio without a `data:` prefix, in `data`.
const RAW_AUDIO: [&[&str]; 3] = [
    &["messages", "messages", "content", "content", "input_audio"],
    &["choices", "choices", "message", "audio"],
    &["choices", "choices", "delta", "audio"],
];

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

struct Open<'a> {
    key: Option<Cow<'a, str>>,
}

struct Walk<'a> {
    redactor: &'a Redactor,
    skip: &'a [Range<usize>],
    open: Vec<Open<'a>>,
    key: Option<Cow<'a, str>>,
    edits: Vec<Edit>,
}

pub(super) fn scrub(redactor: &Redactor, json: &str, skip: &[Range<usize>]) -> Vec<Edit> {
    let bytes = json.as_bytes();
    let mut walk = Walk {
        redactor,
        skip,
        open: Vec::new(),
        key: None,
        edits: Vec::new(),
    };
    let mut at = 0;
    while let Some(&byte) = bytes.get(at) {
        let start = at;
        at += 1;
        match byte {
            b'{' | b'[' => walk.enter(byte == b'['),
            b'}' | b']' => walk.leave(),
            b'"' => {
                at = string_end(bytes, at);
                let is_key = bytes[at..]
                    .iter()
                    .find(|b| !b.is_ascii_whitespace())
                    .is_some_and(|b| *b == b':');
                if is_key {
                    walk.name(start, &json[start..at]);
                } else {
                    walk.string(start, &json[start..at]);
                }
            }
            b'-' | b'0'..=b'9' => {
                at += bytes[at..]
                    .iter()
                    .take_while(|b| matches!(b, b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-'))
                    .count();
                walk.number(start, &json[start..at]);
            }
            _ => (),
        }
    }
    walk.edits
}

impl<'a> Walk<'a> {
    fn enter(&mut self, list: bool) {
        let key = if list {
            self.key.clone()
        } else {
            self.key.take()
        };
        self.open.push(Open { key });
    }

    fn leave(&mut self) {
        self.key = self.open.pop().and_then(|open| open.key);
    }

    fn name(&mut self, start: usize, token: &'a str) {
        let name = decode(token);
        let clean = self.redactor.text(&name);
        self.replace(start, token, clean);
        self.key = Some(name);
    }

    fn string(&mut self, start: usize, token: &str) {
        if self.is_routing() || self.skip.iter().any(|s| s.start == start) || self.is_media(token) {
            return;
        }
        let key = self.field_name().filter(|key| !self.is_model_token(key));
        let clean = self.redactor.field(key, &decode(token));
        self.replace(start, token, clean);
    }

    fn number(&mut self, start: usize, token: &str) {
        if let Some(name) = self.field_name() {
            let clean = self.redactor.field(Some(name), token);
            self.replace(start, token, clean);
        }
    }

    fn replace(&mut self, start: usize, token: &str, clean: Option<String>) {
        if let Some(clean) = clean {
            self.edits
                .push((start..start + token.len(), encode(&clean)));
        }
    }

    fn field_name(&self) -> Option<&str> {
        self.key.as_deref()
    }

    fn is_routing(&self) -> bool {
        self.open.len() == 1 && self.key.as_deref().is_some_and(|k| ROUTING.contains(&k))
    }

    fn is_model_token(&self, key: &str) -> bool {
        key == "token" && self.path().flatten().any(|name| name == "logprobs")
    }

    fn path(&self) -> impl Iterator<Item = Option<&str>> {
        self.open.iter().map(|open| open.key.as_deref())
    }

    fn is_media(&self, token: &str) -> bool {
        let value = token.trim_matches('"');
        let payload = media_payload(value).or_else(|| self.is_raw_audio().then_some(value));
        payload.is_some_and(is_long_base64)
            && !self.field_name().is_some_and(is_secret_field_name)
            && !self
                .redactor
                .literals()
                .any(|secret| memmem::find(value.as_bytes(), secret.as_bytes()).is_some())
    }

    fn is_raw_audio(&self) -> bool {
        self.key.as_deref() == Some("data")
            && RAW_AUDIO
                .iter()
                .any(|path| self.path().skip(1).eq(path.iter().copied().map(Some)))
    }
}

fn media_payload(value: &str) -> Option<&str> {
    let (kind, payload) = value.strip_prefix("data:")?.split_once(";base64,")?;
    MEDIA.contains(&kind).then_some(payload)
}

fn is_long_base64(payload: &str) -> bool {
    let body = payload
        .strip_suffix("==")
        .or_else(|| payload.strip_suffix('='))
        .unwrap_or(payload);
    // Whole blocks without an early exit let the compiler vectorize this.
    body.len() >= MIN_MEDIA
        && body.as_bytes().chunks(1024).all(|block| {
            block.iter().fold(true, |ok, b| {
                ok & (b.is_ascii_alphanumeric() | (*b == b'+') | (*b == b'/'))
            })
        })
}

#[cfg(test)]
mod tests {
    use super::super::{MARKER, Policy, Redactor};
    use serde_json::{Value, json};

    const AWS: &str = "AKIAIOSFODNN7EXAMPLE";
    const GHP: &str = "ghp_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

    fn redactor() -> Redactor {
        Redactor::new(Policy::Secrets, []).unwrap()
    }

    fn scrubbed(body: &Value) -> Value {
        let raw = body.to_string();
        let out = redactor().bytes(raw.as_bytes());
        serde_json::from_slice(out.as_deref().unwrap_or(raw.as_bytes())).unwrap()
    }

    fn payload() -> String {
        format!("{}/{AWS}/{}", "iVBO".repeat(300), "Rw0K".repeat(300))
    }

    fn image(url: String) -> Value {
        json!({"messages": [{"content": [{"image_url": {"url": url}}]}]})
    }

    #[test]
    fn base64_media_that_looks_like_a_key_is_left_alone() {
        for kind in [
            "image/png",
            "image/jpeg",
            "audio/wav",
            "video/mp4",
            "application/pdf",
        ] {
            for end in ["", "=", "=="] {
                let body = image(format!("data:{kind};base64,{}{end}", payload()));
                assert!(scrubbed(&body) == body, "{kind}{end}");
            }
        }
    }

    #[test]
    fn anything_but_a_whole_media_uri_is_still_scanned() {
        let data = payload();
        for url in [
            data.clone(),
            format!("data:image/png;base64,{data} {GHP}"),
            format!("data:image/png;base64,{data}==={AWS}"),
            format!("data:image/png;base64,{data}==="),
            format!("see data:image/png;base64,{data}"),
            format!("data:image/png,{data}"),
            format!("data:image/png;name=x;base64,{data}"),
            format!("data:image/svg+xml;base64,{data}"),
            format!("data:text/plain;base64,{data}"),
            format!("data:image/{GHP};base64,{data}"),
            format!("data:image/png;base64,/{AWS}/"),
        ] {
            let out = scrubbed(&image(url)).to_string();
            assert!(!out.contains(AWS) && !out.contains(GHP), "{out}");
        }
        let password = json!({"password": format!("data:image/png;base64,{data}")});
        assert_eq!(scrubbed(&password)["password"], MARKER);
    }

    #[test]
    fn a_known_secret_inside_media_is_still_redacted() {
        let vars = [("SOME_KEY".to_owned(), "horsebattery".to_owned())];
        let redactor = Redactor::new(Policy::Secrets, vars).unwrap();
        let body = image(format!(
            "data:image/png;base64,{}horsebattery",
            "iVBO".repeat(300)
        ));
        let out = redactor.bytes(body.to_string().as_bytes()).unwrap();
        assert!(!String::from_utf8_lossy(&out).contains("horsebattery"));
    }

    #[test]
    fn raw_audio_is_left_alone_only_in_its_own_place() {
        let data = payload();
        for body in [
            json!({"messages": [{"role": "user", "content": [
                {"type": "input_audio", "input_audio": {"data": data, "format": "wav"}}
            ]}]}),
            json!({"choices": [{"message": {"audio": {"data": data, "transcript": "hi"}}}]}),
            json!({"choices": [{"delta": {"audio": {"data": data}}}]}),
        ] {
            assert!(scrubbed(&body) == body);
        }
        for body in [
            json!({"data": data}),
            json!({"messages": [{"content": [{"input": {"data": data}}]}]}),
            json!({"messages": [{"content": [{"input_audio": {"format": data}}]}]}),
            json!({"metadata": {"input_audio": {"data": data}}}),
            json!({"messages": [{"content": [{"input_audio": {"data": format!("{data} x")}}]}]}),
        ] {
            assert!(!scrubbed(&body).to_string().contains(AWS), "{body}");
        }
    }
}
