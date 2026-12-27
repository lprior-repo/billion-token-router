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

const TOKEN_KINDS: [&str; 6] = ["access", "refresh", "auth", "api", "bearer", "secret"];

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

/// Where chat APIs put base64 media without a `data:` prefix.
const RAW_MEDIA: [(&str, &[&str]); 5] = [
    (
        "data",
        &["messages", "messages", "content", "content", "input_audio"],
    ),
    ("data", &["choices", "choices", "message", "audio"]),
    ("data", &["choices", "choices", "delta", "audio"]),
    (
        "data",
        &["messages", "messages", "content", "content", "source"],
    ),
    (
        "file_data",
        &["messages", "messages", "content", "content", "file"],
    ),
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
    list: bool,
}

struct Walk<'a> {
    redactor: &'a Redactor,
    skip: &'a [Range<usize>],
    open: Vec<Open<'a>>,
    key: Option<Cow<'a, str>>,
    edits: Vec<Edit>,
    choice: Choice,
}

/// The choice of a reply that is being read, and what to drop from it if
/// anything in it is redacted.
#[derive(Default)]
struct Choice {
    first_edit: usize,
    logprobs: Vec<Range<usize>>,
}

pub(super) fn scrub(redactor: &Redactor, json: &str, skip: &[Range<usize>]) -> Vec<Edit> {
    let bytes = json.as_bytes();
    let mut walk = Walk {
        redactor,
        skip,
        open: Vec::new(),
        key: None,
        edits: Vec::new(),
        choice: Choice::default(),
    };
    let mut at = 0;
    while let Some(&byte) = bytes.get(at) {
        let start = at;
        at += 1;
        match byte {
            b'{' | b'[' => walk.enter(start, byte == b'['),
            b'}' | b']' => walk.leave(at),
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
    fn enter(&mut self, start: usize, list: bool) {
        if self.is_in_choice() && self.key.as_deref() == Some("logprobs") {
            self.choice.logprobs.push(start..start);
        }
        let key = if list {
            self.key.clone()
        } else {
            self.key.take()
        };
        self.open.push(Open { key, list });
        if self.is_in_choice() {
            self.choice = Choice {
                first_edit: self.edits.len(),
                logprobs: Vec::new(),
            };
        }
    }

    fn leave(&mut self, end: usize) {
        if self.is_in_choice() {
            self.drop_logprobs();
        }
        self.key = self.open.pop().and_then(|open| open.key);
        if self.is_in_choice()
            && self.key.as_deref() == Some("logprobs")
            && let Some(at) = self.choice.logprobs.last_mut()
        {
            at.end = end;
        }
    }

    fn is_in_choice(&self) -> bool {
        matches!(
            self.open.as_slice(),
            [Open { list: false, .. }, Open { key: Some(name), list: true }, Open { list: false, .. }]
                if name == "choices"
        )
    }

    fn drop_logprobs(&mut self) {
        let spans = std::mem::take(&mut self.choice.logprobs);
        let edits = self.edits.split_off(self.choice.first_edit);
        if !edits.is_empty() {
            let outside = |(at, _): &Edit| !spans.iter().any(|span| span.contains(&at.start));
            self.edits.extend(edits.into_iter().filter(outside));
            self.edits
                .extend(spans.into_iter().map(|span| (span, "null".to_owned())));
        }
    }

    fn name(&mut self, start: usize, token: &'a str) {
        let name = decode(token);
        let clean = self.redactor.text(&name);
        self.replace(start, token, clean);
        self.key = Some(name);
    }

    fn string(&mut self, start: usize, token: &str) {
        if self.is_routing() || self.skip.iter().any(|s| s.start == start) {
            return;
        }
        let value = decode(token);
        if self.is_media(&value) {
            return;
        }
        let key = self.field_name().filter(|key| !self.is_model_token(key));
        let clean = self.redactor.field(key, &value);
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
        let key = self.key.as_deref()?;
        let listed = self.open.last().is_some_and(|open| open.list);
        listed
            .then(|| singular(key))
            .flatten()
            .filter(|name| is_secret_field_name(name))
            .or(Some(key))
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

    fn is_media(&self, value: &str) -> bool {
        let payload = media_payload(value).or_else(|| self.is_raw_media().then_some(value));
        payload.is_some_and(is_long_base64)
            && !self.field_name().is_some_and(is_secret_field_name)
            && !self
                .redactor
                .literals()
                .any(|secret| memmem::find(value.as_bytes(), secret.as_bytes()).is_some())
    }

    fn is_raw_media(&self) -> bool {
        RAW_MEDIA.iter().any(|(key, path)| {
            self.key.as_deref() == Some(*key)
                && self.path().skip(1).eq(path.iter().copied().map(Some))
        })
    }
}

/// `api_key` for `api_keys`. Lists of tokens are mostly tokenized text, so
/// `tokens` counts only after a word that makes them credentials.
fn singular(name: &str) -> Option<&str> {
    let single = name.strip_suffix(['s', 'S'])?;
    let Some(kind) = strip_end(single, "token") else {
        return Some(single);
    };
    let kind = kind.trim_end_matches(['_', '-']);
    TOKEN_KINDS
        .iter()
        .any(|word| strip_end(kind, word).is_some())
        .then_some(single)
}

fn strip_end<'a>(text: &'a str, end: &str) -> Option<&'a str> {
    let (rest, last) = text.split_at_checked(text.len().checked_sub(end.len())?)?;
    last.eq_ignore_ascii_case(end).then_some(rest)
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
    fn media_with_escaped_slashes_is_left_alone() {
        let body = image(format!("data:image/png;base64,{}", payload())).to_string();
        let escaped = body.replace('/', "\\/");
        assert_ne!(body, escaped);
        assert_eq!(redactor().bytes(escaped.as_bytes()), None);
        let leaking = escaped.replace("Rw0K\"", &format!("Rw0K {GHP}\""));
        assert_ne!(escaped, leaking);
        let out = redactor().bytes(leaking.as_bytes()).unwrap();
        assert!(!String::from_utf8_lossy(&out).contains(GHP));
    }

    #[test]
    fn raw_media_is_left_alone_only_in_its_own_place() {
        let data = payload();
        for body in [
            json!({"messages": [{"role": "user", "content": [
                {"type": "input_audio", "input_audio": {"data": data, "format": "wav"}}
            ]}]}),
            json!({"messages": [{"role": "user", "content": [
                {"type": "file", "file": {"file_data": data, "filename": "a.pdf"}}
            ]}]}),
            json!({"messages": [{"role": "user", "content": [
                {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": data}}
            ]}]}),
            json!({"choices": [{"message": {"audio": {"data": data, "transcript": "hi"}}}]}),
            json!({"choices": [{"delta": {"audio": {"data": data}}}]}),
        ] {
            assert!(scrubbed(&body) == body);
        }
        for body in [
            json!({"data": data}),
            json!({"file_data": data}),
            json!({"messages": [{"content": [{"source": {"file_data": data}}]}]}),
            json!({"messages": [{"content": [{"input": {"data": data}}]}]}),
            json!({"messages": [{"content": [{"input_audio": {"format": data}}]}]}),
            json!({"metadata": {"input_audio": {"data": data}}}),
            json!({"messages": [{"content": [{"input_audio": {"data": format!("{data} x")}}]}]}),
        ] {
            assert!(!scrubbed(&body).to_string().contains(AWS), "{body}");
        }
    }

    #[test]
    fn logprobs_are_dropped_from_a_choice_with_a_redaction() {
        let spelled = json!({"content": [
            {"token": "ghp_", "logprob": -1, "top_logprobs": [{"token": GHP}]},
            {"token": "AAAA", "logprob": -1}
        ]});
        let out = scrubbed(&json!({"choices": [
            {"logprobs": spelled, "message": {"content": format!("use {GHP}")}},
            {"message": {"content": format!("use {GHP}")}, "logprobs": spelled},
            {"message": {"tool_calls": [{"function": {"arguments": GHP}}]}, "logprobs": spelled},
            {"message": {"content": "clean"}, "logprobs": {"content": [{"token": "clean"}]}},
            {"message": {"content": GHP}, "logprobs": null},
            {"text": GHP, "logprobs": {"tokens": ["ghp_", "AAAA"]}}
        ]}));
        for at in [0, 1, 2, 4, 5] {
            assert!(out["choices"][at]["logprobs"].is_null(), "{at}: {out}");
        }
        assert_eq!(
            out["choices"][0]["message"]["content"],
            format!("use {MARKER}")
        );
        assert_eq!(
            out["choices"][3]["logprobs"]["content"][0]["token"],
            "clean"
        );
    }

    #[test]
    fn logprobs_outside_a_choice_are_kept() {
        let probs = json!({"content": [{"token": "keep"}]});
        let out = scrubbed(&json!({
            "logprobs": true,
            "messages": [{"role": "user", "content": GHP, "logprobs": probs}],
            "nested": {"choices": [{"text": GHP, "logprobs": probs}]},
            "choices": [{"message": {"content": GHP, "logprobs": probs}}]
        }));
        assert_eq!(out["logprobs"], true);
        assert_eq!(out["messages"][0]["logprobs"], probs);
        assert_eq!(out["nested"]["choices"][0]["logprobs"], probs);
        assert_eq!(out["choices"][0]["message"]["logprobs"], probs);
        let listed = json!({"choices": {"choices": {"text": GHP, "logprobs": probs}}});
        assert_eq!(scrubbed(&listed)["choices"]["choices"]["logprobs"], probs);
    }

    #[test]
    fn lists_under_plural_secret_names_are_redacted() {
        for name in [
            "api_keys",
            "apiKeys",
            "passwords",
            "client_secrets",
            "DB_PASSWORDS",
            "access_tokens",
            "refreshTokens",
        ] {
            let out = scrubbed(&json!({name: ["zq81kkq02mvn", 81234567890_u64, ["zq82kkq02mvn"]]}));
            assert_eq!(out, json!({name: [MARKER, MARKER, [MARKER]]}), "{name}");
        }
        let singular = scrubbed(&json!({"db_pass": ["zq81kkq02mvn"]}));
        assert_eq!(singular["db_pass"][0], MARKER);
    }

    #[test]
    fn token_lists_and_plain_lists_are_kept() {
        let body = json!({
            "tokens": ["zq81kkq02mvn", 81234567890_u64],
            "stop_tokens": ["zq81kkq02mvn"],
            "stopTokens": ["zq81kkq02mvn"],
            "bad_words_tokens": [81234567890_u64],
            "keys": ["zq81kkq02mvn"],
            "passwords": "zq81kkq02mvn",
            "api_keys": [{"name": "zq81kkq02mvn"}]
        });
        assert_eq!(scrubbed(&body), body);
    }

    #[test]
    fn tool_schemas_with_secret_names_are_unchanged() {
        let body = json!({"tools": [{"type": "function", "function": {
            "name": "login",
            "parameters": {
                "type": "object",
                "properties": {
                    "password": {"type": "string", "description": "The password of the account"},
                    "api_key": {"type": ["string", "null"], "enum": ["first-choice", "other1234"]},
                    "passwords": {"type": "array", "items": {"type": "string"}},
                    "api_keys": {"type": "array", "description": "Keys to rotate"}
                },
                "required": ["password", "api_key", "passwords", "api_keys"]
            }
        }}]});
        assert_eq!(scrubbed(&body), body);
        assert_eq!(redactor().bytes(body.to_string().as_bytes()), None);
    }
}
