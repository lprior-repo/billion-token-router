mod json;
mod patterns;
mod span;
mod stream;

pub use stream::Stream;

use axum::http::{HeaderMap, HeaderValue, header};
use bytes::Bytes;
use memchr::memmem;
use scrubber::{EnvLoader, Scrubber, patterns::is_secret_field_name};
use std::{
    fmt, io,
    sync::{Arc, LazyLock},
};

pub const MARKER: &str = "**redacted**";

pub const MIN_LITERAL: usize = 8;

const INLINE_BODY: usize = 64 * 1024;

const MIN_TEXT: usize = 6;

const WITHHELD: &str = "billion-token-router: log line withheld, redaction unavailable";

const PII: [&str; 14] = [
    "EmailAddress",
    "PhoneNumber",
    "IpAddressV4",
    "IpAddressV6",
    "SocialSecurityNumber",
    "Iban",
    "AmericanExpressCreditCard",
    "DinersCreditCard",
    "DiscoverCreditCard",
    "JcbCreditCard",
    "MasterCardCreditCard",
    "TroyCreditCard",
    "UnionPayCreditCard",
    "VisaCreditCard",
];

const CREDENTIAL_HEADERS: [&str; 6] = [
    "authorization",
    "proxy-authorization",
    "x-api-key",
    "api-key",
    "x-goog-api-key",
    "x-auth-token",
];

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Policy {
    #[default]
    Secrets,
    SecretsAndPii,
}

#[derive(Clone)]
pub struct Redactor {
    patterns: Arc<Scrubber>,
    policy: Policy,
    environment: Arc<[String]>,
    credentials: Arc<[String]>,
}

impl Redactor {
    pub fn new(
        policy: Policy,
        vars: impl IntoIterator<Item = (String, String)>,
    ) -> anyhow::Result<Self> {
        let builder = patterns::extra()
            .into_iter()
            .fold(Scrubber::builder().with_defaults(), |b, p| b.pattern(p));
        Self::build(builder, policy, vars)
    }

    fn build(
        mut builder: scrubber::ScrubberBuilder,
        policy: Policy,
        vars: impl IntoIterator<Item = (String, String)>,
    ) -> anyhow::Result<Self> {
        let loader = EnvLoader {
            min_length: MIN_LITERAL,
            ..EnvLoader::default()
        };
        let environment: Arc<[String]> = loader.values(vars).into();
        if policy == Policy::Secrets {
            builder = PII.into_iter().fold(builder, |b, name| b.exclude(name));
        }
        for value in environment.iter() {
            builder = builder.secret(value);
        }
        let patterns = builder
            .redaction(MARKER)
            .build()
            .map_err(|e| anyhow::anyhow!("cannot build the secret patterns: {e}"))?;
        Ok(Self {
            patterns: Arc::new(patterns),
            policy,
            environment,
            credentials: Arc::new([]),
        })
    }

    pub fn from_env(policy: Policy) -> anyhow::Result<Self> {
        static SECRETS: LazyLock<Result<Redactor, String>> = LazyLock::new(|| {
            Redactor::new(Policy::Secrets, EnvLoader::process_vars()).map_err(|e| e.to_string())
        });
        match policy {
            Policy::Secrets => SECRETS.clone().map_err(anyhow::Error::msg),
            Policy::SecretsAndPii => Self::new(policy, EnvLoader::process_vars()),
        }
    }

    pub fn for_client(&self, headers: &HeaderMap) -> Self {
        let mut found: Vec<String> = Vec::new();
        for value in CREDENTIAL_HEADERS
            .iter()
            .flat_map(|name| headers.get_all(*name))
            .filter_map(|value| value.to_str().ok())
        {
            let value = value.trim();
            let token = value.split_once(' ').map_or(value, |(_, t)| t.trim());
            if token.len() >= MIN_LITERAL && !found.iter().any(|f| f == token) {
                found.push(token.to_owned());
            }
        }
        found.sort_by_key(|token| std::cmp::Reverse(token.len()));
        Self {
            credentials: found.into(),
            ..self.clone()
        }
    }

    pub fn text(&self, text: &str) -> Option<String> {
        if text.len() < MIN_TEXT {
            return None;
        }
        let known = self.known(text);
        let input = known.as_deref().unwrap_or(text);
        let scrubbed = self.patterns.scrub(input);
        if scrubbed == input {
            known
        } else {
            Some(scrubbed)
        }
    }

    fn known(&self, text: &str) -> Option<String> {
        self.credentials.iter().fold(None, |done, token| {
            let input = done.as_deref().unwrap_or(text);
            match memmem::find(input.as_bytes(), token.as_bytes()) {
                Some(_) => Some(input.replace(token, MARKER)),
                None => done,
            }
        })
    }

    fn field(&self, key: Option<&str>, value: &str) -> Option<String> {
        let scrubbed = self.text(value);
        let Some(key) = key.filter(|key| is_secret_field_name(key)) else {
            return scrubbed;
        };
        let input = scrubbed.as_deref().unwrap_or(value);
        let object = serde_json::json!({ key: input });
        match self.patterns.scrub_json(&object) {
            serde_json::Value::Object(fields) => match fields.into_iter().next() {
                Some((_, serde_json::Value::String(out))) if out == input => scrubbed,
                Some((_, serde_json::Value::String(out))) => Some(out),
                _ => Some(MARKER.to_owned()),
            },
            _ => Some(MARKER.to_owned()),
        }
    }

    pub fn bytes(&self, body: &[u8]) -> Option<Bytes> {
        let text = String::from_utf8_lossy(body);
        if let Some(json) = json::valid(&text) {
            let edits = json::scrub(self, json, &[]);
            return (!edits.is_empty()).then(|| {
                let mut out = Vec::with_capacity(json.len());
                span::splice(json.as_bytes(), edits, &mut out);
                out.into()
            });
        }
        self.text(&text).map(Bytes::from)
    }

    pub async fn body<G: Send + 'static>(
        &self,
        body: Bytes,
        guard: G,
    ) -> io::Result<(Option<Bytes>, G)> {
        if body.len() <= INLINE_BODY {
            return Ok((self.bytes(&body), guard));
        }
        let redactor = self.clone();
        Ok(tokio::task::spawn_blocking(move || (redactor.bytes(&body), guard)).await?)
    }

    pub fn header(&self, value: HeaderValue) -> Option<HeaderValue> {
        self.credentials
            .iter()
            .all(|token| memmem::find(value.as_bytes(), token.as_bytes()).is_none())
            .then_some(value)
    }

    fn literals(&self) -> impl Iterator<Item = &str> {
        self.credentials
            .iter()
            .chain(self.environment.iter())
            .map(String::as_str)
    }
}

pub fn is_encoded(headers: &HeaderMap) -> bool {
    headers
        .get_all(header::CONTENT_ENCODING)
        .iter()
        .any(|v| !v.as_bytes().trim_ascii().eq_ignore_ascii_case(b"identity"))
}

pub fn line(message: &str) -> String {
    withhold_unless(Redactor::from_env(Policy::Secrets), message)
}

fn withhold_unless(redactor: anyhow::Result<Redactor>, message: &str) -> String {
    match redactor {
        Ok(redactor) => redactor.text(message).unwrap_or_else(|| message.to_owned()),
        Err(_) => WITHHELD.to_owned(),
    }
}

#[allow(clippy::print_stderr)]
pub fn log(message: fmt::Arguments<'_>) {
    eprintln!("{}", line(&message.to_string()));
}

#[macro_export]
macro_rules! elog {
    ($($message:tt)*) => {
        $crate::scrub::log(::std::format_args!($($message)*))
    };
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    const GHP: &str = "ghp_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    const ANT: &str = "sk-ant-api03-QQQQQQQQQQQQQQQQQQQQ";
    const PEM: &str = "-----BEGIN RSA PRIVATE KEY-----\nMIICWgIBAAKBgHvacpChvJ0Z/3rmMvH8+qxXOsPGXfi7WEz3LyhJq7G50fMyEi58\n-----END RSA PRIVATE KEY-----";

    fn redactor(vars: &[(&str, &str)]) -> Redactor {
        let vars = vars.iter().map(|(k, v)| (k.to_string(), v.to_string()));
        Redactor::new(Policy::Secrets, vars).unwrap()
    }

    fn scrubbed(redactor: &Redactor, body: &Value) -> Value {
        let raw = body.to_string();
        let out = redactor.bytes(raw.as_bytes());
        serde_json::from_slice(out.as_deref().unwrap_or(raw.as_bytes())).unwrap()
    }

    #[test]
    fn a_pattern_set_that_cannot_build_is_an_error_and_withholds_logs() {
        let broken = || {
            Redactor::build(
                Scrubber::builder().only(["NoSuchPattern"]),
                Policy::Secrets,
                [],
            )
        };
        assert!(broken().is_err());
        assert_eq!(withhold_unless(broken(), &format!("oops {GHP}")), WITHHELD);
    }

    #[test]
    fn patterns_and_secret_fields_are_redacted_and_structure_survives() {
        let out = scrubbed(
            &redactor(&[]),
            &json!({
                "model": "auto",
                "max_tokens": 4096,
                "password": "hunter2secret",
                "messages": [
                    {"role": "user", "content": format!("use {GHP} with {ANT}")},
                    {"role": "user", "content": PEM},
                    {"role": "assistant", "content": "keep me"},
                    {"role": "user", "content": &PEM[..100]},
                    {"role": "user", "content": "keep me too"},
                ]
            }),
        );
        assert_eq!(out["password"], MARKER);
        assert_eq!(out["max_tokens"], 4096);
        let text = out.to_string();
        assert!(!text.contains("ghp_") && !text.contains("sk-ant-") && !text.contains("MIIC"));
        assert_eq!(out["messages"].as_array().unwrap().len(), 5);
        assert_eq!(out["messages"][2]["content"], "keep me");
        assert_eq!(out["messages"][4]["content"], "keep me too");
    }

    #[test]
    fn a_numeric_secret_leaves_valid_json() {
        let raw = br#"{"password":12345678901,"n":12345678901}"#;
        let out = redactor(&[]).bytes(raw).unwrap();
        let out: Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(out["password"], MARKER);
        assert_eq!(out["n"], 12345678901_u64);
    }

    #[test]
    fn json_escapes_do_not_hide_a_secret() {
        let raw = format!(r#"{{"a":"\u0067hp_{}","b":"line\n{ANT}"}}"#, &GHP[4..]);
        let out = redactor(&[]).bytes(raw.as_bytes()).unwrap();
        let out: Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(out["a"], MARKER);
        assert_eq!(out["b"], format!("line\n{MARKER}"));
    }

    #[test]
    fn a_secret_beside_multibyte_text_or_a_lone_surrogate_keeps_the_body_valid() {
        let raw = format!(r#"{{"a":"é{GHP}é","b":"\ud800 {ANT}","c":"\ud800"}}"#);
        let out = redactor(&[]).bytes(raw.as_bytes()).unwrap();
        let text = std::str::from_utf8(&out).unwrap();
        assert!(
            !text.contains("ghp_") && !text.contains("sk-ant-"),
            "{text}"
        );
        assert!(
            text.contains('é') && text.ends_with(r#""c":"\ud800"}"#),
            "{text}"
        );
    }

    #[test]
    fn bodies_that_are_not_json_are_scrubbed_as_text() {
        let redactor = redactor(&[]);
        let html = format!("<p>bad key {GHP}</p>");
        let cut = format!(r#"{{"error":"bad key {GHP}"#);
        for body in [html, cut] {
            let out = redactor.bytes(body.as_bytes()).unwrap();
            assert!(memmem::find(&out, b"ghp_").is_none());
        }
    }

    #[test]
    fn personal_data_is_rewritten_only_on_request() {
        let body =
            json!({"content": "mail bob@example.com, card 4111 1111 1111 1111, host 10.1.2.3"});
        assert!(
            PII.iter()
                .all(|name| scrubber::patterns::NAMES.contains(name))
        );
        assert_eq!(scrubbed(&redactor(&[]), &body), body);
        let pii = Redactor::new(Policy::SecretsAndPii, []).unwrap();
        let out = scrubbed(&pii, &body).to_string();
        for value in ["bob@example.com", "4111", "10.1.2.3"] {
            assert!(!out.contains(value), "{value} in {out}");
        }
    }

    #[test]
    fn environment_values_need_a_credential_name_and_eight_characters() {
        let redactor = redactor(&[
            ("LONG_API_KEY", "horse-battery"),
            ("EXACT_TOKEN", "eightchr"),
            ("SHORT_TOKEN", "sevench"),
            ("EDITOR", "some-editor-name"),
        ]);
        assert_eq!(
            redactor.text("horse-battery eightchr sevench some-editor-name"),
            Some(format!("{MARKER} {MARKER} sevench some-editor-name"))
        );
    }

    #[test]
    fn every_credential_header_is_redacted_unless_it_is_too_short() {
        for name in CREDENTIAL_HEADERS {
            let mut headers = HeaderMap::new();
            headers.insert(name, HeaderValue::from_static("opaque-client-value"));
            let client = redactor(&[]).for_client(&headers);
            assert_eq!(
                client.text("echo opaque-client-value."),
                Some(format!("echo {MARKER}.")),
                "{name}"
            );
        }
        let mut headers = HeaderMap::new();
        headers.insert("authorization", HeaderValue::from_static("Bearer local"));
        headers.append(
            "authorization",
            HeaderValue::from_static("Token opaque-other"),
        );
        let client = redactor(&[]).for_client(&headers);
        assert_eq!(
            client.text("run local with opaque-other"),
            Some(format!("run local with {MARKER}"))
        );
        assert_eq!(
            client.header(HeaderValue::from_static("id-opaque-other")),
            None
        );
        assert!(client.header(HeaderValue::from_static("id-1")).is_some());
    }

    #[test]
    fn clean_bodies_are_not_copied() {
        let body =
            br#"{"messages":[{"role":"user","content":"a \"quoted\" \u00e9 1.50"}],"n":1.50}"#;
        assert_eq!(redactor(&[]).bytes(body), None);
    }

    #[tokio::test]
    async fn large_bodies_are_scanned_and_keep_their_guard() {
        let body = json!({"content": format!("{} {GHP}", "word ".repeat(INLINE_BODY / 4))});
        let guard = Arc::new(());
        let redactor = redactor(&[]);
        let scan = redactor.body(body.to_string().into(), Arc::clone(&guard));
        let (out, returned) = scan.await.unwrap();
        assert!(memmem::find(&out.unwrap(), b"ghp_").is_none());
        assert!(Arc::ptr_eq(&guard, &returned));
    }

    #[test]
    fn only_identity_content_encoding_is_readable() {
        let mut headers = HeaderMap::new();
        assert!(!is_encoded(&headers));
        headers.insert(
            header::CONTENT_ENCODING,
            HeaderValue::from_static("Identity"),
        );
        assert!(!is_encoded(&headers));
        headers.append(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
        assert!(is_encoded(&headers));
    }
}
