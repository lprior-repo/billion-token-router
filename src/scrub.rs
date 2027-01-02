mod credentials;
mod json;
mod patterns;
mod source_code;
mod span;
mod stream;
mod unfinished;

pub use stream::Stream;

use axum::http::{HeaderMap, HeaderValue, header};
use bytes::Bytes;
use memchr::memmem;
use scrubber::{EnvLoader, Scrubber, patterns::is_secret_field_name};
use std::{
    fmt, io, panic,
    sync::{Arc, OnceLock},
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
        Self::new_with_secrets(policy, vars, std::iter::empty())
    }

    pub fn new_with_secrets(
        policy: Policy,
        vars: impl IntoIterator<Item = (String, String)>,
        extra: impl IntoIterator<Item = String>,
    ) -> anyhow::Result<Self> {
        let built_in = scrubber::patterns::NAMES
            .iter()
            .filter(|name| **name != patterns::REPLACED && !source_code::REPLACED.contains(name));
        let builder = patterns::extra()
            .into_iter()
            .chain(source_code::narrowed())
            .fold(Scrubber::builder().only(built_in), |b, p| b.pattern(p));
        Self::build(builder, policy, vars, extra)
    }

    fn build(
        mut builder: scrubber::ScrubberBuilder,
        policy: Policy,
        vars: impl IntoIterator<Item = (String, String)>,
        extra: impl IntoIterator<Item = String>,
    ) -> anyhow::Result<Self> {
        let mut combined = credentials::from_environment(vars);
        combined.extend(credentials::with_encoded_forms(extra.into_iter().collect()));
        combined.sort_unstable_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
        combined.dedup();
        let environment: Arc<[String]> = combined.into();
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
        Self::new(policy, EnvLoader::process_vars())
    }

    pub fn from_env_with_secrets(
        policy: Policy,
        extra: impl IntoIterator<Item = String>,
    ) -> anyhow::Result<Self> {
        Self::new_with_secrets(policy, EnvLoader::process_vars(), extra)
    }

    pub fn for_client(&self, headers: &HeaderMap) -> Self {
        Self {
            credentials: credentials::from_headers(headers).into(),
            ..self.clone()
        }
    }

    pub fn text(&self, text: &str) -> Option<String> {
        self.scrub_text(None, text)
    }

    fn scrub_text(&self, key: Option<&str>, text: &str) -> Option<String> {
        if text.len() < MIN_TEXT {
            return None;
        }
        let known = self.known(text);
        let input = known.as_deref().unwrap_or(text);
        let Some(key) = key.filter(|key| is_secret_field_name(key)) else {
            let scrubbed = self.patterns.scrub(input);
            return if scrubbed == input {
                known
            } else {
                Some(scrubbed)
            };
        };
        // The value is only a secret through its name, so a JSON field
        // holding it is the shape the keyed patterns know.
        let object = serde_json::json!({ key: input });
        match self.patterns.scrub_json(&object) {
            serde_json::Value::Object(fields) => match fields.into_iter().next() {
                Some((_, serde_json::Value::String(out))) if out == input => known,
                Some((_, serde_json::Value::String(out))) => Some(out),
                _ => Some(MARKER.to_owned()),
            },
            _ => Some(MARKER.to_owned()),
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
        self.scrub_text(key, value)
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

    /// The value, unless it contains anything that would be redacted.
    pub fn header(&self, value: HeaderValue) -> Option<HeaderValue> {
        self.text(&String::from_utf8_lossy(value.as_bytes()))
            .is_none()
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

static LOGS: OnceLock<Result<Redactor, String>> = OnceLock::new();

/// Choose what is redacted from this process's own output. Without this call
/// the first log line settles on [`Policy::Secrets`].
pub fn init_logs(policy: Policy) -> anyhow::Result<()> {
    init_logs_with_secrets(policy, std::iter::empty())
}

pub fn init_logs_with_secrets(
    policy: Policy,
    extra: impl IntoIterator<Item = String>,
) -> anyhow::Result<()> {
    let redactor = Redactor::from_env_with_secrets(policy, extra)?;
    LOGS.set(Ok(redactor))
        .map_err(|_| anyhow::anyhow!("the log redaction is already set"))
}

/// Panic messages bypass `elog!`, so they are scrubbed here. A panic can start
/// inside the scrubber's own setup, so this never waits for that setup.
pub fn scrub_panics() {
    #[allow(clippy::print_stderr)]
    panic::set_hook(Box::new(|info| match LOGS.get() {
        Some(Ok(redactor)) => {
            let message = info.to_string();
            eprintln!("{}", redactor.text(&message).unwrap_or(message));
        }
        _ => match info.location() {
            Some(at) => eprintln!("panicked at {at}, message withheld"),
            None => eprintln!("{WITHHELD}"),
        },
    }));
}

pub fn line(message: &str) -> String {
    let redactor =
        LOGS.get_or_init(|| Redactor::from_env(Policy::Secrets).map_err(|e| e.to_string()));
    withhold_unless(redactor.as_ref().map_err(String::as_str), message)
}

fn withhold_unless<E>(redactor: Result<&Redactor, E>, message: &str) -> String {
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
                [],
            )
        };
        assert!(broken().is_err());
        assert_eq!(
            withhold_unless(broken().as_ref(), &format!("oops {GHP}")),
            WITHHELD
        );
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
        for name in credentials::HEADERS {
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
    fn a_header_with_any_kind_of_secret_is_dropped() {
        let redactor = redactor(&[("APP_TOKEN", "horse-battery")]);
        for value in [format!("id-{GHP}"), "id horse-battery".to_owned()] {
            assert_eq!(
                redactor.header(HeaderValue::from_str(&value).unwrap()),
                None
            );
        }
        for value in ["text/event-stream", "surplus/gpt-6-luna@seller", "req-1"] {
            let value = HeaderValue::from_static(value);
            assert_eq!(redactor.header(value.clone()), Some(value));
        }
    }

    #[test]
    fn keys_of_other_providers_are_redacted() {
        let hex = "0f1e2d3c4b5a69788796a5b4c3d2e1f0";
        let word = "aB3dE5fG7hJ9kL2mN4pQ6rS8tU1vW3xY5zA7bC9dE2fG4hJ6kM8nP1qR3s";
        let redactor = redactor(&[]);
        for token in [
            format!("sk-or-v1-{hex}{hex}"),
            format!("sk-live-{hex}"),
            format!("gsk_{word}"),
            format!("xai-{word}"),
            format!("pplx-{word}"),
            format!("nvapi-{word}"),
            format!("r8_{word}"),
            format!("dop_v1_{hex}{hex}"),
            format!("dckr_pat_{word}"),
            format!("SG.{}.{word}", &word[..22]),
            format!("shpat_{hex}"),
            format!("lin_api_{word}"),
            format!("figd_{word}"),
            format!("ntn_{word}"),
            format!("sntrys_{word}"),
            format!("sbp_{hex}{}", &hex[..8]),
            format!("sb_secret_{word}"),
            format!("AGE-SECRET-KEY-1{}", word.to_ascii_uppercase()),
            format!("ATATT3xFfGF0{word}"),
            format!("dapi{hex}"),
            format!("1//0{word}"),
            format!("glpat-{}", &word[..20]),
            format!("glpat-{}.01.0a1b2c3d4", &word[..27]),
            format!("GR1348941{}", &word[..20]),
        ] {
            let text = format!("use '{token}', then go");
            assert_eq!(
                redactor.text(&text),
                Some(format!("use '{MARKER}', then go")),
                "{token}"
            );
        }
        for (before, secret, after) in [
            ("AccountKey=", format!("{word}{}==", &word[..28]), ";x"),
            (
                "https://h/c?sv=1&sig=",
                format!("{}%3D", &word[..43]),
                "&se=1",
            ),
            ("https://h/k?X-Amz-Signature=", hex.repeat(2), "&x=1"),
            (
                "https://hooks.slack.com/services/T01/B02/",
                word[..24].into(),
                " ok",
            ),
            ("https://discord.com/api/webhooks/123/", word.into(), " ok"),
            ("bot 123456789", format!(":AA{}", &word[..33]), " ok"),
        ] {
            assert_eq!(
                redactor.text(&format!("{before}{secret}{after}")),
                Some(format!("{before}{MARKER}{after}")),
                "{before}"
            );
        }
    }

    #[test]
    fn names_that_only_look_like_keys_are_kept() {
        let redactor = redactor(&[]);
        for text in [
            "pip install sk-learn-pipeline-2024-release-notes",
            "class sk-circle-fade-dot sk-child sk-circle-10-of-12",
            "task-or-v1-0123456789abcdef0123456789abcdef",
            "commit 0f1e2d3c4b5a69788796a5b4c3d2e1f00f1e2d3c",
            "uuid 6f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0",
            "sha256:0f1e2d3c4b5a69788796a5b4c3d2e1f00f1e2d3c4b5a69788796a5b4c3d2e1f0",
            "let sig = verify(&key)?; https://h/x?sig=short&y=1",
            "xai-org/grok-prompts and gsk_test and dapi docs",
            "10:AAPL 2026-12-25T00:17:26 at 1//0",
        ] {
            assert_eq!(redactor.text(text), None, "{text}");
        }
    }

    #[test]
    fn source_code_about_tokens_is_kept() {
        let redactor = redactor(&[]);
        for text in [
            "pub frag_token: __u32,",
            "pub const IORING_MSG_RING_FLAGS_PASS: u32 = 2;",
            "const UNPARK_TOKEN: UnparkToken = UnparkToken(0);",
            "fn contains_token(&self, token: C) -> bool {",
            "paren_token: parenthesized!(content in input),",
            "colon_token: input.parse()?,",
            "let eq_token: Token![=] = input.parse()?;",
            "uint32_t token = next_id(ctx);",
            "token = tokens[i];",
            "secret: &'a [u8], token: [u8; 32], jwt: Option<Jwt>",
            "client(token=self.token, password=config.password)",
            "password = getpass.getpass()",
            "let api_key = std::env::var(\"X_KEY\")?;",
            "token = parser.next()",
            "const apiKey = process.env.OPENAI_KEY;",
            "NL80211_ATTR_SAE_PASSWORD = 277,",
            "const NEED_PASSWORD: NTSTATUS = 0xC00002DF;",
            "const OPTION_PASSWORD: u32 = 4097u32;",
            "lpPassword: LPCWSTR,",
            "pub pPassword: ::windows_sys::core::PWSTR,",
            "pub Password: *mut u16,",
            "println!(\"token={:?} {token:?}\");",
            "($token:ident, $typ:ident) => {",
            "DATABASE_URL: postgres://postgres:password@localhost:5432/todos",
            "DATABASE_URL: postgres://todos:todos@localhost:5432/todos",
        ] {
            assert_eq!(redactor.text(text), None, "{text}");
        }
    }

    #[test]
    fn credentials_assigned_in_text_are_redacted() {
        let redactor = redactor(&[]);
        for (text, secret) in [
            ("password: hunter2", "hunter2"),
            ("password: correcthorse", "correcthorse"),
            ("PASSWORD=opensesame", "opensesame"),
            ("export API_TOKEN=zq81kkq02mvn", "zq81kkq02mvn"),
            ("token = \"plainwords\"", "plainwords"),
            ("token: zq81kkq02mvn7", "zq81kkq02mvn7"),
            ("secret: 0f1e2d3c4b5a69788796a5b4c3d2e1f0", "0f1e2d3c"),
            ("api_key: abcdefabcdef12abcdefabcdef", "abcdefabcdef12"),
            ("{\"token\": \"zq81kkq02mvn\"}", "zq81kkq02mvn"),
            ("?api_key=zq81kkq02mvn&model=glm", "zq81kkq02mvn"),
            ("postgres://app:hunter2pw@db/x", "hunter2pw"),
            ("token: 81234567890", "81234567890"),
            ("password = 90210", "90210"),
            ("const API_KEY: &str = \"zq81kkq02mvn\";", "zq81kkq02mvn"),
            ("self.password = \"hunter2\";", "hunter2"),
            ("self.token = zq81kkq02mvn;", "zq81kkq02mvn"),
            ("if password == \"zq81kkq02mvn\"", "zq81kkq02mvn"),
            ("password = \"$ecret123x\"", "ecret123x"),
            ("token = $zq81kkq02mvn", "zq81kkq02mvn"),
            ("{\"token\": \"{zq81kkq02mvn}\"}", "zq81kkq02mvn"),
            ("password: summer.2024", "summer.2024"),
        ] {
            let out = redactor.text(text).unwrap_or_default();
            assert!(
                out.contains(MARKER) && !out.contains(secret),
                "{text}: {out}"
            );
        }
    }

    #[test]
    fn typed_key_constants_need_a_whole_word_before_key() {
        let redactor = redactor(&[]);
        for text in [
            r#"const API_KEY: &str = "zq81kkq02mvn";"#,
            r#"const SECRET_KEY: &str = "zq81kkq02mvn";"#,
            r#"const PRIVATE_KEY: &str = "zq81kkq02mvn";"#,
            r#"const ACCESS_KEY: &str = "zq81kkq02mvn";"#,
            r#"const AUTH_KEY: &str = "zq81kkq02mvn";"#,
            r#"api_key = "zq81kkq02mvn""#,
            r#"api-key == "zq81kkq02mvn""#,
            r#"const apiKey: &str = "zq81kkq02mvn";"#,
        ] {
            let out = redactor.text(text).unwrap_or_default();
            assert!(out.contains(MARKER), "{text}: {out}");
        }
        // A key that is not a credential keeps its value.
        for text in [
            r#"const monkey: &str = "zq81kkq02mvn";"#,
            r#"selector_key: &str = "zq81kkq02mvn""#,
            r#"turkey: &str = "zq81kkq02mvn""#,
        ] {
            assert_eq!(redactor.text(text), None, "{text}");
        }
    }

    #[test]
    fn logs_follow_the_policy_they_were_started_with() {
        let text = "mail bob@example.com";
        let strict = Redactor::new(Policy::SecretsAndPii, []).unwrap();
        assert_eq!(
            withhold_unless::<()>(Ok(&strict), text),
            format!("mail {MARKER}")
        );
        assert_eq!(withhold_unless::<()>(Ok(&redactor(&[])), text), text);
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

    fn stream_content(redactor: Redactor, text: &str, size: usize) -> String {
        let mut stream = Stream::new(redactor);
        let mut raw = Vec::new();
        let chars: Vec<char> = text.chars().collect();
        for piece in chars.chunks(size) {
            let chunk: String = piece.iter().collect();
            let event = format!(
                "data: {}\n\n",
                json!({"id": "c1", "choices": [{"index": 0, "delta": {"content": chunk}, "finish_reason": null}]})
            );
            raw.extend_from_slice(&stream.push(&Bytes::from(event)));
        }
        raw.extend_from_slice(&stream.finish());
        String::from_utf8(raw)
            .unwrap()
            .lines()
            .filter_map(|line| line.strip_prefix("data: "))
            .filter(|line| *line != "[DONE]")
            .filter_map(|line| {
                serde_json::from_str::<Value>(line)
                    .unwrap()
                    .pointer("/choices/0/delta/content")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })
            .collect()
    }

    #[test]
    fn market_and_benchmark_tokens_are_redacted_in_text_json_headers_and_streams() {
        let redactor = redactor(&[]);
        let tokens = [
            "unsd_live_EXAMPLE0NOT0A0REAL0TOKEN012345",
            "unsd_oat_EXAMPLE0NOT0A0REAL0TOKEN067890",
            "unsd_ort_EXAMPLE0NOT0A0REAL0TOKEN0ABCDE",
            "aa_EXAMPLE0NOT0A0REAL0TOKEN-123_456",
        ];
        for token in tokens {
            assert_eq!(
                redactor.text(&format!("use '{token}' now")),
                Some(format!("use '{MARKER}' now")),
                "{token}"
            );
            let out = scrubbed(
                &redactor,
                &json!({"messages": [{"role": "user", "content": format!("key={token}")}]}),
            );
            assert_eq!(out["messages"][0]["content"], format!("key={MARKER}"));
            assert_eq!(
                redactor.header(HeaderValue::from_str(&format!("Bearer {token}")).unwrap()),
                None
            );
            let line = format!("before {token} after");
            for size in 1..=20 {
                let streamed = stream_content(redactor.clone(), &line, size);
                assert_eq!(
                    streamed,
                    format!("before {MARKER} after"),
                    "size {size}: {token}"
                );
                assert!(!streamed.contains("unsd_") && !streamed.contains("EXAMPLE0"));
            }
        }
        assert_eq!(redactor.text("unsd_live_short"), None);
        assert_eq!(redactor.text("aa_short"), None);
    }

    #[test]
    fn runtime_secrets_from_env_with_secrets_are_redacted_in_bytes_and_streams() {
        let raw = "keyring/opaque+runtime=secret0123";
        let encoded = "keyring%2Fopaque%2Bruntime%3Dsecret0123";
        let redactor = Redactor::from_env_with_secrets(
            Policy::Secrets,
            [raw.to_owned(), "short".to_owned(), raw.to_owned()],
        )
        .unwrap();

        let plain = format!("raw={raw} url={encoded} keep=short");
        let plain_out =
            String::from_utf8(redactor.bytes(plain.as_bytes()).unwrap().to_vec()).unwrap();
        assert_eq!(plain_out, format!("raw={MARKER} url={MARKER} keep=short"));

        let body =
            json!({"a": format!("v:{raw}"), "b": format!("https://example.invalid/?k={encoded}")});
        let body_out = scrubbed(&redactor, &body);
        assert_eq!(body_out["a"], format!("v:{MARKER}"));
        assert_eq!(
            body_out["b"],
            format!("https://example.invalid/?k={MARKER}")
        );

        for secret in [raw, encoded] {
            let line = format!("start {secret} finish");
            for size in 1..=24 {
                let streamed = stream_content(redactor.clone(), &line, size);
                assert_eq!(
                    streamed,
                    format!("start {MARKER} finish"),
                    "size {size}: {secret}"
                );
                assert!(
                    !streamed.contains("opaque")
                        && !streamed.contains("runtime")
                        && !streamed.contains("secret0123")
                );
            }
        }
    }

    #[test]
    fn new_with_secrets_merges_and_orders_longest_first() {
        let redactor = Redactor::new_with_secrets(
            Policy::Secrets,
            [("APP_TOKEN".to_owned(), "shared-secret".to_owned())],
            [
                "shared-secret-extended".to_owned(),
                "shared-secret".to_owned(),
            ],
        )
        .unwrap();
        assert_eq!(
            redactor.text("use shared-secret-extended and shared-secret"),
            Some(format!("use {MARKER} and {MARKER}"))
        );
    }
}
