#![no_main]
//! A body keeps its form, and nothing is left to redact after one pass.
use billion_token_router::scrub::{Policy, Redactor};
use libfuzzer_sys::fuzz_target;
use serde::de::IgnoredAny;
use std::sync::LazyLock;

static BOTH: LazyLock<[Redactor; 2]> = LazyLock::new(|| {
    [Policy::Secrets, Policy::SecretsAndPii].map(|policy| {
        let vars = [(
            "APP_PASSWORD".to_owned(),
            "correct horse battery".to_owned(),
        )];
        Redactor::new(policy, vars).unwrap()
    })
});

fn is_json(body: &[u8]) -> bool {
    serde_json::from_slice::<IgnoredAny>(body).is_ok()
}

fn check(redactor: &Redactor, body: &[u8]) {
    let Some(once) = redactor.bytes(body) else {
        return;
    };
    assert!(
        !is_json(body) || is_json(&once),
        "valid JSON became {}",
        String::from_utf8_lossy(&once)
    );
    let twice = redactor.bytes(&once);
    assert!(
        twice.as_ref().is_none_or(|twice| *twice == once),
        "{}\nis redacted again to\n{}",
        String::from_utf8_lossy(&once),
        String::from_utf8_lossy(&twice.unwrap_or_default())
    );
}

fuzz_target!(|data: &[u8]| {
    let Some((&first, rest)) = data.split_first() else {
        return;
    };
    let redactor = &BOTH[usize::from(first & 1)];
    if first & 2 == 0 {
        return check(redactor, rest);
    }
    // Most mutations break JSON, so half of the inputs are only its texts.
    let text = String::from_utf8_lossy(rest);
    let mut parts = text.splitn(3, '\n');
    let mut part = || parts.next().unwrap_or("").to_owned();
    let (key, value) = (part(), part());
    let body = serde_json::json!({key: value, "messages": [{"role": "user", "content": part()}]});
    check(redactor, body.to_string().as_bytes());
});
