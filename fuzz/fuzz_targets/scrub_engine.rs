#![no_main]
//! The release build aborts on a panic, so the pattern engine must have none.
//! This target asserts nothing else and so runs on past other findings.
use axum::http::{HeaderMap, HeaderValue};
use billion_token_router::scrub::{Policy, Redactor, Stream};
use bytes::Bytes;
use libfuzzer_sys::fuzz_target;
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

fuzz_target!(|data: &[u8]| {
    let [first, step, rest @ ..] = data else {
        return;
    };
    // The start of the input is also the credential of the client.
    let mut headers = HeaderMap::new();
    if let Ok(value) = HeaderValue::from_bytes(&rest[..rest.len().min(usize::from(first >> 3))]) {
        headers.insert("x-api-key", value);
    }
    let redactor = BOTH[usize::from(first & 1)].for_client(&headers);
    let text = String::from_utf8_lossy(rest);
    let _ = redactor.text(&text);
    let _ = redactor.bytes(rest);
    let mut stream = Stream::new(redactor);
    for chunk in rest.chunks(1 + usize::from(*step) * 8) {
        let _ = stream.push(&Bytes::copy_from_slice(chunk));
    }
    let _ = stream.finish();
});
