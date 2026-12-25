#![no_main]
//! A stream keeps its lines and its JSON however it is cut, and nothing is
//! left to redact in a second pass.
use billion_token_router::scrub::{Policy, Redactor, Stream};
use bytes::Bytes;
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

fn relay(redactor: &Redactor, bytes: &Bytes, step: usize) -> Bytes {
    let mut stream = Stream::new(redactor.clone());
    let mut out = Vec::new();
    for at in (0..bytes.len()).step_by(step) {
        let chunk = bytes.slice(at..bytes.len().min(at + step));
        out.extend_from_slice(&stream.push(&chunk));
    }
    out.extend_from_slice(&stream.finish());
    out.into()
}

/// How many data lines there are, if all of them are JSON.
fn data_lines(bytes: &[u8]) -> Option<usize> {
    let mut count = 0;
    for line in bytes.split(|b| *b == b'\n') {
        if let Some(payload) = line.strip_prefix(b"data:")
            && payload.trim_ascii() != b"[DONE]"
        {
            serde_json::from_slice::<IgnoredAny>(payload.trim_ascii()).ok()?;
            count += 1;
        }
    }
    Some(count)
}

fn check(redactor: &Redactor, bytes: &Bytes, step: usize) {
    let once = relay(redactor, bytes, step);
    if let Some(lines) = data_lines(bytes) {
        assert_eq!(
            data_lines(&once),
            Some(lines),
            "{}\nbecame\n{}",
            String::from_utf8_lossy(bytes),
            String::from_utf8_lossy(&once)
        );
    }
    let twice = relay(redactor, &once, once.len().max(1));
    assert!(
        redactor.text(&joined(&once)).is_none() || joined(&twice) == joined(&once),
        "{}\nis redacted again to\n{}",
        String::from_utf8_lossy(&once),
        String::from_utf8_lossy(&twice)
    );
}

/// What the first choice says.
fn joined(bytes: &[u8]) -> String {
    bytes
        .split(|b| *b == b'\n')
        .filter_map(|line| serde_json::from_slice(line.strip_prefix(b"data:")?).ok())
        .filter_map(|body: serde_json::Value| {
            Some(body["choices"][0]["delta"]["content"].as_str()?.to_owned())
        })
        .collect()
}

fuzz_target!(|data: &[u8]| {
    let [first, second, rest @ ..] = data else {
        return;
    };
    let redactor = &BOTH[usize::from(first & 1)];
    let step = 1 + usize::from(*second);
    if first & 2 == 0 {
        return check(redactor, &Bytes::copy_from_slice(rest), step * 4);
    }
    // Most mutations break JSON, so half of the inputs are only the text.
    let text: Vec<char> = String::from_utf8_lossy(rest).chars().collect();
    let size = 1 + usize::from(first >> 3);
    let mut out = String::new();
    for (at, piece) in text.chunks(size).enumerate() {
        let piece: String = piece.iter().collect();
        let field = if first & 4 != 0 && at % 3 == 2 {
            "reasoning_content"
        } else {
            "content"
        };
        let event = serde_json::json!({"choices": [{"index": 0, "delta": {field: piece}}]});
        out.push_str(&format!("data: {event}\n\n"));
    }
    check(redactor, &out.into(), step * 16);
});
