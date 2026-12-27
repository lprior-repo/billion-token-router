#![forbid(unsafe_code)]

use billion_token_router::scrub::{Policy, Redactor, Stream};
use bytes::Bytes;
use divan::{Bencher, black_box, counter::BytesCount};
use std::sync::LazyLock;

static REDACTOR: LazyLock<Redactor> = LazyLock::new(|| {
    let vars = [(
        "APP_PASSWORD".to_owned(),
        "correct horse battery".to_owned(),
    )];
    match Redactor::new(Policy::Secrets, vars) {
        Ok(redactor) => redactor,
        Err(e) => unreachable!("the built-in patterns compile: {e}"),
    }
});

static PERSONAL: LazyLock<Redactor> =
    LazyLock::new(|| match Redactor::new(Policy::SecretsAndPii, []) {
        Ok(redactor) => redactor,
        Err(e) => unreachable!("the built-in patterns compile: {e}"),
    });

const PROSE: &str = "The quick brown fox reads src/main.rs, then writes a test for it.\n";
const KEY: &str = "ghp_aB3dE5fG7hJ9kL2mN4pQ6rS8tU1vW3xY5zA7";
const EVENTS: usize = 1_000;

fn main() {
    // The patterns compile on first use, which is not part of any result.
    let _ = REDACTOR.text(PROSE);
    let _ = PERSONAL.text(PROSE);
    divan::main();
}

/// A conversation of about `size` bytes with a key in every `every`th message.
fn body(size: usize, every: Option<usize>) -> String {
    let mut messages = Vec::new();
    let mut length = 0;
    while length < size {
        let mut text = PROSE.repeat(10.min(size / PROSE.len()));
        if every.is_some_and(|every| messages.len() % every == 0) {
            text.push_str(KEY);
        }
        length += text.len() + 30;
        messages.push(serde_json::json!({"role": "user", "content": text}));
    }
    serde_json::json!({"model": "auto", "messages": messages}).to_string()
}

fn scan(bencher: Bencher, body: &str, redacted: bool) {
    assert_eq!(REDACTOR.bytes(body.as_bytes()).is_some(), redacted);
    bencher
        .counter(BytesCount::of_str(body))
        .bench(|| REDACTOR.bytes(black_box(body.as_bytes())));
}

#[divan::bench(args = [1024, 65536, 1048576])]
fn clean_body(bencher: Bencher, size: usize) {
    scan(bencher, &body(size, None), false);
}

#[divan::bench(args = [1024, 65536, 1048576])]
fn redacted_body(bencher: Bencher, size: usize) {
    scan(bencher, &body(size, Some(10)), true);
}

#[divan::bench]
fn image_4_mb(bencher: Bencher) {
    let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let image: String = (0..4 * 1024 * 1024)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            char::from(alphabet[(state % 64) as usize])
        })
        .collect();
    let url = format!("data:image/png;base64,{image}");
    let body = serde_json::json!({"messages": [{"content": [{"image_url": {"url": url}}]}]});
    let body = body.to_string();
    bencher
        .counter(BytesCount::of_str(&body))
        .bench(|| REDACTOR.bytes(black_box(body.as_bytes())));
}

fn relay(bencher: Bencher, words: &[&str]) {
    relay_with(&REDACTOR, bencher, words);
}

fn relay_with(redactor: &Redactor, bencher: Bencher, words: &[&str]) {
    let events: Vec<Bytes> = words
        .iter()
        .cycle()
        .take(EVENTS)
        .map(|word| {
            let choice =
                serde_json::json!({"index": 0, "delta": {"content": word}, "finish_reason": null});
            let body = serde_json::json!({"id": "c1", "model": "m", "choices": [choice]});
            Bytes::from(format!("data: {body}\n\n"))
        })
        .collect();
    bencher
        .counter(divan::counter::ItemsCount::new(EVENTS))
        .bench(|| {
            let mut stream = Stream::new(redactor.clone());
            for event in &events {
                black_box(stream.push(black_box(event)));
            }
            stream.finish()
        });
}

/// 1,000 events, so a result in milliseconds is microseconds for each event.
#[divan::bench]
fn stream_1000_events_prose(bencher: Bencher) {
    relay(
        bencher,
        &[
            "The",
            " quick",
            " brown",
            " fox",
            " reads",
            " documentation",
            ",",
            " then",
            " writes",
            " tests",
            ".",
        ],
    );
}

/// Base64 or minified code: no space ever releases the text.
#[divan::bench]
fn stream_1000_events_unbroken(bencher: Bencher) {
    relay(bencher, &["QUJD", "RUZH", "SUpL"]);
}

#[divan::bench]
fn stream_1000_events_personal_prose(bencher: Bencher) {
    relay_with(
        &PERSONAL,
        bencher,
        &["The", " quick", " brown", " fox", " reads", " tests", "."],
    );
}

#[divan::bench]
fn stream_1000_events_personal_numbers(bencher: Bencher) {
    relay_with(&PERSONAL, bencher, &[" 12", " 7", " 2048", " 31", " 5"]);
}
