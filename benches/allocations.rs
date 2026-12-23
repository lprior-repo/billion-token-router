#![forbid(unsafe_code)]

use ai_deals_core::wire::{Body, Precommit, Tail};
use divan::{AllocProfiler, black_box};

#[global_allocator]
static ALLOC: AllocProfiler = AllocProfiler::system();

fn main() {
    divan::main();
}

#[divan::bench(args = [1024, 65536, 1048576, 67108864])]
fn parse(bencher: divan::Bencher, size: usize) {
    let mut payload = br#"{"model":"auto","messages":[{"role":"user","content":""#.to_vec();
    payload.resize(size - 4, b'x');
    payload.extend_from_slice(br#""}]}"#);
    assert!(Body::parse(&payload).is_ok());
    bencher.bench(|| Body::parse(black_box(&payload)));
}

#[divan::bench(args = [1024, 65536, 1048576])]
fn retries(bencher: divan::Bencher, size: usize) {
    use ai_deals_core::{
        core::{Attempt, Dispatch},
        domain::{Gpu, Tokens},
    };
    use billion_token_router::plan::{Tuning, outbound};
    let raw = bytes::Bytes::from(format!(r#"{{"messages":["{}"]}}"#, "x".repeat(size)));
    let Ok(body) = Body::parse_shared(&raw) else {
        unreachable!("valid generated conversation")
    };
    let dispatch = Dispatch {
        attempt: Attempt::Local(Gpu::Rtx5090),
        max_tokens: Tokens::new(128),
    };
    let headers = axum::http::HeaderMap::new();
    let tuning = Tuning::default();
    bencher.bench(|| {
        for _ in 0..16 {
            black_box(outbound(&dispatch, &headers, &tuning, &body));
        }
    });
}

#[divan::bench(args = [1024, 65536, 1048576])]
fn contiguous_retries(bencher: divan::Bencher, size: usize) {
    use ai_deals_core::{
        core::{Attempt, Dispatch},
        domain::{Gpu, Tokens},
    };
    let raw = format!(r#"{{"messages":["{}"]}}"#, "x".repeat(size));
    let Ok(body) = Body::parse(raw.as_bytes()) else {
        unreachable!("valid generated conversation")
    };
    let dispatch = Dispatch {
        attempt: Attempt::Local(Gpu::Rtx5090),
        max_tokens: Tokens::new(128),
    };
    bencher.bench(|| {
        for _ in 0..16 {
            let mut out = Vec::new();
            body.render(&dispatch, &mut out);
            black_box(out);
        }
    });
}

const TOKEN: &[u8] = b"data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n";

#[divan::bench]
fn first_token() -> ai_deals_core::wire::Verdict {
    Precommit::default().push(black_box(TOKEN))
}

#[divan::bench(args = [16, 1024])]
fn stream_tail(frames: usize) {
    let mut tail = Tail::default();
    for _ in 0..frames {
        tail.push(black_box(TOKEN));
    }
    tail.push(b"data: {\"usage\":{\"completion_tokens\":16}}\n\ndata: [DONE]\n\n");
    black_box((tail.failed(), tail.completed(), tail.usage()));
}
