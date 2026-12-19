#![no_main]
use ai_deals_core::wire::{Precommit, Tail, Verdict, classify, usage};
use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;

#[derive(Debug, Arbitrary)]
struct StreamInput {
    bytes: Vec<u8>,
    splits: Vec<u16>,
}

fn chunks<'a>(bytes: &'a [u8], splits: &[u16]) -> Vec<&'a [u8]> {
    let mut points: Vec<usize> = splits
        .iter()
        .map(|s| (*s as usize) % (bytes.len() + 1))
        .collect();
    points.sort_unstable();
    points.dedup();
    let mut out = Vec::with_capacity(points.len() + 1);
    let mut prev = 0;
    for &p in &points {
        out.push(&bytes[prev..p]);
        prev = p;
    }
    out.push(&bytes[prev..]);
    out
}

fuzz_target!(|data: &[u8]| {
    let mut unstructured = arbitrary::Unstructured::new(data);
    let Ok(input) = StreamInput::arbitrary(&mut unstructured) else {
        return;
    };
    let bytes = &input.bytes;
    let parts = chunks(
        bytes,
        &input.splits.iter().take(64).copied().collect::<Vec<_>>(),
    );

    let mut pre_whole = Precommit::default();
    let whole = pre_whole.push(bytes);

    let mut pre_chunked = Precommit::default();
    let mut chunked = Verdict::Pending;
    for part in &parts {
        let v = pre_chunked.push(part);
        if v != Verdict::Pending {
            chunked = v;
            break;
        }
    }
    assert_eq!(whole, chunked, "precommit verdict is split-dependent");
    assert!(pre_chunked.into_bytes().len() <= bytes.len());

    for line in bytes.split(|b| *b == b'\n') {
        let _ = classify(line);
    }
    let _ = usage(bytes);

    let mut tail_whole = Tail::default();
    tail_whole.push(bytes);
    let mut tail_chunked = Tail::default();
    for part in &parts {
        tail_chunked.push(part);
    }
    assert_eq!(
        tail_whole.usage(),
        tail_chunked.usage(),
        "tail usage is split-dependent"
    );
});
