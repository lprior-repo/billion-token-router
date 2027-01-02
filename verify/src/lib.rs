//! Kani proofs over the shipped `src/scrub/span.rs`, compiled from its own path.

#[allow(dead_code)]
#[path = "../../src/scrub/span.rs"]
mod span;

#[allow(dead_code)]
#[path = "../../src/observation/policy.rs"]
mod policy;

#[cfg(kani)]
mod history;
#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    #[test]
    fn the_stand_in_agrees_with_the_real_memchr2() {
        for len in 0..=9u32 {
            for code in 0..3usize.pow(len) {
                let bytes: Vec<u8> = (0..len)
                    .map(|at| b"\"\\x"[code / 3usize.pow(at) % 3])
                    .collect();
                assert_eq!(
                    memchr::memchr2(b'"', b'\\', &bytes),
                    real_memchr::memchr2(b'"', b'\\', &bytes)
                );
            }
        }
    }
}

#[cfg(kani)]
#[path = "../../crates/core/src/core/admission.rs"]
mod admission;

#[cfg(kani)]
#[kani::proof]
fn context_and_reply_limits() {
    let context: u32 = kani::any();
    let requested: u32 = kani::any();
    let budget = admission::reply_budget(context, requested);
    assert_eq!(admission::CONTEXT_LIMIT, 125_952);
    assert_eq!(
        admission::remaining_context(context),
        125_952u32.saturating_sub(context)
    );
    assert_eq!(budget.is_some(), context <= 125_952);
    if let Some(reply) = budget {
        let room = 126_976 - context;
        assert_eq!(reply, requested.clamp(1, 16_384).min(room));
        assert!(context + reply + 4096 <= 131_072);
    }
    kani::cover!(context == 125_952 && budget == Some(1024));
    kani::cover!(context == 125_953 && budget.is_none());
}
