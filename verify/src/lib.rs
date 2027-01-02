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
