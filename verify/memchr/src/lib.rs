//! Stands in for the real `memchr`, whose vector code CBMC cannot follow.
//! A test in the parent crate checks that the two agree.

pub fn memchr2(a: u8, b: u8, bytes: &[u8]) -> Option<usize> {
    let mut at = 0;
    while at < bytes.len() {
        if bytes[at] == a || bytes[at] == b {
            return Some(at);
        }
        at += 1;
    }
    None
}
