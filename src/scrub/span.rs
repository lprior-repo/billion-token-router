//! Pure offset arithmetic shared by the buffered and streaming scrubbers.
//! Nothing here depends on the rest of the router, so the proofs in `verify/`
//! compile this same file.

use std::ops::Range;

pub(super) type Edit = (Range<usize>, String);

pub(super) const KEY_BEGIN: &str = "-----BEGIN ";
pub(super) const KEY_END: &str = "-----END ";

pub(super) fn floor(text: &str, at: usize) -> usize {
    (0..=at)
        .rev()
        .find(|at| text.is_char_boundary(*at))
        .unwrap_or(0)
}

pub(super) fn whole_chars(bytes: &[u8]) -> usize {
    match std::str::from_utf8(bytes) {
        Err(e) if e.error_len().is_none() => e.valid_up_to(),
        _ => bytes.len(),
    }
}

pub(super) fn word_start(text: &str) -> usize {
    text.char_indices()
        .rev()
        .find(|(_, c)| c.is_whitespace() || !c.is_ascii())
        .map_or(0, |(at, c)| at + c.len_utf8())
}

/// Whether a token can start at `at`: not inside a word, but right after an
/// escape such as `\n`, which JSON inside a string leaves in the text.
fn opens_word(text: &[u8], at: usize) -> bool {
    match text[..at] {
        [.., b'\\', b'n' | b'r' | b't'] | [] => true,
        [.., before] => !before.is_ascii_alphanumeric(),
    }
}

/// Whether `word` holds one of `prefixes`, or ends in the first part of one.
pub(super) fn may_start_token(word: &str, prefixes: &[&str]) -> bool {
    let word = word.as_bytes();
    (0..word.len())
        .filter(|at| opens_word(word, *at))
        .any(|at| {
            let rest = &word[at..];
            prefixes.iter().any(|prefix| {
                let len = rest.len().min(prefix.len());
                rest[..len] == prefix.as_bytes()[..len]
            })
        })
}

pub(super) fn literal_across(held: &str, literal: &str, end: usize) -> Option<usize> {
    (end.saturating_sub(literal.len().saturating_sub(1))..end).find(|at| {
        let rest = &held.as_bytes()[*at..];
        let len = rest.len().min(literal.len());
        held.is_char_boundary(*at) && rest[..len].eq_ignore_ascii_case(&literal.as_bytes()[..len])
    })
}

pub(super) fn number_groups_start(text: &str, mut end: usize) -> usize {
    loop {
        let before = text[..end].trim_end_matches(' ');
        let start = word_start(before);
        let group = &before[start..];
        if group.is_empty()
            || !group
                .bytes()
                .all(|b| b.is_ascii_digit() || b.is_ascii_uppercase() || b"+-().".contains(&b))
        {
            return end;
        }
        end = start;
    }
}

pub(super) fn changed(before: &str, after: &str) -> (usize, usize) {
    let common = |a: &mut dyn Iterator<Item = char>, b: &mut dyn Iterator<Item = char>| {
        a.zip(b)
            .take_while(|(a, b)| a == b)
            .map(|(c, _)| c.len_utf8())
            .sum::<usize>()
    };
    let prefix = common(&mut before.chars(), &mut after.chars());
    let suffix = common(
        &mut before[prefix..].chars().rev(),
        &mut after[prefix..].chars().rev(),
    );
    (prefix, suffix)
}

pub(super) fn ends_inside_key(text: &str) -> bool {
    text.rfind(KEY_BEGIN).is_some_and(|begin| {
        let block = &text[begin..];
        block.contains("PRIVATE KEY") && !block.contains(KEY_END)
    })
}

pub(super) fn is_token_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || b"_-+/=.~%".contains(&byte)
}

pub(super) fn splice(raw: &[u8], mut edits: Vec<Edit>, out: &mut Vec<u8>) {
    edits.sort_unstable_by_key(|(at, _)| at.start);
    let mut done = 0;
    for (at, text) in edits {
        out.extend_from_slice(&raw[done..at.start]);
        out.extend_from_slice(text.as_bytes());
        done = at.end;
    }
    out.extend_from_slice(&raw[done..]);
}

pub(super) fn string_end(bytes: &[u8], mut at: usize) -> usize {
    while let Some(next) = memchr::memchr2(b'"', b'\\', &bytes[at..]) {
        at += next + 1;
        if bytes[at - 1] == b'"' {
            return at;
        }
        at += 1;
    }
    bytes.len()
}
