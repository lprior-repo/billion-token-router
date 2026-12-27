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
pub(super) fn opens_word(text: &[u8], at: usize) -> bool {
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

/// Where a token starts that runs to the end of `text`, not before `from`.
/// A prefix that is in `wordlike` counts only if the rest looks random.
pub(super) fn open_token(
    text: &str,
    from: usize,
    prefixes: &[&str],
    wordlike: &[&str],
) -> Option<usize> {
    let bytes = text.as_bytes();
    let run = bytes
        .iter()
        .rev()
        .take_while(|b| is_token_byte(**b))
        .count();
    (from.max(bytes.len() - run)..bytes.len())
        .filter(|at| opens_word(bytes, *at) && !follows_token_byte(bytes, *at))
        .find(|at| {
            prefixes.iter().any(|prefix| {
                bytes[*at..]
                    .strip_prefix(prefix.as_bytes())
                    .is_some_and(|body| {
                        !body.is_empty() && (!wordlike.contains(prefix) || looks_random(body))
                    })
            })
        })
}

pub(super) fn open_prefix(text: &str, prefixes: &[&str]) -> Option<usize> {
    let bytes = text.as_bytes();
    let longest = prefixes.iter().map(|prefix| prefix.len()).max()?;
    (bytes.len().saturating_sub(longest)..bytes.len())
        .filter(|at| opens_word(bytes, *at))
        .find(|at| {
            prefixes
                .iter()
                .any(|prefix| prefix.as_bytes().starts_with(&bytes[*at..]))
        })
}

fn follows_token_byte(text: &[u8], at: usize) -> bool {
    text[..at]
        .last()
        .is_some_and(|b| is_token_byte(*b) && !b.is_ascii_alphabetic() && *b != b'=')
}

fn looks_random(body: &[u8]) -> bool {
    body.iter().any(u8::is_ascii_digit)
        || body.iter().any(u8::is_ascii_uppercase) && body.iter().any(u8::is_ascii_lowercase)
}

pub(super) fn literal_across(held: &str, literal: &str, end: usize) -> Option<usize> {
    (end.saturating_sub(literal.len().saturating_sub(1))..end).find(|at| {
        let rest = &held.as_bytes()[*at..];
        let len = rest.len().min(literal.len());
        held.is_char_boundary(*at) && rest[..len].eq_ignore_ascii_case(&literal.as_bytes()[..len])
    })
}

pub(super) fn separates_digits(c: char) -> bool {
    c.is_whitespace() || matches!(c, '-' | '.' | '\u{2010}'..='\u{2013}' | '\u{2212}')
}

pub(super) fn is_number_char(c: char) -> bool {
    c.is_ascii_digit() || separates_digits(c) || matches!(c, '+' | '(' | ')')
}

const EXTENSIONS: [&str; 5] = ["extension", "extn", "ext", "x", "#"];

fn ends_in_phone(text: &str) -> bool {
    text.ends_with(|c: char| c.is_ascii_digit())
        && text
            .chars()
            .rev()
            .take_while(|c| is_number_char(*c))
            .filter(char::is_ascii_digit)
            .nth(8)
            .is_some()
}

pub(super) fn before_extension(text: &str) -> Option<usize> {
    let named = text.trim_end_matches(|c: char| c.is_whitespace() || matches!(c, '.' | ':' | '='));
    if named.ends_with(|c: char| c.is_ascii_digit()) {
        return None;
    }
    let bare = EXTENSIONS
        .iter()
        .find_map(|name| {
            let at = named.len().checked_sub(name.len())?;
            named.get(at..)?.eq_ignore_ascii_case(name).then_some(at)
        })
        .map_or(text, |at| &text[..at]);
    let phone = bare.trim_end_matches(|c: char| c.is_whitespace() || matches!(c, ',' | ';'));
    (phone.len() < text.len() && ends_in_phone(phone)).then_some(phone.len())
}

pub(super) fn number_groups_start(text: &str, mut end: usize) -> usize {
    loop {
        if let Some(phone) = before_extension(&text[..end]) {
            end = phone;
            continue;
        }
        let before =
            text[..end].trim_end_matches(|c: char| separates_digits(c) && !matches!(c, '-' | '.'));
        let start = word_start(before);
        let numeric = before.as_bytes()[start..]
            .iter()
            .rev()
            .take_while(|b| {
                b.is_ascii_digit()
                    || b.is_ascii_uppercase()
                    || matches!(b, b'+' | b'-' | b'(' | b')' | b'.' | b'/')
            })
            .count();
        let from = before.len() - numeric;
        let inside_word = before.as_bytes()[start..from]
            .last()
            .is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_');
        if numeric == 0 {
            return end;
        }
        end = from;
        if from == start || before_extension(&text[..from]).is_some() {
            continue;
        }
        if !inside_word {
            return end;
        }
        end = start;
        if !text[start..].starts_with(|c: char| c.is_ascii_digit() || c == '(' || c == '+') {
            return end;
        }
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

/// Where the body of a private key starts that `text` ends inside of, if what
/// is there of it looks like one.
pub(super) fn open_key_body(text: &str) -> Option<usize> {
    if !ends_inside_key(text) {
        return None;
    }
    let label = text.rfind(KEY_BEGIN)? + KEY_BEGIN.len();
    let start = label + text[label..].find("-----")? + "-----".len();
    let body = &text[start..];
    let is_key = body.bytes().any(|b| b.is_ascii_alphanumeric())
        && body
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"+/=\\\r\n".contains(&b));
    is_key.then_some(start)
}

/// Where the first end line of a private key in `text` is over.
pub(super) fn key_end(text: &str) -> Option<usize> {
    let label = text.find(KEY_END)? + KEY_END.len();
    let close = text[label..].find("-----")?;
    Some(label + close + "-----".len())
}

/// The last characters of `text`, at most `len` bytes and a character.
pub(super) fn tail(text: &str, len: usize) -> &str {
    &text[floor(text, text.len().saturating_sub(len))..]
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
        at = bytes.len().min(at + 1);
    }
    bytes.len()
}
