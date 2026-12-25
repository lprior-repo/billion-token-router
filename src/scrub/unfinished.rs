//! Guesses whether text that has to be sent early ends in the middle of a
//! secret, and how that secret would go on.

use super::{
    MARKER, Policy, Redactor,
    patterns::{PREFIXES, WORDLIKE},
    span::{ends_inside_key, literal_across, open_key_body, open_token},
};

pub(super) const SCHEMES: [&str; 2] = ["bearer", "basic"];

/// The least of an unfinished secret that is not taken for a coincidence.
const HALF_FROM: usize = 5;
const DIGITS_FROM: usize = 4;
/// How a secret may go on, and what is left of it after a redaction.
const ENDINGS: [(&str, &str); 4] = [
    (
        "7qXm2B9vT4kR8wN3pL6sD5hFj1Zc7Yg2Qe9Ua4Wo8Ti3Mx6Kb5Vn1Rd7Hs2Jf9Pl4Cy8Gu3Ez6At5Bw1Sq7Lk2Nv9X",
        "",
    ),
    (
        "7f2c9a4e8b3d6015c7e2f9a48b3d60157f2c9a4e8b3d6015c7e2f9a48b3d6015",
        "",
    ),
    ("7qXm2B9vT4kR@h/x", "@h/x"),
    ("7qXm2B9vT4kR.com", ""),
];

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Skip {
    Nothing,
    Token,
    Literal,
    Number,
    PrivateKey,
}

/// How to tell where a value ends that is redacted before all of it is known.
#[derive(Clone, Copy, Default)]
pub(super) struct Value {
    quote: Option<u8>,
    pub(super) begun: bool,
}

impl Value {
    pub(super) fn at(text: &str, start: usize) -> Self {
        let before = text.as_bytes()[..start].last().copied();
        Self {
            quote: before.filter(|b| b"'\"`".contains(b)),
            begun: text[start..].bytes().any(|b| b.is_ascii_alphanumeric()),
        }
    }

    pub(super) fn is_over(self, next: u8) -> bool {
        self.begun
            && match self.quote {
                Some(quote) => next == quote || next == b'\\',
                None => next.is_ascii_whitespace() || b"'\"`,;\\".contains(&next),
            }
    }

    /// The length of `text` up to the end of the value, if it is in there.
    pub(super) fn len_in(self, text: &str) -> usize {
        let mut value = Self {
            begun: false,
            ..self
        };
        text.bytes()
            .position(|b| {
                value.begun |= b.is_ascii_alphanumeric();
                b != b'\\' && value.is_over(b)
            })
            .unwrap_or(text.len())
    }
}

/// Held text that is taken for the first part of a secret.
pub(super) struct Half {
    pub(super) start: usize,
    pub(super) skip: Skip,
    pub(super) value: Value,
    pub(super) literal_rests: Vec<String>,
}

/// The secret that `held` ends in the middle of. It can begin in `context`,
/// the text that was sent before.
pub(super) fn half_a_secret(redactor: &Redactor, context: &str, held: &str) -> Option<Half> {
    let sent = context.len();
    let joined = format!("{context}{held}");
    let half = |start, skip| Half {
        start,
        skip,
        value: Value::at(&joined, start),
        literal_rests: Vec::new(),
    };
    if let Some(body) = open_key_body(&joined) {
        let key = half(body, Skip::PrivateKey);
        let start = body.saturating_sub(sent);
        return (start < held.len()).then_some(Half { start, ..key });
    }
    let token = open_token(&joined, 0, &PREFIXES, &WORDLIKE)
        .or_else(|| unfinished_secret(redactor, &joined))
        .map(|start| {
            if ends_inside_key(&joined) {
                half(start, Skip::PrivateKey)
            } else {
                half(start, Skip::Token)
            }
        });
    let number = (redactor.policy == Policy::SecretsAndPii)
        .then(|| open_number(&joined))
        .flatten()
        .map(|start| half(start, Skip::Number));
    // By chance a token can end in the first characters of a literal.
    let literal = unfinished_literal(redactor, &joined).filter(|literal| {
        token
            .as_ref()
            .is_none_or(|token| literal.start <= token.start)
    });
    // All of them run to the end of the text. The first one tells where to
    // begin, and the most specific one how it goes on.
    let halves: Vec<_> = [literal, token, number]
        .into_iter()
        .flatten()
        .filter(|half| joined.len() - half.start >= HALF_FROM)
        .collect();
    let start = halves.iter().map(|half| half.start).min()?;
    let half = halves.into_iter().next()?;
    let start = start.saturating_sub(sent);
    (start < held.len()).then_some(Half { start, ..half })
}

fn unfinished_literal(redactor: &Redactor, text: &str) -> Option<Half> {
    let open: Vec<_> = redactor
        .literals()
        .filter_map(|literal| {
            let start = literal_across(text, literal, text.len())?;
            Some((start, literal.get(text.len() - start..)?))
        })
        .collect();
    let start = open.iter().map(|(start, _)| *start).min()?;
    Some(Half {
        start,
        skip: Skip::Literal,
        value: Value::default(),
        literal_rests: open
            .into_iter()
            .filter(|(at, _)| *at == start)
            .map(|(_, rest)| rest.to_owned())
            .collect(),
    })
}

/// Where a card, phone or account number starts that `text` may end inside.
fn open_number(text: &str) -> Option<usize> {
    let run = text
        .bytes()
        .rev()
        .take_while(|b| b.is_ascii_digit() || b" +-().".contains(b))
        .count();
    let from = text.len() - run;
    let first = from + text[from..].find(|c: char| c.is_ascii_digit())?;
    let digits = text[first..].bytes().filter(u8::is_ascii_digit).count();
    let before = text[..first].trim_end_matches(|c: char| c.is_ascii_uppercase());
    let country = first - before.len();
    let inside_word = before.ends_with(|c: char| c.is_alphanumeric() || c == '_');
    (digits >= DIGITS_FROM && country <= 2 && !inside_word).then_some(before.len())
}

pub(super) fn common_start(a: &str, b: &str) -> usize {
    a.chars()
        .zip(b.chars())
        .take_while(|(a, b)| a.eq_ignore_ascii_case(b))
        .map(|(a, _)| a.len_utf8())
        .sum()
}

/// Where a secret starts that `text` ends in, if the engine would redact it
/// once more of it was said.
fn unfinished_secret(redactor: &Redactor, text: &str) -> Option<usize> {
    let now = redactor.text(text);
    let now = now.as_deref().unwrap_or(text);
    ENDINGS
        .iter()
        .filter_map(|(ending, rest)| {
            let later = redactor.text(&format!("{text}{ending}"))?;
            let before = later.strip_suffix(rest)?.strip_suffix(MARKER)?;
            // An unfinished value can pass for a phone number on its own.
            let open = text
                .strip_prefix(before)
                .or_else(|| now.strip_prefix(before))?;
            let word = WORDLIKE.iter().any(|p| open.starts_with(p))
                || SCHEMES.iter().any(|s| common_start(s, open) == open.len());
            (!word && !open.contains(MARKER) && text.ends_with(open))
                .then(|| text.len() - open.len())
        })
        .min()
}
