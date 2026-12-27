//! Tells source code from credentials after names like `token` and `secret`.
//!
//! `scrubber` redacts whatever follows such a name. In a prompt full of code
//! that turns `token: Token` into `token: **redacted**`, and the model then
//! writes that into the file.

use regex::bytes::Captures;
use scrubber::RegexPattern;
use std::sync::Arc;

/// The built-in patterns that are replaced by [`narrowed`].
pub(super) const REPLACED: [&str; 2] = ["SecretField", "UrlCredentials"];

/// Passwords that examples and local setups use. A compose file that connects
/// to `postgres:password@localhost` must come back as it was.
const EXAMPLES: [&[u8]; 9] = [
    b"pass",
    b"password",
    b"passwd",
    b"secret",
    b"user",
    b"root",
    b"admin",
    b"guest",
    b"test",
];

const SEPARATOR: usize = 4;
const VALUE: usize = 6;

pub(super) fn narrowed() -> [RegexPattern; 2] {
    use scrubber::patterns::{secret_field, url_credentials};
    [
        secret_field().guard(Arc::new(|hay, caps| !assigns_code(hay, caps))),
        url_credentials().guard(Arc::new(|hay, caps| !is_example(hay, caps))),
    ]
}

/// Whether the password in a URL is one of [`EXAMPLES`] or repeats the user.
fn is_example(hay: &[u8], caps: &Captures<'_>) -> bool {
    let (Some(whole), Some(password)) = (caps.get(0), caps.get(2).or(caps.get(3))) else {
        return false;
    };
    let user = &hay[whole.start()..password.start()];
    let user = user.strip_prefix(b"://").unwrap_or(user);
    let user = user.strip_suffix(b":").unwrap_or(user);
    let password = password.as_bytes();
    password == user
        || EXAMPLES
            .iter()
            .any(|word| password.eq_ignore_ascii_case(word))
}

fn assigns_code(hay: &[u8], caps: &Captures<'_>) -> bool {
    let (Some(whole), Some(separator), Some(value)) =
        (caps.get(0), caps.get(SEPARATOR), caps.get(VALUE))
    else {
        return false;
    };
    let name = hay[whole.start()..separator.start()].trim_ascii_end();
    let typed = separator.as_bytes() == b":";
    let spaced =
        typed || separator.end() < value.start() || name.len() < separator.start() - whole.start();
    let value = &hay[value.start()..];
    let is_member = hay[..whole.start()].ends_with(b".");
    typed && is_declared_type(value)
        || is_placeholder(value)
        || is_member && spaced && is_moved_variable(value)
        || is_comparison(separator.as_bytes(), value, is_password(name))
        || is_code(value, spaced, is_password(name))
}

/// Whether this is `$1` of a query, `$NAME` or `$(` of a shell or `{name}` of
/// a format string.
fn is_placeholder(value: &[u8]) -> bool {
    let quotes = value.iter().take_while(|b| b"\\\"'`".contains(b)).count();
    match &value[quotes..] {
        [b'$', b'(', ..] => true,
        [b'$', rest @ ..] => {
            let word = rest.iter().take_while(|b| is_word(**b)).count();
            let word = &rest[..word];
            !word.is_empty()
                && (word.len() <= 2 && word.iter().all(u8::is_ascii_digit)
                    || word.iter().all(|b| b.is_ascii_uppercase() || *b == b'_'))
        }
        [b'{', rest @ ..] => {
            let word = rest.iter().take_while(|b| is_word(**b)).count();
            let (word, rest) = rest.split_at(word);
            word.first().is_some_and(|b| !b.is_ascii_digit())
                && !is_opaque(word)
                && rest.starts_with(b"}")
        }
        _ => false,
    }
}

/// Whether this is the `input;` of `self.password = input;`.
fn is_moved_variable(value: &[u8]) -> bool {
    let word = value.iter().take_while(|b| is_word(**b)).count();
    let (word, rest) = value.split_at(word);
    rest.starts_with(b";") && !word.is_empty() && !word.iter().any(u8::is_ascii_digit)
}

/// Whether this is `== 0`, or `== other` for anything but a password.
fn is_comparison(separator: &[u8], value: &[u8], password: bool) -> bool {
    let Some(value) = value.strip_prefix(b"=").filter(|_| separator == b"=") else {
        return false;
    };
    let value = value.trim_ascii_start();
    let word = value.iter().take_while(|b| is_word(**b)).count();
    let word = &value[..word];
    let number = (1..=5).contains(&word.len()) && word.iter().all(u8::is_ascii_digit);
    number || !password && !word.is_empty() && !is_opaque(word)
}

/// Whether this is `Type = ...`, or a type of a C interface before a comma.
fn is_declared_type(value: &[u8]) -> bool {
    let word = value.iter().take_while(|b| is_word(**b)).count();
    let (word, rest) = value.split_at(word);
    let capitals = word.len() >= 4 && word.iter().all(|b| b.is_ascii_uppercase() || *b == b'_');
    let primitive = [
        b"u8".as_slice(),
        b"u16",
        b"u32",
        b"u64",
        b"s32",
        b"s64",
        b"i32",
        b"i64",
        b"usize",
        b"bool",
        b"int",
    ]
    .contains(&word.strip_prefix(b"__").unwrap_or(word));
    !word.is_empty()
        && (rest.trim_ascii_start().starts_with(b"=")
            || (capitals || primitive) && matches!(rest.first(), Some(b',' | b';' | b')')))
}

fn is_password(name: &[u8]) -> bool {
    ["passw", "passp", "passc", "pwd"].iter().any(|word| {
        name.len() >= word.len() && name[..word.len()].eq_ignore_ascii_case(word.as_bytes())
    })
}

/// Whether the text after `name:` or `name =` is a type, a path, a call or a
/// small number. `spaced` means that white space stands beside the separator,
/// as it does in code. A password can be an ordinary word, so only
/// unmistakable syntax counts after one.
fn is_code(value: &[u8], spaced: bool, password: bool) -> bool {
    let value = value
        .iter()
        .position(|b| !matches!(b, b'&' | b'*'))
        .map_or(&value[..0], |at| &value[at..]);
    let word = value.iter().take_while(|b| is_word(**b)).count();
    let (word, rest) = value.split_at(word);
    if matches!(word, b"mut" | b"const" | b"dyn") && rest.starts_with(b" ") {
        return true;
    }
    if word.is_empty() {
        return is_lifetime(rest)
            || [b"::".as_slice(), b"{:", b"{}", b"${", b"?}"]
                .iter()
                .any(|start| rest.starts_with(start))
            || spaced && matches!(rest.first(), Some(b'[' | b'(' | b'<' | b'{'));
    }
    if (is_syntax(rest) || !password && is_field(rest)) && !word[0].is_ascii_digit() {
        return true;
    }
    let ends = rest
        .first()
        .is_none_or(|b| b.is_ascii_whitespace() || b",;)]}>=?|".contains(b));
    spaced && ends && (is_small_number(word, rest) || !password && !is_opaque(word))
}

/// Whether this is a constant such as `277,` or `0xC00002DF;` or `9u32;`.
fn is_small_number(word: &[u8], rest: &[u8]) -> bool {
    let digits = word.iter().take_while(|b| b.is_ascii_digit()).count();
    let (digits, suffix) = word.split_at(digits);
    let known =
        matches!(
            suffix,
            b"" | b"u8" | b"u16" | b"u32" | b"u64" | b"i32" | b"i64"
        ) || digits == b"0" && matches!(suffix.first(), Some(b'x' | b'X')) && word.len() <= 10;
    (1..=5).contains(&digits.len()) && known && matches!(rest.first(), Some(b',' | b';'))
}

fn is_lifetime(value: &[u8]) -> bool {
    value.strip_prefix(b"'").is_some_and(|name| {
        let len = name.iter().take_while(|b| is_word(**b)).count();
        len > 0 && name.get(len) == Some(&b' ')
    })
}

/// Whether what follows a word makes it a path, a call, a macro or a generic.
fn is_syntax(rest: &[u8]) -> bool {
    match rest {
        [b':', b':', ..] | [b'-', b'>', ..] | [b'(' | b'<' | b'[', ..] => true,
        [b'!', b'(' | b'[' | b'{', ..] => true,
        [b'?', b'.', after @ ..] | [b'.', after @ ..] => {
            let member = after.iter().take_while(|b| is_word(**b)).count();
            let (member, rest) = after.split_at(member);
            !member.is_empty()
                && !member.iter().any(u8::is_ascii_digit)
                && (is_syntax(rest)
                    || rest
                        .first()
                        .is_none_or(|b| b.is_ascii_whitespace() || b",;)]}?".contains(b)))
        }
        _ => false,
    }
}

/// Whether this is a field with a number in its name, such as `.colon2_token,`.
fn is_field(rest: &[u8]) -> bool {
    rest.strip_prefix(b".").is_some_and(|after| {
        let member = after.iter().take_while(|b| is_word(**b)).count();
        let (member, rest) = after.split_at(member);
        member.contains(&b'_')
            && !member[0].is_ascii_digit()
            && !is_opaque(member)
            && matches!(rest.first(), Some(b',' | b';' | b')'))
    })
}

/// Whether a word looks generated rather than chosen as an identifier.
fn is_opaque(word: &[u8]) -> bool {
    let digits = word.iter().filter(|b| b.is_ascii_digit()).count();
    let switches = word
        .windows(2)
        .filter(|pair| pair[0].is_ascii_digit() != pair[1].is_ascii_digit())
        .count();
    let separated = word.contains(&b'_');
    match word.len() {
        0..6 => false,
        6..16 => digits == word.len() || digits >= 2 && switches >= 3 && !separated,
        _ => digits >= 2 && (switches >= 3 || !separated),
    }
}

fn is_word(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}
