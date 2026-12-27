use crate::span::{
    before_extension, changed, floor, literal_across, number_groups_start, open_token, splice, string_end,
    whole_chars, word_start,
};

/// Any valid UTF-8 text of at most `buffer.len()` bytes.
fn any_text(buffer: &[u8]) -> &str {
    let len: usize = kani::any_where(|len| *len <= buffer.len());
    let text = std::str::from_utf8(&buffer[..len]);
    kani::assume(text.is_ok());
    text.unwrap()
}

#[kani::proof]
#[kani::unwind(7)]
fn floor_is_the_last_boundary_in_range() {
    let buffer: [u8; 5] = kani::any();
    let text = any_text(&buffer);
    let at: usize = kani::any_where(|at| *at <= 6);
    let found = floor(text, at);
    assert!(found <= at && found <= text.len());
    assert!(text.is_char_boundary(found));
    let other: usize = kani::any();
    if found < other && other <= at {
        assert!(!text.is_char_boundary(other));
    }
    kani::cover!(
        found + 3 == at && at < text.len(),
        "inside a four byte char"
    );
    kani::cover!(at > text.len(), "past the end");
}

#[kani::proof]
#[kani::unwind(7)]
fn word_start_is_a_boundary_in_range() {
    let buffer: [u8; 5] = kani::any();
    let text = any_text(&buffer);
    let start = word_start(text);
    assert!(start <= text.len());
    assert!(text.is_char_boundary(start));
    let at: usize = kani::any();
    if start <= at && at < text.len() {
        assert!(text.as_bytes()[at].is_ascii() && text.as_bytes()[at] != b' ');
    }
    kani::cover!(start == 4 && text.len() == 5, "after a four byte char");
    kani::cover!(start == 0 && text.len() == 5, "one long word");
}

#[kani::proof]
#[kani::unwind(7)]
fn whole_chars_splits_only_an_unfinished_char() {
    let buffer: [u8; 5] = kani::any();
    let len: usize = kani::any_where(|len| *len <= 5);
    let bytes = &buffer[..len];
    let whole = whole_chars(bytes);
    assert!(whole <= len && len - whole <= 3);
    if whole < len {
        assert!(std::str::from_utf8(&bytes[..whole]).is_ok());
    }
    kani::cover!(whole + 3 == len, "three bytes of a four byte char");
    kani::cover!(
        whole == len && std::str::from_utf8(bytes).is_err(),
        "bad bytes"
    );
}

#[kani::proof]
#[kani::unwind(7)]
fn literal_across_finds_a_boundary_before_end() {
    let (held, literal): ([u8; 4], [u8; 3]) = (kani::any(), kani::any());
    let (held, literal) = (any_text(&held), any_text(&literal));
    let end: usize = kani::any_where(|end| *end <= held.len());
    let found = literal_across(held, literal, end);
    if let Some(at) = found {
        assert!(at < end && held.is_char_boundary(at));
        assert!(at + literal.len() > end);
    }
    assert!(!literal.is_empty() || found.is_none());
    kani::cover!(literal.is_empty(), "empty literal");
    kani::cover!(found == Some(1) && literal.len() == 3, "a match across end");
}

#[kani::proof]
#[kani::unwind(6)]
fn changed_keeps_prefix_and_suffix_apart() {
    let (before, after): ([u8; 4], [u8; 4]) = (kani::any(), kani::any());
    let (before, after) = (any_text(&before), any_text(&after));
    let (prefix, suffix) = changed(before, after);
    assert!(prefix + suffix <= before.len() && prefix + suffix <= after.len());
    assert!(before.is_char_boundary(prefix) && after.is_char_boundary(prefix));
    assert!(before.is_char_boundary(before.len() - suffix));
    assert!(after.is_char_boundary(after.len() - suffix));
    let at: usize = kani::any();
    if at < prefix {
        assert!(before.as_bytes()[at] == after.as_bytes()[at]);
    }
    if at < suffix {
        let (b, a) = (before.len() - 1 - at, after.len() - 1 - at);
        assert!(before.as_bytes()[b] == after.as_bytes()[a]);
    }
    kani::cover!(prefix == 1 && suffix == 2 && before.len() == 4, "both ends");
    kani::cover!(before == after && before.len() == 4, "no change");
}

fn any_phone(_: &str) -> bool {
    kani::any()
}

fn any_extension(text: &str) -> Option<usize> {
    let at: usize = kani::any();
    (kani::any() && at < text.len() && text.is_char_boundary(at)).then_some(at)
}

#[kani::proof]
#[kani::unwind(8)]
#[kani::stub(crate::span::ends_in_phone, any_phone)]
fn before_extension_is_a_boundary_before_the_end() {
    let buffer: [u8; 3] = kani::any();
    let text = any_text(&buffer);
    let found = before_extension(text);
    if let Some(at) = found {
        assert!(at < text.len() && text.is_char_boundary(at));
    }
    kani::cover!(found == Some(1) && text.as_bytes()[1] == b'x', "a mark");
    kani::cover!(found == Some(0) && text == "ext", "a word");
}

#[kani::proof]
#[kani::unwind(5)]
#[kani::stub(crate::span::before_extension, any_extension)]
fn number_groups_start_is_a_boundary_before_end() {
    let buffer: [u8; 3] = kani::any();
    let text = any_text(&buffer);
    let end: usize = kani::any_where(|end| *end <= text.len());
    kani::assume(text.is_char_boundary(end));
    let start = number_groups_start(text, end);
    assert!(start <= end && text.is_char_boundary(start));
    kani::cover!(
        start == 0 && end == 3 && text.as_bytes()[1] == b' ',
        "two groups"
    );
}

/// The caller passes the inside of a valid JSON string, so an unescaped quote
/// follows. Within that contract the end is just after the first such quote.
#[kani::proof]
#[kani::unwind(7)]
fn string_end_stops_after_the_closing_quote() {
    let buffer: [u8; 5] = kani::any();
    let len: usize = kani::any_where(|len| *len <= 5);
    let from: usize = kani::any_where(|from| *from <= len);
    let bytes = &buffer[..len];
    let (mut at, mut close) = (from, None);
    while at < len && close.is_none() {
        match bytes[at] {
            b'"' => close = Some(at + 1),
            b'\\' => at += 2,
            _ => at += 1,
        }
    }
    kani::assume(close.is_some());
    assert!(Some(string_end(bytes, from)) == close);
    kani::cover!(
        close == Some(5) && bytes[3] == b'\\' && from == 0,
        "escape before the end"
    );
}

/// The first version stepped past the slice on a trailing backslash.
#[kani::proof]
#[kani::unwind(6)]
fn string_end_on_any_bytes_stays_in_range() {
    let bytes: [u8; 4] = kani::any();
    let from: usize = kani::any_where(|from| *from <= 4);
    let end = string_end(&bytes, from);
    assert!(from <= end && end <= 4);
    kani::cover!(bytes[3] == b'\\' && end == 4, "a trailing backslash");
}

/// The caller cuts the text there, so it has to be a boundary.
#[kani::proof]
#[kani::unwind(10)]
fn open_token_starts_at_a_boundary_with_a_prefix() {
    let buffer: [u8; 4] = kani::any();
    let text = any_text(&buffer);
    let from: usize = kani::any_where(|from| *from <= text.len());
    let found = open_token(text, from, &["k-", "s"], &["s"]);
    if let Some(at) = found {
        assert!(from <= at && at < text.len() && text.is_char_boundary(at));
        assert!(text.as_bytes()[at] == b'k' || text.as_bytes()[at] == b's');
    }
    kani::cover!(found == Some(2) && text.len() == 4, "after other text");
}

#[kani::proof]
#[kani::unwind(6)]
fn splice_keeps_every_byte_outside_the_edits() {
    let buffer: [u8; 5] = kani::any();
    let len: usize = kani::any_where(|len| *len <= 5);
    let raw = &buffer[..len];
    let (a, b, c, d): (usize, usize, usize, usize) = kani::any();
    kani::assume(a < b && b <= c && c < d && d <= len);
    let text = |byte: u8| {
        if kani::any() {
            String::new()
        } else {
            String::from(char::from(byte))
        }
    };
    let (first, second) = (text(b'x'), text(b'y'));
    let (x, y) = (first.len(), second.len());
    let edits = if kani::any() {
        vec![(a..b, first), (c..d, second)]
    } else {
        vec![(c..d, second), (a..b, first)]
    };
    let mut out = Vec::new();
    splice(raw, edits, &mut out);
    assert!(out.len() == a + x + (c - b) + y + (len - d));
    let at: usize = kani::any();
    if at < a {
        assert!(out[at] == raw[at]);
    }
    if b <= at && at < c {
        assert!(out[a + x + at - b] == raw[at]);
    }
    if d <= at && at < len {
        assert!(out[a + x + c - b + y + at - d] == raw[at]);
    }
    if x == 1 {
        assert!(out[a] == b'x');
    }
    if y == 1 {
        assert!(out[a + x + c - b] == b'y');
    }
    kani::cover!(b < c && d < len && a > 0, "bytes kept on every side");
    kani::cover!(b == c, "edits that touch");
}
