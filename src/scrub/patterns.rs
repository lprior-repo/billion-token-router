//! Credential formats that the `scrubber` crate does not know, and the
//! prefixes that tell the streaming scrubber to hold a word back early.

use super::span::opens_word;
use regex::bytes::Captures;
use scrubber::RegexPattern;
use std::sync::Arc;

/// Tokens recognized by a fixed, case-sensitive prefix. The expression starts
/// with literals only, so the regex engine can skip clean text quickly. What
/// stands before the token is checked by the guard instead.
const TOKENS: &str = concat!(
    "(?-i)(?:",
    "gsk_[A-Za-z0-9]{20,}",
    "|xai-[A-Za-z0-9_-]{20,}",
    "|pplx-[A-Za-z0-9]{32,}",
    "|nvapi-[A-Za-z0-9_-]{40,}",
    "|r8_[A-Za-z0-9]{30,}",
    "|do[opr]_v1_[a-f0-9]{64}",
    "|dckr_(?:pat|oat)_[A-Za-z0-9_-]{20,}",
    r"|SG\.[A-Za-z0-9_-]{16,}\.[A-Za-z0-9_-]{16,}",
    "|shp(?:at|ca|pa|ss)_[a-fA-F0-9]{32}",
    "|lin_api_[A-Za-z0-9]{32,}",
    "|fig[dr]_[A-Za-z0-9_-]{30,}",
    "|ntn_[A-Za-z0-9]{40,}",
    "|sntry[su]_[A-Za-z0-9+/=_-]{40,}",
    "|sbp_[a-f0-9]{40}",
    "|sb_secret_[A-Za-z0-9_-]{20,}",
    "|AGE-SECRET-KEY-1[0-9A-Z]{58}",
    "|AT(?:ATT|CTT|BBT)3x[A-Za-z0-9_=-]{40,}",
    "|dapi[a-f0-9]{32}",
    "|1//0[A-Za-z0-9_-]{40,}",
    "|GOOG1E[A-Z2-7]{50,}",
    "|gl(?:pat|oas|dt|rt|rtr|cbt|ptt|ft|imt|agent|wt|soat|ffct)-",
    r"[0-9A-Za-z_-]{20,}(?:(?:\.[0-9a-z]{2})?\.[0-9a-z]{9})?",
    "|GR1348941[0-9A-Za-z_-]{20,}",
    "|unsd_(?:live|oat|ort)_[A-Za-z0-9_-]{20,}",
    "|aa_[A-Za-z0-9+/=_.-]{20,}",
    ")",
);

/// `sk-` keys of other providers, such as `sk-or-v1-`. The guard tells them
/// from names like `sk-learn-pipeline-2024`.
const SK: &str = "(?-i)sk-[A-Za-z0-9][A-Za-z0-9_-]{19,}";

/// Secrets recognized by the parameter or URL they are in.
const SIGNED: &str = concat!(
    "(?-i)(?:",
    "(?:AccountKey|SharedAccessKey)=",
    "|[?&;]sig=",
    "|X-(?:Amz|Goog)-(?:Signature|Security-Token)=",
    "|hooks\\.slack\\.com/services/T[A-Z0-9]+/B[A-Z0-9]+/",
    "|discord(?:app)?\\.com/api/webhooks/[^/\\s]{1,40}/",
    ")([A-Za-z0-9%+/=_.-]{20,})",
);

/// The secret half of a Telegram bot token. The guard wants the bot's number
/// in front of it.
const TELEGRAM: &str = "(?-i):AA[A-Za-z0-9_-]{33}";

/// A constant with a type between its name and its value, as in
/// `const API_KEY: &str = "..."`, or one that a name is compared with. Without
/// digits it more likely names a header or a keyword.
///
/// `key` is in a pattern of its own, since a common word in an alternation
/// stops the regex engine from skipping clean text quickly.
const TYPED: &str = concat!(
    r"(?:token|secret|passw(?:or)?d|passphrase)",
    r#"\s*(?::\s*&?(?:'static\s+)?str(?:ing)?\s*=|[!=]==?)\s*["'`]([^\s"'`]{8,})["'`]"#,
);

/// The [`TYPED`] names that end in `key`, told from `monkey` by the guard.
const TYPED_KEY: &str = concat!(
    "key",
    r#"\s*(?::\s*&?(?:'static\s+)?str(?:ing)?\s*=|[!=]==?)\s*["'`]([^\s"'`]{8,})["'`]"#,
);

// What follows one of the `TYPED` names: a type, a comparison, a value.
// The same tail is written out in `TYPED` and `TYPED_KEY`, since
// `concat!` takes literals only.

/// Built-in patterns that [`TOKENS`] covers in one pass with the others. On its
/// own this one took a seventh of the time of a whole scan.
pub(super) const REPLACED: &str = "GitlabToken";

pub(super) fn extra() -> [RegexPattern; 6] {
    [
        RegexPattern::new("ProviderToken", TOKENS)
            .guard(Arc::new(|hay, caps| {
                caps.get(0).is_some_and(|m| starts_a_word(hay, m.start()))
            }))
            .testable("gsk_EXAMPLE0NOT0A0REAL0TOKEN0"),
        RegexPattern::new("ProviderSecretKey", SK)
            .guard(Arc::new(|hay, caps| {
                caps.get(0)
                    .is_some_and(|m| starts_a_word(hay, m.start()) && has_opaque_part(m.as_bytes()))
            }))
            .testable("sk-or-v1-0123456789abcdef0123456789abcdef"),
        RegexPattern::new("SignedUrl", SIGNED)
            .redact_group(1)
            .testable("&sig=EXAMPLE0NOT0A0REAL0SIGNATURE"),
        RegexPattern::new("TypedConstant", TYPED)
            .redact_group(1)
            .guard(Arc::new(has_digits))
            .testable(r#"API_KEY: &str = "EXAMPLE00""#),
        RegexPattern::new("TypedKeyConstant", TYPED_KEY)
            .redact_group(1)
            .guard(Arc::new(|hay, caps| {
                has_digits(hay, caps)
                    && whole_word_before(hay, caps, &["api", "access", "private", "secret", "auth"])
            }))
            .testable(r#"API_KEY: &str = "EXAMPLE00""#),
        RegexPattern::new("TelegramBotToken", TELEGRAM)
            .guard(Arc::new(|hay, caps| {
                caps.get(0).is_some_and(|m| {
                    let digits = hay[..m.start()]
                        .iter()
                        .rev()
                        .take(11)
                        .take_while(|b| b.is_ascii_digit())
                        .count();
                    // The number may be gone already, masked as personal data.
                    (8..=10).contains(&digits) || hay[..m.start()].ends_with(b"*")
                })
            }))
            .testable("123456789:AAEXAMPLE0NOT0A0REAL0TOKEN00000000"),
    ]
}

fn starts_a_word(hay: &[u8], at: usize) -> bool {
    opens_word(hay, at) && !hay[..at].ends_with(b"_") && !hay[..at].ends_with(b"-")
}

/// Whether the redacted value holds a digit, which a name or a keyword lacks.
fn has_digits(_hay: &[u8], caps: &Captures<'_>) -> bool {
    caps.get(1).is_some_and(|value| {
        let digits = value.as_bytes().iter().filter(|b| b.is_ascii_digit());
        digits.count() >= 2
    })
}

/// Whether the word before `key` is one of `words`, so that `API_KEY` and
/// `api key` count but `monkey` does not.
fn whole_word_before(hay: &[u8], caps: &Captures<'_>, words: &[&str]) -> bool {
    let Some(whole) = caps.get(0) else {
        return false;
    };
    let before = &hay[..whole.start()];
    let before = before.trim_ascii_end();
    let before = before
        .strip_suffix(b"_")
        .or_else(|| before.strip_suffix(b"-"))
        .map_or(before, |rest| rest.trim_ascii_end());
    words.iter().any(|word| {
        let word = word.as_bytes();
        let at = before.len().wrapping_sub(word.len());
        before.len() >= word.len()
            && before[at..].eq_ignore_ascii_case(word)
            && (at == 0 || !before[at - 1].is_ascii_alphanumeric())
    })
}

fn has_opaque_part(token: &[u8]) -> bool {
    token.split(|b| matches!(b, b'-' | b'_')).any(|part| {
        part.len() >= 16
            && part.iter().any(u8::is_ascii_digit)
            && part.iter().any(u8::is_ascii_alphabetic)
    })
}

/// How the recognized tokens start. Case-sensitive.
pub(super) const PREFIXES: [&str; 91] = [
    "AA",
    "AC",
    "AP",
    "SK",
    "sk-",
    "sk-proj-",
    "sk-svcacct-",
    "sk-admin-",
    "sk-ant-",
    "sk-or-v1-",
    "sk_live_",
    "sk_test_",
    "rk_live_",
    "rk_test_",
    "whsec_",
    "ghp_",
    "gho_",
    "ghu_",
    "ghs_",
    "ghr_",
    "github_pat_",
    "glpat-",
    "gloas-",
    "gldt-",
    "glrt-",
    "glrtr-",
    "glcbt-",
    "glptt-",
    "glft-",
    "glimt-",
    "glagent-",
    "glwt-",
    "glsoat-",
    "glffct-",
    "GR1348941",
    "AKIA",
    "ASIA",
    "AIza",
    "ya29.",
    "AAAA",
    "6L",
    "HRKU-",
    "EAACEdEose0cBA",
    "eyJ",
    "eyA",
    "ewo",
    "ew0",
    "key-",
    "xox",
    "xapp-",
    "hvs.",
    "hvb.",
    "hvr.",
    "npm_",
    "pypi-",
    "hf_",
    "api_org_",
    "gsk_",
    "xai-",
    "pplx-",
    "nvapi-",
    "r8_",
    "dop_v1_",
    "doo_v1_",
    "dor_v1_",
    "dckr_pat_",
    "dckr_oat_",
    "SG.",
    "shpat_",
    "shpca_",
    "shppa_",
    "shpss_",
    "lin_api_",
    "figd_",
    "figr_",
    "ntn_",
    "sntrys_",
    "sntryu_",
    "sbp_",
    "sb_secret_",
    "AGE-SECRET-KEY-1",
    "ATATT3x",
    "ATCTT3x",
    "ATBBT3x",
    "dapi",
    "1//0",
    "GOOG1E",
    "unsd_live_",
    "unsd_oat_",
    "unsd_ort_",
    "aa_",
];

/// The ones of [`PREFIXES`] that ordinary names and words start with too, such
/// as `hf_hub_download`. What follows has to look random as well.
pub(super) const WORDLIKE: [&str; 23] = [
    "AA", "AC", "AP", "SK", "sk-", "ASIA", "AAAA", "6L", "eyA", "ewo", "ew0", "key-", "xox",
    "xapp-", "hvs.", "hvb.", "hvr.", "npm_", "pypi-", "hf_", "api_org_", "SG.", "dapi",
];
