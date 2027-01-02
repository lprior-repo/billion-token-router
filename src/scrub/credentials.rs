//! Literal secrets: the credentials in this process's environment and the ones
//! a client sends in its request headers.

use super::MIN_LITERAL;
use axum::http::HeaderMap;
use base64::{Engine, engine::general_purpose::STANDARD};
use scrubber::EnvLoader;

pub(super) const HEADERS: [&str; 6] = [
    "authorization",
    "proxy-authorization",
    "x-api-key",
    "api-key",
    "x-goog-api-key",
    "x-auth-token",
];

const VARIABLES: [&str; 11] = [
    "*token",
    "*key",
    "*secret",
    "*password",
    "*passwd",
    "*passphrase",
    "*_pass",
    "*_pat",
    "*_credential",
    "*_credentials",
    "*key_base",
];

/// Holds the path of a file, which prompts mention for good reasons.
const NOT_SECRET: &str = "google_application_credentials";

pub(super) fn from_environment(vars: impl IntoIterator<Item = (String, String)>) -> Vec<String> {
    let vars: Vec<(String, String)> = vars.into_iter().collect();
    let mut found: Vec<String> = vars
        .iter()
        .filter_map(|(_, value)| url_password(value))
        .map(str::to_owned)
        .collect();
    let loader = EnvLoader {
        key_globs: VARIABLES.map(String::from).to_vec(),
        min_length: MIN_LITERAL,
        exclusions: vec![NOT_SECRET.to_owned()],
    };
    found.extend(loader.values(vars));
    with_encoded_forms(found)
}

pub(super) fn from_headers(headers: &HeaderMap) -> Vec<String> {
    let mut found = Vec::new();
    for value in HEADERS
        .iter()
        .flat_map(|name| headers.get_all(*name))
        .filter_map(|value| value.to_str().ok())
    {
        let value = value.trim();
        let (scheme, token) = value
            .split_once(' ')
            .map_or(("", value), |(scheme, token)| (scheme, token.trim()));
        if scheme.eq_ignore_ascii_case("basic")
            && let Some(password) = basic_password(token)
        {
            found.push(password);
        }
        found.push(token.to_owned());
    }
    with_encoded_forms(found)
}

fn basic_password(token: &str) -> Option<String> {
    let pair = String::from_utf8(STANDARD.decode(token).ok()?).ok()?;
    pair.split_once(':')
        .map(|(_, password)| password.to_owned())
}

/// The password in `scheme://user:password@host`. One that could be an
/// ordinary word stays, or every mention of `postgres` would be redacted.
fn url_password(value: &str) -> Option<&str> {
    let (_, rest) = value.split_once("://")?;
    let authority = rest.split(['/', '?', '#']).next()?;
    let (user_info, _) = authority.rsplit_once('@')?;
    let (_, password) = user_info.split_once(':')?;
    let distinctive = password.bytes().any(|b| b.is_ascii_digit())
        && password.bytes().any(|b| b.is_ascii_alphabetic());
    distinctive.then_some(password)
}

/// The values that are long enough, each also as it appears in a URL, longest
/// first so that a value inside another one cannot break it up.
pub(super) fn with_encoded_forms(found: Vec<String>) -> Vec<String> {
    let mut all: Vec<String> = found
        .into_iter()
        .filter(|value| value.chars().count() >= MIN_LITERAL)
        .flat_map(|value| [percent_encoded(&value), value])
        .collect();
    all.sort_unstable_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    all.dedup();
    all
}

fn percent_encoded(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
            out.push(char::from(byte));
        } else {
            out.push('%');
            for digit in [byte >> 4, byte & 15] {
                out.extend(char::from_digit(digit.into(), 16).map(|c| c.to_ascii_uppercase()));
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    fn environment(name: &str, value: &str) -> Vec<String> {
        from_environment([(name.to_owned(), value.to_owned())])
    }

    #[test]
    fn variables_are_secret_by_their_name() {
        for name in [
            "A_KEY",
            "my_token",
            "DB_PASS",
            "DB_PASSWD",
            "GH_PAT",
            "X_CREDENTIAL",
            "SECRET_KEY_BASE",
        ] {
            assert_eq!(environment(name, "horse-battery"), ["horse-battery"]);
        }
        for name in [
            "EDITOR",
            "PATH",
            "COMPASS",
            "GOOGLE_APPLICATION_CREDENTIALS",
        ] {
            assert!(environment(name, "horse-battery").is_empty(), "{name}");
        }
        assert!(environment("A_KEY", "sevench").is_empty());
    }

    #[test]
    fn a_password_in_a_url_is_secret_unless_it_is_a_word() {
        let url = |password: &str| format!("postgres://app:{password}@db:5432/app?x=y@z");
        assert_eq!(
            environment("DATABASE_URL", &url("h0rse-battery")),
            ["h0rse-battery"]
        );
        for password in ["postgres", "short1", ""] {
            assert!(environment("DATABASE_URL", &url(password)).is_empty());
        }
        assert!(environment("HOMEPAGE", "https://example.com/a:b1cdefgh@c").is_empty());
    }

    #[test]
    fn values_are_also_found_in_urls() {
        assert_eq!(
            environment("A_KEY", "p@ss/w0rd+x"),
            ["p%40ss%2Fw0rd%2Bx", "p@ss/w0rd+x"]
        );
    }

    #[test]
    fn the_password_in_a_basic_header_is_secret_too() {
        let mut headers = HeaderMap::new();
        let value = format!("Basic {}", STANDARD.encode("alice:wonderland-99"));
        headers.insert("authorization", HeaderValue::from_str(&value).unwrap());
        let found = from_headers(&headers);
        assert!(found.iter().any(|f| f == "wonderland-99"), "{found:?}");
        assert!(found.iter().any(|f| value.ends_with(f)), "{found:?}");
        headers.insert(
            "authorization",
            HeaderValue::from_static("Basic not-base64!"),
        );
        assert!(from_headers(&headers).iter().any(|f| f == "not-base64!"));
    }
}
