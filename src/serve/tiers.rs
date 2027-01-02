use crate::plan::{self, Tuning};
use ai_deals_core::core::Lane;
use axum::http::{HeaderMap, HeaderValue, header};

const PREFIX: &str = "btr-main-";

pub(super) fn capability(key: Option<&str>) -> Option<blake3::Hash> {
    let key = key?;
    let digest = key.strip_prefix(PREFIX)?;
    if digest.len() != 64
        || !digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return None;
    }
    Some(blake3::hash(key.as_bytes()))
}

pub(super) fn authorize(
    main: Option<&blake3::Hash>,
    headers: &mut HeaderMap,
    lane: Lane,
    pinned: bool,
    tuning: &Tuning,
) -> bool {
    if headers
        .get_all(header::AUTHORIZATION)
        .iter()
        .nth(1)
        .is_some()
    {
        return false;
    }
    let bearer = plan::bearer(headers);
    if lane != Lane::Main {
        return !bearer.is_some_and(|key| key.starts_with("btr-"));
    }
    let (Some(expected), Some(actual)) = (main, bearer.and_then(|key| capability(Some(key))))
    else {
        return false;
    };
    if pinned || actual != *expected {
        return false;
    }

    // A main capability authorizes this router only; it is never a seller key.
    headers.remove(header::AUTHORIZATION);
    let Some(key) = tuning
        .unused_key
        .as_deref()
        .or(tuning.surplus_key.as_deref())
    else {
        return true;
    };
    let Ok(mut value) = HeaderValue::from_str(&format!("Bearer {key}")) else {
        return false;
    };
    value.set_sensitive(true);
    headers.insert(header::AUTHORIZATION, value);
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use ai_deals_core::domain::Gpu;
    use std::sync::atomic::{AtomicU64, Ordering};

    fn synthetic() -> (String, blake3::Hash) {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let nonce = NEXT.fetch_add(1, Ordering::Relaxed);
        let nonce = blake3::hash(format!("tiers-test-{}-{nonce}", std::process::id()).as_bytes());
        let key = format!("btr-main-{nonce}");
        let hash = blake3::hash(key.as_bytes());
        (key, hash)
    }

    fn authorization(key: &str) -> HeaderMap {
        HeaderMap::from_iter([(
            header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {key}")).unwrap(),
        )])
    }

    fn tuning() -> Tuning {
        Tuning {
            unused_key: Some("unsd_synthetic_unused".into()),
            surplus_key: Some("synthetic_surplus".into()),
            ..Tuning::default()
        }
    }

    #[test]
    fn capability_is_an_exact_lowercase_hash() {
        let (key, hash) = synthetic();
        assert_eq!(capability(Some(&key)), Some(hash));
        let digest = &key[PREFIX.len()..];
        for invalid in [
            None,
            Some(""),
            Some(digest),
            Some(&format!("BTR-main-{digest}")),
            Some(&format!("btr-main-{}", digest.to_uppercase())),
            Some(&format!("btr-main-{}", &digest[..63])),
            Some(&format!("btr-main-{digest}0")),
            Some(&format!("btr-main-{digest}\n")),
            Some(&format!("btr-main-{:64}", "g")),
        ] {
            assert_eq!(capability(invalid), None, "{invalid:?}");
        }
    }

    #[test]
    fn main_uses_sensitive_seller_credentials_in_priority_order() {
        let (key, hash) = synthetic();
        for (unused, expected) in [
            (
                Some("unsd_synthetic_unused"),
                "Bearer unsd_synthetic_unused",
            ),
            (None, "Bearer synthetic_surplus"),
        ] {
            let mut headers = authorization(&key);
            let mut tuning = tuning();
            tuning.unused_key = unused.map(str::to_owned);
            assert!(authorize(
                Some(&hash),
                &mut headers,
                Lane::Main,
                false,
                &tuning
            ));
            let value = headers.get(header::AUTHORIZATION).unwrap();
            assert_eq!(value, expected);
            assert!(value.is_sensitive());
            assert!(
                !value
                    .as_bytes()
                    .windows(key.len())
                    .any(|w| w == key.as_bytes())
            );
        }
    }

    #[test]
    fn main_never_forwards_its_capability_without_a_seller_key() {
        let (key, hash) = synthetic();
        let mut headers = authorization(&key);
        assert!(authorize(
            Some(&hash),
            &mut headers,
            Lane::Main,
            false,
            &Tuning::default(),
        ));
        assert!(!headers.contains_key(header::AUTHORIZATION));
    }

    #[test]
    fn main_rejects_missing_wrong_duplicate_and_pinned_credentials() {
        let (key, hash) = synthetic();
        let (wrong, _) = synthetic();
        for (main, supplied, pinned) in [
            (None, Some(key.as_str()), false),
            (Some(&hash), None, false),
            (Some(&hash), Some(wrong.as_str()), false),
            (Some(&hash), Some(key.as_str()), true),
        ] {
            let mut headers = supplied.map_or_else(HeaderMap::new, authorization);
            assert!(!authorize(
                main,
                &mut headers,
                Lane::Main,
                pinned,
                &tuning()
            ));
        }
        let mut headers = authorization(&key);
        headers.append(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer second"),
        );
        assert!(!authorize(
            Some(&hash),
            &mut headers,
            Lane::Main,
            false,
            &tuning(),
        ));
    }

    #[test]
    fn other_lanes_reject_capabilities_and_duplicates_but_preserve_ordinary_auth() {
        let (key, hash) = synthetic();
        for lane in [
            Lane::Auto,
            Lane::Economy,
            Lane::Local,
            Lane::Pinned(Gpu::Rtx5090),
        ] {
            for reserved in [
                key.clone(),
                format!(" \t{key} "),
                "btr-other".into(),
                " btr-other\t".into(),
            ] {
                let mut headers = authorization(&reserved);
                assert!(!authorize(
                    Some(&hash),
                    &mut headers,
                    lane,
                    false,
                    &tuning()
                ));
                assert_eq!(
                    headers.get(header::AUTHORIZATION).unwrap(),
                    &format!("Bearer {reserved}")
                );
            }
        }
        let mut headers = authorization("ordinary-client-key");
        assert!(authorize(None, &mut headers, Lane::Auto, false, &tuning()));
        assert_eq!(
            headers.get(header::AUTHORIZATION).unwrap(),
            "Bearer ordinary-client-key"
        );
        headers.append(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer second"),
        );
        assert!(!authorize(None, &mut headers, Lane::Auto, false, &tuning()));
    }
}
