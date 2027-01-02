use ai_deals_core::domain::Venue;
use std::time::Duration;

async fn resolve(
    value: Option<String>,
    fallback: impl Future<Output = Option<String>>,
) -> Option<String> {
    if let Some(key) = value.filter(|key| !key.trim().is_empty()) {
        return Some(key);
    }
    tokio::time::timeout(Duration::from_secs(2), fallback)
        .await
        .ok()
        .flatten()
        .filter(|key| !key.trim().is_empty())
}

pub(super) async fn load() -> (Option<String>, Option<String>) {
    tokio::join!(
        resolve(
            std::env::var("SURPLUS_API_KEY").ok(),
            lookup("surplus-intelligence", "omp"),
        ),
        resolve(
            std::env::var("UNUSED_MARKET_API_KEY").ok(),
            lookup("unused-market", "omp"),
        ),
    )
}

pub(crate) async fn artificial_analysis_key() -> Option<String> {
    resolve(None, lookup("artificial-analysis", "billion-token-router"))
        .await
        .filter(|key| valid_analysis_key(key))
}

pub(super) async fn main_key() -> Option<String> {
    resolve(None, lookup("billion-token-router", "main-tier")).await
}

fn valid_analysis_key(key: &str) -> bool {
    key.starts_with("aa_")
        && (23..=256).contains(&key.len())
        && key.bytes().all(|byte| byte.is_ascii_graphic())
}

#[cfg(not(target_os = "linux"))]
async fn lookup(_: &str, _: &str) -> Option<String> {
    None
}

#[cfg(target_os = "linux")]
fn unique_unlocked<'a, T>(unlocked: &'a [T], locked: &[T]) -> Option<&'a T> {
    match (unlocked, locked) {
        ([item], []) => Some(item),
        _ => None,
    }
}

#[cfg(target_os = "linux")]
fn exact_attributes(
    actual: &std::collections::HashMap<String, String>,
    service: &str,
    client: &str,
) -> bool {
    actual.get("client").map(String::as_str) == Some(client)
        && actual.get("service").map(String::as_str) == Some(service)
        && actual
            .keys()
            .all(|name| matches!(name.as_str(), "client" | "service" | "xdg:schema"))
}

#[cfg(target_os = "linux")]
async fn lookup(service: &str, client: &str) -> Option<String> {
    use secret_service::{EncryptionType, SecretService};
    use std::collections::HashMap;

    let store = SecretService::connect(EncryptionType::Dh).await.ok()?;
    let attributes = HashMap::from([("client", client), ("service", service)]);
    let matches = store.search_items(attributes).await.ok()?;
    let item = unique_unlocked(&matches.unlocked, &matches.locked)?;
    let actual = item.get_attributes().await.ok()?;
    if !exact_attributes(&actual, service, client) || item.is_locked().await.ok()? {
        return None;
    }
    String::from_utf8(item.get_secret().await.ok()?).ok()
}

pub(super) fn usable(key: Option<String>, venue: Venue) -> Option<String> {
    key.filter(|key| {
        key.len() >= crate::scrub::MIN_LITERAL
            && key.bytes().all(|byte| byte.is_ascii_graphic())
            && key.starts_with("unsd_") == (venue == Venue::UnusedMarket)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn nonempty_override_skips_lookup() {
        let key = resolve(Some("override".into()), async { panic!("lookup") }).await;
        assert_eq!(key.as_deref(), Some("override"));
        let key = resolve(Some(" ".into()), async { Some("fallback".into()) }).await;
        assert_eq!(key.as_deref(), Some("fallback"));
        assert_eq!(resolve(None, async { Some(String::new()) }).await, None);
    }

    #[tokio::test(start_paused = true)]
    async fn unresponsive_store_is_unavailable() {
        assert_eq!(resolve(None, std::future::pending()).await, None);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn locked_or_ambiguous_matches_are_rejected() {
        assert_eq!(unique_unlocked(&[1], &[]), Some(&1));
        assert_eq!(unique_unlocked(&[], &[1]), None);
        assert_eq!(unique_unlocked(&[1], &[2]), None);
        assert_eq!(unique_unlocked(&[1, 2], &[]), None);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn only_schema_metadata_is_optional() {
        let service = "surplus-intelligence";
        let mut attrs = std::collections::HashMap::from([
            ("client".into(), "omp".into()),
            ("service".into(), service.into()),
        ]);
        assert!(exact_attributes(&attrs, service, "omp"));
        attrs.insert("xdg:schema".into(), "example".into());
        assert!(exact_attributes(&attrs, service, "omp"));
        assert!(!exact_attributes(&attrs, "unused-market", "omp"));
        attrs.insert("account".into(), "other".into());
        assert!(!exact_attributes(&attrs, service, "omp"));
        attrs.remove("account");
        attrs.insert("client".into(), "other".into());
        assert!(!exact_attributes(&attrs, service, "omp"));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn benchmark_attributes_are_distinct_from_market_attributes() {
        let service = "artificial-analysis";
        let client = "billion-token-router";
        let mut attrs = std::collections::HashMap::from([
            ("client".into(), client.into()),
            ("service".into(), service.into()),
        ]);
        assert!(exact_attributes(&attrs, service, client));
        assert!(!exact_attributes(&attrs, service, "omp"));
        assert!(!exact_attributes(&attrs, "surplus-intelligence", client));
        attrs.insert("xdg:schema".into(), "example".into());
        assert!(exact_attributes(&attrs, service, client));
        attrs.insert("account".into(), "other".into());
        assert!(!exact_attributes(&attrs, service, client));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn main_attributes_are_distinct_from_other_credentials() {
        let service = "billion-token-router";
        let client = "main-tier";
        let mut attrs = std::collections::HashMap::from([
            ("client".into(), client.into()),
            ("service".into(), service.into()),
        ]);
        assert!(exact_attributes(&attrs, service, client));
        assert!(!exact_attributes(&attrs, service, "omp"));
        assert!(!exact_attributes(&attrs, "artificial-analysis", client));
        attrs.insert("xdg:schema".into(), "example".into());
        assert!(exact_attributes(&attrs, service, client));
        attrs.insert("account".into(), "other".into());
        assert!(!exact_attributes(&attrs, service, client));
    }

    #[test]
    fn analysis_key_requires_prefix_and_bounded_printable_token() {
        let key = format!("aa_{}", "x".repeat(20));
        assert!(valid_analysis_key(&key));
        assert!(valid_analysis_key(&format!("aa_{}", "x".repeat(253))));
        assert!(!valid_analysis_key(&format!("aa_{}", "x".repeat(254))));
        assert!(!valid_analysis_key(&format!("aa_{}", "x".repeat(19))));
        assert!(!valid_analysis_key(&format!("unsd_{key}")));
        for suffix in ["\n", " ", "\t", "é"] {
            assert!(!valid_analysis_key(&format!("{key}{suffix}")));
        }
    }

    #[test]
    fn only_usable_keys_reach_tuning() {
        for (key, surplus, unused) in [
            (None, false, false),
            (Some("local"), false, false),
            (Some(" "), false, false),
            (Some("unsd_"), false, false),
            (Some("unsd_bad\n"), false, false),
            (Some("1234567"), false, false),
            (Some("unsd_12"), false, false),
            (Some("12345678"), true, false),
            (Some("unsd_123"), false, true),
            (Some("configured"), true, false),
            (Some("unsd_configured"), false, true),
        ] {
            assert_eq!(
                usable(key.map(String::from), Venue::Surplus).as_deref(),
                key.filter(|_| surplus)
            );
            assert_eq!(
                usable(key.map(String::from), Venue::UnusedMarket).as_deref(),
                key.filter(|_| unused)
            );
        }
    }
}
