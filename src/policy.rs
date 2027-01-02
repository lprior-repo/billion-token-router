use ai_deals_core::{
    book::{RoutingPolicy, VenuePreference as BookVenuePreference, usd_to_micro},
    domain::{CAP, Floor, MAIN_CAP, Micro, ModelId},
};
use anyhow::{Context, Result, ensure};
use arc_swap::ArcSwap;
use serde::{Deserialize, Deserializer};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::ErrorKind,
    path::Path,
    sync::{Arc, LazyLock, Mutex, MutexGuard},
};

const DEFAULT_MINIMUM_SCORE: f64 = 25.0;
const DEFAULT_MAXIMUM_OUTPUT_PRICE: f64 = 0.05;
const DEFAULT_MAIN_MINIMUM_SCORE: f64 = 40.0;
const DEFAULT_MAIN_MAXIMUM_OUTPUT_PRICE: f64 = 0.40;
const MAX_POLICY_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VenuePreference {
    #[default]
    Unused,
    Surplus,
    None,
}

impl From<VenuePreference> for BookVenuePreference {
    fn from(preference: VenuePreference) -> Self {
        match preference {
            VenuePreference::Unused => Self::Unused,
            VenuePreference::Surplus => Self::Surplus,
            VenuePreference::None => Self::None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MainPolicy {
    #[serde(default = "default_main_minimum_score")]
    pub minimum_score: f64,
    #[serde(
        default = "default_main_maximum_output_price",
        deserialize_with = "deserialize_main_maximum_output_price"
    )]
    pub maximum_output_price: Micro,
    #[serde(default = "default_true")]
    pub prefer_astra: bool,
}

impl Default for MainPolicy {
    fn default() -> Self {
        Self {
            minimum_score: default_main_minimum_score(),
            maximum_output_price: default_main_maximum_output_price(),
            prefer_astra: true,
        }
    }
}

impl MainPolicy {
    fn validate(&self) -> Result<()> {
        ensure!(
            self.minimum_score.is_finite()
                && (DEFAULT_MAIN_MINIMUM_SCORE..=100.0).contains(&self.minimum_score),
            "main.minimum_score must be finite and in 40..=100"
        );
        ensure!(
            self.maximum_output_price <= MAIN_CAP,
            "main.maximum_output_price cannot exceed $0.40/M"
        );
        Ok(())
    }
}

/// A fully validated routing policy. Construct values by deserializing and
/// validating TOML rather than publishing partially updated fields.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    #[serde(default = "default_minimum_score")]
    pub minimum_score: f64,
    #[serde(
        default = "default_maximum_output_price",
        deserialize_with = "deserialize_maximum_output_price"
    )]
    pub maximum_output_price: Micro,
    #[serde(default = "default_true")]
    pub text_only: bool,
    #[serde(default)]
    pub exclusions: BTreeSet<String>,
    #[serde(default = "default_true")]
    pub prefer_astra: bool,
    #[serde(default)]
    pub venue_preference: VenuePreference,
    #[serde(default = "default_true")]
    pub reuse: bool,
    #[serde(default = "default_true")]
    pub seller_affinity: bool,
    #[serde(default = "default_temporary_scores")]
    pub temporary_scores: BTreeMap<String, f64>,
    #[serde(default)]
    pub main: MainPolicy,
    #[serde(skip)]
    revision: u64,
}

const fn default_true() -> bool {
    true
}

const fn default_minimum_score() -> f64 {
    DEFAULT_MINIMUM_SCORE
}

const fn default_maximum_output_price() -> Micro {
    CAP
}

const fn default_main_minimum_score() -> f64 {
    DEFAULT_MAIN_MINIMUM_SCORE
}

const fn default_main_maximum_output_price() -> Micro {
    MAIN_CAP
}

fn default_temporary_scores() -> BTreeMap<String, f64> {
    BTreeMap::from([
        ("claude-sonnet-5".to_owned(), 40.0),
        ("qwen3-coder-next".to_owned(), 25.0),
    ])
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            minimum_score: default_minimum_score(),
            maximum_output_price: default_maximum_output_price(),
            text_only: true,
            exclusions: BTreeSet::new(),
            prefer_astra: true,
            venue_preference: VenuePreference::Unused,
            reuse: true,
            seller_affinity: true,
            temporary_scores: default_temporary_scores(),
            main: MainPolicy::default(),
            revision: 0,
        }
    }
}

impl From<&Policy> for RoutingPolicy {
    fn from(policy: &Policy) -> Self {
        Self {
            maximum_output_price: policy.maximum_output_price,
            minimum_discount: Floor::ROUTE,
            prefer_astra: policy.prefer_astra,
            venue_preference: policy.venue_preference.into(),
            reuse: policy.reuse,
            seller_affinity: policy.seller_affinity,
        }
    }
}

impl Policy {
    pub fn main_routing_policy(&self) -> RoutingPolicy {
        RoutingPolicy {
            maximum_output_price: self.main.maximum_output_price,
            prefer_astra: self.main.prefer_astra,
            ..RoutingPolicy::from(self)
        }
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    pub fn allows(&self, model: &str) -> bool {
        self.text_only && !self.exclusions.contains(model)
    }

    /// Temporary ratings are exact-ID routing hints, never AA measurements.
    pub fn temporary_score(&self, model: &str) -> Option<f64> {
        self.temporary_scores.get(model).copied()
    }

    fn validate(&self) -> Result<()> {
        ensure!(
            self.minimum_score.is_finite()
                && (DEFAULT_MINIMUM_SCORE..=100.0).contains(&self.minimum_score),
            "minimum_score must be finite and in 25..=100"
        );
        ensure!(
            self.maximum_output_price <= CAP,
            "maximum_output_price cannot exceed $0.05/M"
        );
        ensure!(self.text_only, "text_only=false is not permitted");
        self.main.validate()?;
        for model in &self.exclusions {
            validate_model(model).with_context(|| format!("invalid exclusion {model:?}"))?;
        }
        for (model, score) in &self.temporary_scores {
            validate_model(model)
                .with_context(|| format!("invalid temporary score model {model:?}"))?;
            ensure!(
                score.is_finite() && (0.0..=100.0).contains(score),
                "temporary score for {model} must be finite and in 0..=100"
            );
        }
        Ok(())
    }
}

fn validate_model(model: &str) -> Result<()> {
    ensure!(
        crate::valid_text_model(model) && ModelId::try_from(model).is_ok(),
        "expected an exact, valid text model ID"
    );
    Ok(())
}

fn price_to_micro_bounded(price: f64, maximum: f64, cap: Micro, field: &str) -> Result<Micro> {
    ensure!(
        price.is_finite() && (0.0..=maximum).contains(&price),
        "{field} must be finite and in 0..={maximum}"
    );
    // TOML floats have already been parsed, but their shortest decimal form
    // retains the user-visible boundary. The core's decimal parser then rounds
    // sub-micro prices upward rather than down.
    let number = price
        .to_string()
        .parse::<serde_json::Number>()
        .with_context(|| format!("invalid {field} decimal"))?;
    let micro = usd_to_micro(&number).with_context(|| format!("invalid {field}"))?;
    ensure!(micro <= cap, "{field} cannot exceed ${maximum}/M");
    Ok(micro)
}

fn price_to_micro(price: f64) -> Result<Micro> {
    price_to_micro_bounded(
        price,
        DEFAULT_MAXIMUM_OUTPUT_PRICE,
        CAP,
        "maximum_output_price",
    )
}

fn deserialize_maximum_output_price<'de, D>(deserializer: D) -> Result<Micro, D::Error>
where
    D: Deserializer<'de>,
{
    let price = f64::deserialize(deserializer)?;
    price_to_micro(price).map_err(serde::de::Error::custom)
}

fn deserialize_main_maximum_output_price<'de, D>(deserializer: D) -> Result<Micro, D::Error>
where
    D: Deserializer<'de>,
{
    let price = f64::deserialize(deserializer)?;
    price_to_micro_bounded(
        price,
        DEFAULT_MAIN_MAXIMUM_OUTPUT_PRICE,
        MAIN_CAP,
        "main.maximum_output_price",
    )
    .map_err(serde::de::Error::custom)
}

static CURRENT: LazyLock<ArcSwap<Policy>> = LazyLock::new(|| {
    ArcSwap::from_pointee(Policy {
        revision: 1,
        ..Policy::default()
    })
});
static RELOAD_LOCK: Mutex<()> = Mutex::new(());

pub fn current() -> Arc<Policy> {
    CURRENT.load_full()
}

fn lock_reload() -> MutexGuard<'static, ()> {
    RELOAD_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Atomically publish `dir/policy.toml`, or defaults when it is absent.
/// Invalid input leaves both the previous snapshot and its revision intact.
pub fn reload(dir: &Path) -> Result<()> {
    let _guard = lock_reload();
    reload_into(&CURRENT, dir)
}

fn reload_into(slot: &ArcSwap<Policy>, dir: &Path) -> Result<()> {
    let next = read(dir)?;
    let revision = slot
        .load_full()
        .revision
        .checked_add(1)
        .context("policy revision overflow")?;
    slot.store(Arc::new(Policy { revision, ..next }));
    Ok(())
}

fn read(dir: &Path) -> Result<Policy> {
    let path = dir.join("policy.toml");
    let raw = match fs::read(&path) {
        Ok(raw) => raw,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Policy::default()),
        Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
    };
    ensure!(
        raw.len() <= MAX_POLICY_BYTES,
        "policy.toml exceeds {MAX_POLICY_BYTES} bytes"
    );
    let text = std::str::from_utf8(&raw).context("policy.toml is not UTF-8")?;
    let policy: Policy =
        toml::from_str(text).with_context(|| format!("parsing {}", path.display()))?;
    policy
        .validate()
        .with_context(|| format!("validating {}", path.display()))?;
    Ok(policy)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::de::Error as _;

    fn temp_dir(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "btr-policy-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir(&dir).unwrap();
        dir
    }

    #[test]
    fn defaults_and_inclusive_boundaries() -> Result<()> {
        let policy: Policy = toml::from_str("")?;
        policy.validate()?;
        assert_eq!(policy.minimum_score, 25.0);
        assert_eq!(policy.maximum_output_price, CAP);
        assert_eq!(policy.main.maximum_output_price, MAIN_CAP);
        assert_eq!(policy.main.minimum_score, 40.0);
        assert!(policy.main.prefer_astra);
        assert_eq!(policy.temporary_score("claude-sonnet-5"), Some(40.0));
        assert_eq!(policy.temporary_score("qwen3-coder-next"), Some(25.0));
        assert_eq!(policy.temporary_score("claude-sonnet-5.6"), None);
        assert_eq!(policy.temporary_score("anthropic/claude-sonnet-5"), None);
        for (minimum, price) in [(25.0, 0.0), (100.0, 0.05), (25.0, 0.000001)] {
            let policy: Policy = toml::from_str(&format!(
                "minimum_score={minimum}\nmaximum_output_price={price}"
            ))?;
            policy.validate()?;
        }
        assert_eq!(price_to_micro(0.05)?, Micro::new(50_000));
        assert_eq!(price_to_micro(0.0000001)?, Micro::new(1));
        let main: Policy = toml::from_str(
            "[main]\nminimum_score=40\nmaximum_output_price=0.40\nprefer_astra=false",
        )?;
        main.validate()?;
        assert_eq!(main.main.maximum_output_price, Micro::new(400_000));
        assert_eq!(main.main.minimum_score, 40.0);
        assert!(!main.main.prefer_astra);
        assert_eq!(main.maximum_output_price, CAP);
        assert_eq!(main.minimum_score, 25.0);
        Ok(())
    }

    #[test]
    fn converts_without_losing_book_routing_fields() {
        let policy = Policy {
            maximum_output_price: Micro::new(25_000),
            prefer_astra: false,
            venue_preference: VenuePreference::Surplus,
            reuse: false,
            seller_affinity: false,
            ..Policy::default()
        };
        let routing = RoutingPolicy::from(&policy);
        assert_eq!(routing.maximum_output_price, Micro::new(25_000));
        assert_eq!(routing.minimum_discount, Floor::ROUTE);
        assert!(!routing.prefer_astra);
        assert_eq!(routing.venue_preference, BookVenuePreference::Surplus);
        assert!(!routing.reuse);
        assert!(!routing.seller_affinity);

        let main = policy.main_routing_policy();
        assert_eq!(main.maximum_output_price, MAIN_CAP);
        assert_eq!(main.minimum_discount, Floor::ROUTE);
        assert!(main.prefer_astra);
        assert_eq!(main.venue_preference, BookVenuePreference::Surplus);
        assert!(!main.reuse);
        assert!(!main.seller_affinity);
    }

    #[test]
    fn malformed_unknown_and_hard_cap_violations_are_rejected() {
        for raw in [
            "minimum_score = [",
            "unknown = true",
            "minimum_score = 24.999",
            "minimum_score = 100.001",
            "minimum_score = nan",
            "maximum_output_price = 0.050001",
            "maximum_output_price = -0.01",
            "maximum_output_price = inf",
            "[main]\nminimum_score = 39.999",
            "[main]\nminimum_score = nan",
            "[main]\nmaximum_output_price = 0.400001",
            "[main]\nmaximum_output_price = -0.01",
            "[main]\nunknown = true",
            "text_only = false",
            "exclusions = [\"../other\"]",
            "exclusions = [\"vision-model\"]",
            "[temporary_scores]\nvalid-model = 101",
            "[temporary_scores]\nvalid-model = nan",
            "[temporary_scores]\n\"vendor/model\" = 40",
        ] {
            assert!(
                toml::from_str::<Policy>(raw)
                    .and_then(|policy| policy
                        .validate()
                        .map_err(|e| { toml::de::Error::custom(e.to_string()) }))
                    .is_err(),
                "accepted invalid policy: {raw}"
            );
        }
    }

    #[test]
    fn exclusions_and_overrides_are_exact_and_accept_unknown_catalog_models() -> Result<()> {
        let policy: Policy = toml::from_str(
            r#"
            exclusions = ["new-unknown-model"]
            [temporary_scores]
            new-unknown-model = 42.5
            "#,
        )?;
        policy.validate()?;
        assert!(!policy.allows("new-unknown-model"));
        assert!(policy.allows("new-unknown-model-2"));
        assert_eq!(policy.temporary_score("new-unknown-model"), Some(42.5));
        assert_eq!(policy.temporary_score("new-unknown-model:free"), None);
        Ok(())
    }

    #[test]
    fn reload_is_atomic_and_invalid_or_missing_files_have_distinct_semantics() -> Result<()> {
        let dir = temp_dir("reload");
        let slot = ArcSwap::from_pointee(Policy {
            revision: 7,
            ..Policy::default()
        });
        reload_into(&slot, &dir)?;
        assert_eq!(slot.load_full().revision(), 8);
        assert_eq!(slot.load_full().minimum_score, 25.0);

        fs::write(
            dir.join("policy.toml"),
            "minimum_score=50\nmaximum_output_price=0.025\n",
        )?;
        reload_into(&slot, &dir)?;
        assert_eq!(slot.load_full().revision(), 9);
        assert_eq!(slot.load_full().minimum_score, 50.0);
        assert_eq!(slot.load_full().maximum_output_price, Micro::new(25_000));

        let previous = slot.load_full();
        fs::write(dir.join("policy.toml"), "minimum_score=1")?;
        assert!(reload_into(&slot, &dir).is_err());
        assert!(Arc::ptr_eq(&previous, &slot.load_full()));
        assert_eq!(slot.load_full().revision(), 9);

        fs::remove_file(dir.join("policy.toml"))?;
        reload_into(&slot, &dir)?;
        assert_eq!(slot.load_full().revision(), 10);
        assert_eq!(slot.load_full().minimum_score, 25.0);
        fs::remove_dir(dir)?;
        Ok(())
    }
}
