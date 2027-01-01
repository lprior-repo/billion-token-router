use crate::net::{SCAN_CONCURRENCY, get};
use anyhow::{Context, Result, ensure};
use chrono::Utc;
use futures_util::{StreamExt, stream};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

use crate::{FLOOR, FREE_GLM, LUNA, MAX_TARGETS, OCTOBER, TARGETS, valid_text_model};
use ai_deals_core::domain::{BASELINE_MODEL, ModelId, Score as DomainScore};
use std::cmp::Reverse;

const AA: &str = "https://artificialanalysis.ai";
pub const MAX_SCORES: usize = 4_096;

#[derive(Clone, Serialize, Deserialize)]
pub struct Score {
    pub score: f64,
    pub effort: String,
    name: String,
    creator: String,
}

#[derive(Default, Serialize, Deserialize)]
pub struct Benchmarks {
    updated: f64,
    scores: BTreeMap<String, Option<Score>>,
    #[serde(default)]
    releases: BTreeSet<String>,
    #[serde(default)]
    targets: BTreeSet<String>,
}

fn leaf(model: &str) -> &str {
    let id = model.split_once('/').map_or(model, |(_, part)| part);
    id.split_once(':').map_or(id, |(base, _)| base)
}

pub fn slug(model: &str) -> String {
    match leaf(model) {
        "deepseek-v4.1-flash-1214" => "deepseek-v4-1-flash".into(),
        "deepseek-v4.1-flash" => "deepseek-v4-1-flash-0910".into(),
        "mistral-5-flash" => "mistral-5-0-flash".into(),
        "mistral-5-nano" => "mistral-5-0-nano".into(),
        "mistral-large-4-0" => "mistral-large-4".into(),
        "beam-1.0-501b-a23b" => "reflection-beam".into(),
        "qwen-3-8-27b" => "qwen3-8-27b".into(),
        "ergo-1.0" => "amazon-ergo".into(),
        "hy4" => "tencent-hy4".into(),
        "openai-gpt-oss-120b" => "gpt-oss-120b".into(),
        "openai-gpt-oss-20b" => "gpt-oss-20b".into(),
        other => other.replace('.', "-"),
    }
}

fn normalized(author: &str) -> String {
    author
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .map(|c| c.to_ascii_lowercase())
        .collect()
}

impl Benchmarks {
    pub(crate) fn recent(&self, now: i64) -> bool {
        (0.0..=7.0 * 86400.0).contains(&(now as f64 / 1000.0 - self.updated))
    }

    pub fn targets(&self) -> &BTreeSet<String> {
        &self.targets
    }

    pub fn scored_count(&self) -> usize {
        self.scores.values().filter(|s| s.is_some()).count()
    }

    pub fn validate(&self, now_ms: i64) -> Result<()> {
        ensure!(self.recent(now_ms), "stale or future benchmarks");
        let local = DomainScore::try_from(self.local_score()?)?;
        ensure!(self.scored_count() > 0, "empty benchmark scores");
        ensure!(
            self.scores.len() <= MAX_SCORES,
            "benchmark score table exceeds {MAX_SCORES}"
        );
        ensure!(
            self.targets.len() <= MAX_TARGETS,
            "tracked target list exceeds {MAX_TARGETS}"
        );
        for model in &self.targets {
            ensure!(
                valid_text_model(model) && ModelId::try_from(model.as_str()).is_ok(),
                "invalid tracked model {model}"
            );
            let score = self
                .worker_score(model)
                .with_context(|| format!("unscored tracked model {model}"))?;
            let parsed = DomainScore::try_from(score.score)?;
            ensure!(parsed > local, "tracked model {model} does not beat local");
        }
        Ok(())
    }

    pub fn refresh_targets(&mut self, surplus_text: &BTreeSet<String>) -> Result<bool> {
        let local = DomainScore::try_from(self.local_score()?)?;
        let pool: BTreeSet<&str> = TARGETS
            .into_iter()
            .chain(surplus_text.iter().map(String::as_str))
            .filter(|id| valid_text_model(id))
            .collect();
        let mut ranked = wanted_targets(self, local, pool);
        ranked.sort_by(|(am, ascore), (bm, bscore)| {
            Reverse(*ascore)
                .cmp(&Reverse(*bscore))
                .then_with(|| am.cmp(bm))
        });
        ranked.truncate(MAX_TARGETS);
        let next: BTreeSet<String> = ranked
            .into_iter()
            .map(|(model, _)| model.as_str().to_owned())
            .collect();
        let changed = next != self.targets;
        self.targets = next;
        Ok(changed)
    }

    pub fn qualify(&self, model: &str) -> Option<&Score> {
        self.measured(model).filter(|entry| entry.score >= FLOOR)
    }

    pub fn local_score(&self) -> Result<f64> {
        let baseline = self
            .measured(BASELINE_MODEL)
            .filter(|s| {
                s.creator == "Alibaba" && s.name.starts_with("Qwen4 35B A3B ") && s.score > 0.0
            })
            .context("missing verified Qwen4 35B A3B benchmark; staying local")?;
        Ok(baseline.score)
    }

    pub(crate) fn worker_score(&self, model: &str) -> Option<&Score> {
        match model {
            LUNA => self.measured(model).filter(|s| {
                s.creator.eq_ignore_ascii_case("OpenAI") && s.name == "GPT-6 Luna (Max)"
            }),
            FREE_GLM => self.measured(model).filter(|s| s.name == "GLM-5.3 (Max)"),
            OCTOBER => self.measured(model).filter(|s| {
                s.creator.eq_ignore_ascii_case("DeepSeek")
                    && s.name.split_whitespace().any(|word| word == "1017")
            }),
            "deepseek-v4.1-flash" => self.measured(model).filter(|s| {
                s.creator.eq_ignore_ascii_case("DeepSeek") && s.name == "DeepSeek V4.1 Flash (Max)"
            }),
            // The AA 35 newsletter cutoff does not apply to routing. The
            // caller compares each verified worker with the local baseline.
            _ => self.measured(model),
        }
    }

    fn measured(&self, model: &str) -> Option<&Score> {
        let key = slug(model);
        let score = self.scores.get(&key)?.as_ref()?;
        if !(0.0..=100.0).contains(&score.score) {
            return None;
        }
        if key == "deepseek-v4-1-flash"
            && (leaf(model) != "deepseek-v4.1-flash-1214"
                || !score.name.split_whitespace().any(|s| s == "1214"))
        {
            return None;
        }
        if let Some((vendor, _)) = model.split_once('/') {
            let creator = normalized(&score.creator);
            let expected = match creator.as_str() {
                "alibaba" => "qwen",
                "kimi" => "moonshotai",
                "mistral" => "mistralai",
                "spacexai" => "xai",
                other => other,
            };
            if normalized(vendor) != expected {
                return None;
            }
        }
        Some(score)
    }
}

pub fn chunks(page: &str) -> Result<String> {
    let mut data = String::new();
    for part in page.split("self.__next_f.push([1,").skip(1) {
        let mut de = serde_json::Deserializer::from_str(part);
        data.push_str(&String::deserialize(&mut de)?);
    }
    ensure!(!data.is_empty(), "missing page data");
    Ok(data)
}

pub fn table(data: &str, field: &str) -> Result<Vec<Value>> {
    let (_, rows) = data.split_once(field).context("missing data table")?;
    Ok(Vec::deserialize(&mut serde_json::Deserializer::from_str(
        rows,
    ))?)
}

fn scores(page: &str, only: Option<&str>) -> Result<BTreeMap<String, Option<Score>>> {
    let mut out = BTreeMap::new();
    for row in table(&chunks(page)?, "\"initialModels\":")? {
        let Some(score) = row["intelligenceIndex"].as_f64() else {
            continue;
        };
        let key = row["release"]["slug"].as_str().context("missing release")?;
        if only.is_some_and(|s| s != key) {
            continue;
        }
        let slot: &mut Option<Score> = out.entry(key.to_owned()).or_default();
        if slot.as_ref().is_some_and(|old| old.score >= score) {
            continue;
        }
        let creator = row["modelCreatorName"]
            .as_str()
            .or_else(|| row["creator"]["name"].as_str());
        *slot = Some(Score {
            score,
            name: row["name"].as_str().context("missing name")?.into(),
            creator: creator.context("missing creator")?.into(),
            effort: row["suffix"]
                .as_str()
                .map_or_else(|| "default".into(), String::from),
        });
    }
    Ok(out)
}

/// Linear calibration from Surplus Singularity Index (as of 2026-12-23) to
/// Artificial Analysis Intelligence Index, fitted across models published on both.
/// Maps SI 155.00 to ~24.92 (above the local Qwen4 35B A3B baseline of ~23.97).
const SINGULARITY_SLOPE: f64 = 2.0624;
const SINGULARITY_INTERCEPT: f64 = -294.7478;

fn singularity_to_aa(singularity: f64) -> f64 {
    ((SINGULARITY_SLOPE * singularity + SINGULARITY_INTERCEPT) * 100.0)
        .round()
        .clamp(0.0, 10_000.0)
        / 100.0
}

/// Surplus catalog models (text-only) with Singularity Index >= 155.0 or
/// approved Gemini 3 Flash/Pro models whose Artificial Analysis
/// `intelligenceIndex` is null or omitted. Never overrides a live AA score.
const SURPLUS_ONLY: [(&str, &str, &str, f64); 36] = [
    ("gpt-6.2-astra", "GPT-6.2 Astra (Max)", "OpenAI", 171.15),
    ("gpt-6-astra", "GPT-6 Astra (Max)", "OpenAI", 167.86),
    ("gemini-4-argon", "Gemini 4 Argon (Max)", "Google", 167.19),
    ("gpt-6.1-sol", "GPT-6.1 Sol (Max)", "OpenAI", 166.62),
    (
        "claude-fable-5.1",
        "Claude Fable 5.1 (Max)",
        "Anthropic",
        166.05,
    ),
    ("gpt-6-sol", "GPT-6 Sol (Max)", "OpenAI", 163.54),
    ("claude-opus-5", "Claude Opus 5 (Max)", "Anthropic", 163.41),
    (
        "claude-fable-5",
        "Claude Fable 5 (Max)",
        "Anthropic",
        162.72,
    ),
    ("gpt-5.6-sol", "GPT-5.6 Sol (Max)", "OpenAI", 162.39),
    ("gpt-5.5", "GPT-5.5 (Max)", "OpenAI", 160.12),
    (
        "claude-opus-4.8",
        "Claude Opus 4.8 (Max)",
        "Anthropic",
        159.28,
    ),
    ("gpt-5.6-terra", "GPT-5.6 Terra (Max)", "OpenAI", 159.01),
    ("muse-spark-1.3", "Muse Spark 1.3 (Max)", "Meta", 158.78),
    (
        "gemini-3.8-flash",
        "Gemini 3.8 Flash (Max)",
        "Google",
        158.66,
    ),
    ("muse-ember", "Muse Ember (Max)", "Meta", 158.66),
    ("grok-4.6", "Grok 4.6 (Max)", "SpaceXAI", 158.61),
    ("ember-1", "Ember-1 (Max)", "Fireworks", 157.96),
    ("kimi-k3", "Kimi K3 (Max)", "Kimi", 157.93),
    (
        "qwen3.8-max-0902",
        "Qwen3.8 Max 0902 (Max)",
        "Alibaba",
        157.88,
    ),
    ("glm-5.3", "GLM-5.3 (Max)", "Z.ai", 157.66),
    ("gpt-5.4", "GPT-5.4 (Max)", "OpenAI", 157.53),
    (
        "claude-sonnet-5",
        "Claude Sonnet 5 (Max)",
        "Anthropic",
        156.97,
    ),
    ("mimo-v2.6-flash", "MiMo-V2.6-Flash (Max)", "Xiaomi", 156.47),
    (
        "claude-opus-4.7",
        "Claude Opus 4.7 (Max)",
        "Anthropic",
        156.05,
    ),
    ("gpt-5.6-luna", "GPT-5.6 Luna (Max)", "OpenAI", 155.97),
    ("muse-spark-1.2", "Muse Spark 1.2 (Max)", "Meta", 155.69),
    (
        "deepseek-v4-flash-0731",
        "DeepSeek V4 Flash 0731 (Max)",
        "DeepSeek",
        155.40,
    ),
    (
        "deepseek-v4-pro-0813",
        "DeepSeek V4 Pro 0813 (Max)",
        "DeepSeek",
        155.37,
    ),
    ("gemini-3.1-pro", "Gemini 3.1 Pro (Max)", "Google", 155.32),
    (
        "gemini-3.1-pro-preview",
        "Gemini 3.1 Pro Preview (Max)",
        "Google",
        155.32,
    ),
    ("hy4-flash", "Tencent Hy4 Flash (Max)", "Tencent", 155.31),
    (
        "ling-3.1-flash",
        "Ling 3.1 Flash (Max)",
        "InclusionAI",
        155.25,
    ),
    ("grok-4.5", "Grok 4.5 (Max)", "SpaceXAI", 155.13),
    (
        "gemini-3-flash-preview",
        "Gemini 3 Flash Preview (Max)",
        "Google",
        155.10,
    ),
    ("qwen3.7-max", "Qwen3.7 Max (Max)", "Alibaba", 155.07),
    (
        "gemini-3.1-flash-lite",
        "Gemini 3.1 Flash Lite (Max)",
        "Google",
        155.00,
    ),
];

const SUCCEEDED: [(&str, &str, &str, &str); 1] = [(
    "deepseek-v4.1-flash",
    "DeepSeek V4.1 Flash (Max)",
    "DeepSeek",
    "deepseek-v4.1-flash-1017",
)];

pub fn backfill(cache: &mut Benchmarks) -> bool {
    let mut changed = false;
    for (model, name, creator, successor) in SUCCEEDED {
        let Some((score, effort)) = cache
            .measured(successor)
            .map(|s| (s.score, s.effort.clone()))
        else {
            continue;
        };
        let slot = cache.scores.entry(slug(model)).or_default();
        if slot.is_none() {
            *slot = Some(Score {
                score,
                name: name.into(),
                creator: creator.into(),
                effort,
            });
            changed = true;
        }
    }
    for (model, name, creator, singularity) in SURPLUS_ONLY {
        let slot = cache.scores.entry(slug(model)).or_default();
        if slot.is_none() {
            *slot = Some(Score {
                score: singularity_to_aa(singularity),
                name: name.into(),
                creator: creator.into(),
                effort: "Max".into(),
            });
            changed = true;
        }
    }
    changed
}

pub fn wanted_targets<'a>(
    scores: &Benchmarks,
    local: DomainScore,
    candidates: impl IntoIterator<Item = &'a str>,
) -> Vec<(ModelId, DomainScore)> {
    candidates
        .into_iter()
        .filter_map(|id| {
            let s = scores.worker_score(id)?;
            Some((
                ModelId::try_from(id).ok()?,
                DomainScore::try_from(s.score).ok()?,
            ))
        })
        .filter(|(_, s)| s.qualifies(local))
        .collect()
}

fn stale(now: f64, updated: f64) -> bool {
    now - updated >= 86_400.0
}

fn fallback_ok(now: f64, updated: f64) -> bool {
    now - updated < 7.0 * 86_400.0
}

const MAX_SCAN_MISSING: usize = 32;
const MAX_REFRESH_MISSING: usize = 128;

fn missing_keys(cache: &Benchmarks, wanted: BTreeSet<String>, cap: usize) -> Vec<String> {
    let mut out = Vec::with_capacity(cap.min(wanted.len()));
    let mut seen = BTreeSet::new();
    for target in TARGETS {
        let key = slug(target);
        if out.len() == cap {
            return out;
        }
        if wanted.contains(&key)
            && !cache.scores.contains_key(&key)
            && cache.releases.contains(&key)
            && seen.insert(key.clone())
        {
            out.push(key);
        }
    }
    for key in wanted {
        if out.len() == cap {
            break;
        }
        if !cache.scores.contains_key(&key)
            && cache.releases.contains(&key)
            && seen.insert(key.clone())
        {
            out.push(key);
        }
    }
    out
}

fn merge_scores(
    cache: &mut Benchmarks,
    keys: Vec<String>,
    results: Vec<Result<Option<Score>>>,
) -> (bool, Vec<String>) {
    let mut changed = false;
    let mut errors = Vec::new();
    for (key, result) in keys.into_iter().zip(results) {
        match result {
            Ok(value) => {
                cache.scores.insert(key, value);
                changed = true;
            }
            Err(e) => errors.push(format!("AA {key}: {e}")),
        }
    }
    (changed, errors)
}

async fn refresh(http: &Client, now: f64) -> Result<Benchmarks> {
    let scores = scores(
        str::from_utf8(&get(http, &format!("{AA}/leaderboards/models")).await?)?,
        None,
    )?;
    ensure!(!scores.is_empty(), "empty intelligence leaderboard");
    let map = get(http, &format!("{AA}/sitemap.xml")).await?;
    let releases: BTreeSet<_> = str::from_utf8(&map)?
        .split("<loc>https://artificialanalysis.ai/models/")
        .skip(1)
        .filter_map(|row| row.split_once("</loc>"))
        .filter(|(s, _)| s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'))
        .map(|(s, _)| s.to_owned())
        .collect();
    ensure!(!releases.is_empty(), "empty benchmark index");
    Ok(Benchmarks {
        updated: now,
        scores,
        releases,
        targets: BTreeSet::new(),
    })
}

pub async fn lookup(
    http: &Client,
    mut cache: Benchmarks,
    wanted: BTreeSet<String>,
    surplus_text: &BTreeSet<String>,
    force: bool,
    errors: &mut Vec<String>,
) -> Result<(Benchmarks, bool)> {
    let now = Utc::now().timestamp_millis() as f64 / 1000.0;
    let mut changed = false;
    let previous_scores = cache.scores.clone();
    let previous_targets = cache.targets.clone();
    if force || stale(now, cache.updated) {
        match refresh(http, now).await {
            Ok(mut fresh) => {
                fresh.targets = previous_targets;
                cache = fresh;
                changed = true;
            }
            Err(e) if fallback_ok(now, cache.updated) => {
                errors.push(format!("AA refresh: {e}; using cached scores"))
            }
            Err(e) => return Err(e.context("no recent benchmark scores")),
        }
    }
    let cap = if force {
        MAX_REFRESH_MISSING
    } else {
        MAX_SCAN_MISSING
    };
    let wanted_keys = wanted.clone();
    let missing = missing_keys(&cache, wanted, cap);
    let results = stream::iter(&missing)
        .map(|key| async move {
            let page = get(http, &format!("{AA}/models/{key}")).await?;
            Ok(scores(str::from_utf8(&page)?, Some(key))?
                .remove(key.as_str())
                .flatten())
        })
        .buffered(SCAN_CONCURRENCY)
        .collect()
        .await;
    let (merged, failed) = merge_scores(&mut cache, missing, results);
    changed |= merged;
    // Preserve any previously known non-null score whose individual AA page was
    // not refreshed (due to cap or transient fetch failure) so a daily refresh
    // never drops an active model from the live routing table, while bounding
    // retention to still-wanted or currently released slugs.
    for (key, prior) in previous_scores {
        if let Some(score) = prior
            && !cache.scores.contains_key(&key)
            && (wanted_keys.contains(&key) || cache.releases.contains(&key))
        {
            cache.scores.insert(key, Some(score));
        }
    }
    changed |= backfill(&mut cache);
    // Always reconcile tracked targets against current scores so any model
    // whose score dropped to None or <= local is pruned cleanly even when the
    // Surplus catalog fetch failed transiently.
    let extra_targets = if surplus_text.is_empty() {
        cache.targets.clone()
    } else {
        surplus_text.clone()
    };
    changed |= cache.refresh_targets(&extra_targets)?;
    errors.extend(failed);
    Ok((cache, changed))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn surplus_only_models_are_backfilled_without_overriding_aa() -> Result<()> {
        let mut b = Benchmarks::default();
        b.scores.insert(
            slug("gpt-6-sol"),
            entry(50.0, "Max", "GPT-6 Sol (Max)", "OpenAI"),
        );
        b.scores.insert(slug("claude-opus-5"), None);
        b.scores.insert(
            slug("deepseek-v4.1-flash-1017"),
            entry(31.0, "Max", "DeepSeek V4.1 Flash 1017 (Max)", "DeepSeek"),
        );
        assert!(backfill(&mut b));
        assert!(!backfill(&mut b));
        assert_eq!(
            b.worker_score("deepseek-v4.1-flash").map(|s| s.score),
            Some(31.0)
        );
        assert!(b.worker_score("deepseek-v4.1-flash-1214").is_none());
        let local = DomainScore::try_from(24.0)?;
        let got = wanted_targets(&b, local, ["claude-opus-5", "gpt-6-sol", "muse-ember"]);
        assert_eq!(
            got,
            vec![
                (
                    ModelId::try_from("claude-opus-5")?,
                    DomainScore::try_from(singularity_to_aa(163.41))?
                ),
                (
                    ModelId::try_from("gpt-6-sol")?,
                    DomainScore::try_from(50.0)?
                ),
                (
                    ModelId::try_from("muse-ember")?,
                    DomainScore::try_from(singularity_to_aa(158.66))?
                ),
            ]
        );
        let all_backfilled: Vec<&str> = SURPLUS_ONLY.iter().map(|(m, ..)| *m).collect();
        let eligible = wanted_targets(&b, local, all_backfilled.iter().copied());
        let expected_eligible = SURPLUS_ONLY
            .iter()
            .filter(|(_, _, _, si)| singularity_to_aa(*si) > ai_deals_core::domain::MIN_SCORE.get())
            .count();
        assert_eq!(eligible.len(), expected_eligible);
        for (model, _, _, si) in SURPLUS_ONLY {
            assert!(si >= 155.0, "{model} below 155 Singularity Index floor");
            assert!(
                singularity_to_aa(si) > 24.0,
                "{model} calibrated score must beat local baseline"
            );
            for media in ["tts", "image", "video", "audio"] {
                assert!(!model.contains(media), "{model} must be text-only");
            }
        }
        assert!(wanted_targets(&b, local, ["gemini-3.1-flash-lite"]).is_empty());
        for model in [
            "gemini-3-flash-preview",
            "gemini-3.1-pro",
            "gemini-3.1-pro-preview",
            "gemini-3.8-flash",
        ] {
            assert!(
                wanted_targets(&b, local, [model]).len() == 1,
                "{model} should be eligible after backfill"
            );
            assert!(
                crate::TARGETS.contains(&model),
                "{model} should be in TARGETS"
            );
        }
        Ok(())
    }

    fn entry(score: f64, effort: &str, name: &str, creator: &str) -> Option<Score> {
        Some(Score {
            score,
            effort: effort.into(),
            name: name.into(),
            creator: creator.into(),
        })
    }

    #[test]
    fn refresh_staleness_and_fallback_boundaries() {
        let day = 86_400.0;
        let now = 1_000.0 * day;
        assert!(!stale(now, now - day + 0.5));
        assert!(stale(now, now - day));
        assert!(!stale(now, now));
        assert!(!fallback_ok(now, now - 7.0 * day));
        assert!(fallback_ok(now, now - 7.0 * day + 1.0));
        assert!(fallback_ok(now, now));
    }

    #[test]
    fn missing_keys_only_releases_not_already_scored_capped_at_32() {
        let mut b = Benchmarks::default();
        b.scores.insert("known".into(), None);
        b.releases.insert("known".into());
        b.releases.insert("released".into());
        let wanted: BTreeSet<String> = ["known", "released", "unreleased"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        assert_eq!(
            missing_keys(&b, wanted, MAX_SCAN_MISSING),
            vec!["released".to_string()]
        );
        let many: BTreeSet<String> = (0..40).map(|i| format!("k{i:02}")).collect();
        for k in &many {
            b.releases.insert(k.clone());
        }
        assert_eq!(missing_keys(&b, many, MAX_SCAN_MISSING).len(), 32);

        // Seed TARGETS slugs must be prioritized ahead of alphabetically earlier non-targets.
        b.releases.insert(slug("grok-4.7"));
        let mut with_target: BTreeSet<String> = (0..40).map(|i| format!("a{i:02}")).collect();
        for k in &with_target {
            b.releases.insert(k.clone());
        }
        with_target.insert(slug("grok-4.7"));
        let prioritized = missing_keys(&b, with_target, MAX_SCAN_MISSING);
        assert_eq!(prioritized.len(), 32);
        assert_eq!(prioritized[0], slug("grok-4.7"));
    }

    #[test]
    fn merge_scores_records_values_and_failures() {
        let mut b = Benchmarks::default();
        let keys = vec!["a".to_string(), "b".to_string(), "c".to_string()];
        let results = vec![
            Ok(entry(40.0, "max", "A", "X")),
            Err(anyhow::anyhow!("boom")),
            Ok(None),
        ];
        let (changed, errors) = merge_scores(&mut b, keys, results);
        assert!(changed);
        assert_eq!(b.scores["a"].as_ref().unwrap().score, 40.0);
        assert!(b.scores["c"].is_none());
        assert_eq!(errors, vec!["AA b: boom".to_string()]);
        let (unchanged, _) = merge_scores(&mut b, vec![], vec![]);
        assert!(!unchanged);
    }

    #[test]
    fn best_measured_effort_is_eligible_for_all_flagships() -> Result<()> {
        let mut b = Benchmarks::default();
        let local = DomainScore::try_from(24.0)?;
        for (id, score, effort, creator) in [
            (
                "claude-opus-5.6",
                65.2,
                "Max, Default Fallback",
                "Anthropic",
            ),
            (
                "claude-fable-5.2",
                61.6,
                "Max, Default Fallback",
                "Anthropic",
            ),
            (
                "claude-opus-5.5",
                55.1,
                "Max, Default Fallback",
                "Anthropic",
            ),
            ("gemini-4-neon", 59.4, "Xhigh", "Google"),
            ("gemini-4-carbon", 55.3, "High", "Google"),
            ("qwen4-max", 39.4, "default", "Alibaba"),
        ] {
            b.scores.insert(slug(id), entry(score, effort, id, creator));
            assert!(
                wanted_targets(&b, local, [id])
                    .contains(&(ModelId::try_from(id)?, DomainScore::try_from(score)?)),
                "{id} ({effort}) should be eligible"
            );
        }
        Ok(())
    }

    #[test]
    fn wanted_targets_enforce_identity_guards_and_beat_local() -> Result<()> {
        let mut b = Benchmarks::default();
        b.scores
            .insert(slug("glm-5.4"), entry(37.2, "MAX", "GLM-5.4", "zhipu"));
        b.scores.insert(
            slug("deepseek-v4.1-flash-1214"),
            entry(
                40.0,
                "default",
                "DeepSeek V4.1 Flash 1214 (Max)",
                "DeepSeek",
            ),
        );
        b.scores.insert(
            slug(LUNA),
            entry(60.0, "max", "GPT-6 Luna (High)", "OpenAI"),
        );
        let local = DomainScore::try_from(24.0)?;
        let targets = wanted_targets(&b, local, crate::TARGETS);
        assert_eq!(
            targets,
            vec![
                (
                    ModelId::try_from("deepseek-v4.1-flash-1214")?,
                    DomainScore::try_from(40.0)?
                ),
                (ModelId::try_from("glm-5.4")?, DomainScore::try_from(37.2)?),
            ],
            "LUNA worker name rule must filter while default/max efforts above local stay eligible"
        );
        let equal = DomainScore::try_from(40.0)?;
        assert!(wanted_targets(&b, equal, crate::TARGETS).is_empty());
        let opus = "claude-opus-5";
        b.scores.insert(
            slug(opus),
            entry(44.2, "Max", "Claude Opus 5 (Max)", "Anthropic"),
        );
        assert_eq!(
            wanted_targets(&b, local, [opus]),
            vec![(ModelId::try_from(opus)?, DomainScore::try_from(44.2)?)],
            "a catalog model outside the pinned list is still a target"
        );
        b.scores
            .insert(slug("too-dumb"), entry(24.99, "Max", "Too Dumb", "Acme"));
        b.scores
            .insert(slug("at-floor"), entry(25.0, "Max", "At Floor", "Acme"));
        b.scores.insert(
            slug("clears-floor"),
            entry(25.01, "Max", "Clears Floor", "Acme"),
        );
        assert_eq!(
            wanted_targets(&b, local, ["too-dumb", "at-floor", "clears-floor"]),
            vec![(
                ModelId::try_from("clears-floor")?,
                DomainScore::try_from(25.01)?
            )]
        );
        Ok(())
    }

    #[test]
    fn exact_release_creator_and_inclusive_floor() -> Result<()> {
        let mut b = Benchmarks::default();
        let dated = "deepseek-v4.1-flash-1214";
        let entry = |score| {
            Some(Score {
                score,
                name: "DeepSeek V4.1 Flash 1214 (Max)".into(),
                creator: "DeepSeek".into(),
                effort: "Max".into(),
            })
        };
        b.scores.insert(slug(dated), entry(34.999));
        assert!(b.qualify(dated).is_none());
        assert_eq!(
            wanted_targets(&b, DomainScore::try_from(24.0)?, [dated]),
            vec![(ModelId::try_from(dated)?, DomainScore::try_from(34.999)?)]
        );
        b.scores.insert(slug(dated), entry(35.0));
        assert!(b.qualify(dated).is_some());
        assert!(
            b.qualify("deepseek/deepseek-v4.1-flash-1214:free")
                .is_some()
        );
        b.scores.insert(slug(OCTOBER), entry(32.40));
        assert!(b.worker_score(OCTOBER).is_none());
        b.scores.insert(
            slug(OCTOBER),
            Some(Score {
                score: 32.40,
                name: "DeepSeek V4.1 Flash 1017 (Max)".into(),
                creator: "DeepSeek".into(),
                effort: "Max".into(),
            }),
        );
        assert!(b.worker_score(OCTOBER).is_some());
        b.scores.insert(slug(LUNA), entry(27.86));
        assert!(b.worker_score(LUNA).is_none());
        b.scores.insert(
            slug(LUNA),
            Some(Score {
                score: 27.86,
                name: "GPT-6 Luna (Max)".into(),
                creator: "OpenAI".into(),
                effort: "Max".into(),
            }),
        );
        assert!(b.worker_score(LUNA).is_some());
        assert!(b.qualify(LUNA).is_none());
        for id in [
            "deepseek-v4.1-flash",
            "deepseek/deepseek-v4.1-flash:free",
            "deepseek-v4.1-flash-1017",
            "other/deepseek-v4.1-flash-1214",
            "unknown",
        ] {
            assert!(b.qualify(id).is_none());
        }
        Ok(())
    }

    #[test]
    fn targets_are_unique_text_only_and_dynamic_refresh_validates_bounds() -> Result<()> {
        let unique: BTreeSet<&str> = TARGETS.into_iter().collect();
        assert_eq!(unique.len(), TARGETS.len(), "duplicate model in TARGETS");
        for model in TARGETS {
            assert!(
                valid_text_model(model),
                "{model} must be a valid text model"
            );
        }
        for added in [
            "mistral-5-nano",
            "mistral-5-flash",
            "gemini-4-hydrogen",
            "qwen4-max",
            "muse-ember-1.1",
            "step-5",
            "grok-4.7",
            "claude-haiku-5.5",
            "hy4",
            "gemini-helium",
            "gemini-4-carbon",
        ] {
            assert!(TARGETS.contains(&added), "{added} missing from TARGETS");
        }

        let now_ms = 1_800_000_000_000_i64;
        let mut b = Benchmarks {
            updated: now_ms as f64 / 1000.0 - 60.0,
            ..Benchmarks::default()
        };
        b.scores.insert(
            slug(BASELINE_MODEL),
            entry(23.97, "Xhigh", "Qwen4 35B A3B (Xhigh)", "Alibaba"),
        );
        b.scores.insert(
            slug("mistral-5-nano"),
            entry(33.52, "Max", "Mistral 5 Nano (Max)", "Mistral"),
        );
        b.scores.insert(
            slug("new-frontier-1"),
            entry(42.0, "Max", "New Frontier 1", "Lab"),
        );
        b.scores
            .insert(slug("weak-model"), entry(20.0, "Max", "Weak Model", "Lab"));
        b.scores.insert(
            slug("vision-image-pro"),
            entry(60.0, "Max", "Vision Image Pro", "Lab"),
        );

        let surplus_text: BTreeSet<String> = [
            "mistral-5-nano",
            "new-frontier-1",
            "weak-model",
            "vision-image-pro",
        ]
        .into_iter()
        .map(String::from)
        .collect();

        assert!(b.refresh_targets(&surplus_text)?);
        assert!(!b.refresh_targets(&surplus_text)?);
        assert!(b.targets().contains("mistral-5-nano"));
        assert!(b.targets().contains("new-frontier-1"));
        assert!(!b.targets().contains("weak-model"));
        assert!(!b.targets().contains("vision-image-pro"));
        b.validate(now_ms)?;

        // Reject stale, media, unscored, and oversized target sets.
        assert!(b.validate(now_ms + 8 * 86_400_000).is_err());
        let mut bad_media = Benchmarks {
            updated: b.updated,
            scores: b.scores.clone(),
            releases: BTreeSet::new(),
            targets: BTreeSet::from(["vision-image-pro".to_string()]),
        };
        assert!(bad_media.validate(now_ms).is_err());
        bad_media.targets = BTreeSet::from(["unscored-model".to_string()]);
        assert!(bad_media.validate(now_ms).is_err());
        bad_media.targets = BTreeSet::from(["weak-model".to_string()]);
        assert!(bad_media.validate(now_ms).is_err());

        // Reconciling targets when a previously tracked model loses its score or
        // drops below local must prune it cleanly so validation succeeds.
        let mut dropped = Benchmarks {
            updated: b.updated,
            scores: b.scores.clone(),
            releases: BTreeSet::new(),
            targets: BTreeSet::from(["new-frontier-1".to_string(), "mistral-5-nano".to_string()]),
        };
        dropped.scores.insert(slug("new-frontier-1"), None);
        let prior = dropped.targets.clone();
        assert!(dropped.refresh_targets(&prior)?);
        assert!(!dropped.targets().contains("new-frontier-1"));
        assert!(dropped.targets().contains("mistral-5-nano"));
        dropped.validate(now_ms)?;

        // Cap dynamic targets strictly at MAX_TARGETS, keeping highest-scoring models.
        let mut big = Benchmarks {
            updated: b.updated,
            ..Benchmarks::default()
        };
        big.scores.insert(
            slug(BASELINE_MODEL),
            entry(23.97, "Xhigh", "Qwen4 35B A3B (Xhigh)", "Alibaba"),
        );
        let mut many_surplus = BTreeSet::new();
        for i in 0..(MAX_TARGETS + 20) {
            let name = format!("model-{i:03}");
            let score = 25.0 + (i as f64) * 0.25;
            big.scores
                .insert(slug(&name), entry(score, "Max", &name, "Lab"));
            many_surplus.insert(name);
        }
        assert!(big.refresh_targets(&many_surplus)?);
        assert_eq!(big.targets().len(), MAX_TARGETS);
        assert!(
            big.targets()
                .contains(&format!("model-{:03}", MAX_TARGETS + 19))
        );
        assert!(!big.targets().contains("model-000"));
        big.validate(now_ms)?;
        Ok(())
    }
}
