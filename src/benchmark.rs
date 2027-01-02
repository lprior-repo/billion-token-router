#[path = "benchmark/api.rs"]
mod api;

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

const ASTRA: &str = "gpt-6.3-astra";

#[derive(Default, Serialize, Deserialize)]
#[serde(from = "CachedBenchmarks")]
pub struct Benchmarks {
    updated: f64,
    scores: BTreeMap<String, Option<Score>>,
    releases: BTreeSet<String>,
    targets: BTreeSet<String>,
    aa_only: bool,
    #[serde(skip)]
    migrated: bool,
}

#[derive(Deserialize)]
struct CachedBenchmarks {
    #[serde(default)]
    aa_only: bool,
    updated: f64,
    scores: BTreeMap<String, Option<Score>>,
    #[serde(default)]
    releases: BTreeSet<String>,
    #[serde(default)]
    targets: BTreeSet<String>,
}

impl From<CachedBenchmarks> for Benchmarks {
    fn from(mut cache: CachedBenchmarks) -> Self {
        let mut removed = BTreeSet::new();
        if !cache.aa_only {
            cache.scores.retain(|key, row| {
                if row.as_ref().is_some_and(|s| legacy_estimate(key, s)) {
                    removed.insert(key.clone());
                    return false;
                }
                true
            });
            cache.targets.retain(|id| !removed.contains(&slug(id)));
        }
        Self {
            updated: cache.updated,
            scores: cache.scores,
            releases: cache.releases,
            targets: cache.targets,
            aa_only: true,
            migrated: !removed.is_empty(),
        }
    }
}

fn legacy_estimate(key: &str, row: &Score) -> bool {
    if key == "deepseek-v4-1-flash-0910" {
        return row.name == "DeepSeek V4.1 Flash (Max)" && row.creator == "DeepSeek";
    }
    if row.effort != "Max" {
        return false;
    }
    let (name, creator, value) = match key {
        "gpt-6-2-astra" => ("GPT-6.2 Astra (Max)", "OpenAI", 58.23),
        "gpt-6-astra" => ("GPT-6 Astra (Max)", "OpenAI", 51.45),
        "gemini-4-argon" => ("Gemini 4 Argon (Max)", "Google", 50.06),
        "gpt-6-1-sol" => ("GPT-6.1 Sol (Max)", "OpenAI", 48.89),
        "claude-fable-5-1" => ("Claude Fable 5.1 (Max)", "Anthropic", 47.71),
        "gpt-6-sol" => ("GPT-6 Sol (Max)", "OpenAI", 42.54),
        "claude-opus-5" => ("Claude Opus 5 (Max)", "Anthropic", 42.27),
        "claude-fable-5" => ("Claude Fable 5 (Max)", "Anthropic", 40.85),
        "gpt-5-6-sol" => ("GPT-5.6 Sol (Max)", "OpenAI", 40.17),
        "gpt-5-5" => ("GPT-5.5 (Max)", "OpenAI", 35.48),
        "claude-opus-4-8" => ("Claude Opus 4.8 (Max)", "Anthropic", 33.75),
        "gpt-5-6-terra" => ("GPT-5.6 Terra (Max)", "OpenAI", 33.19),
        "muse-spark-1-3" => ("Muse Spark 1.3 (Max)", "Meta", 32.72),
        "gemini-3-8-flash" => ("Gemini 3.8 Flash (Max)", "Google", 32.47),
        "muse-ember" => ("Muse Ember (Max)", "Meta", 32.47),
        "grok-4-6" => ("Grok 4.6 (Max)", "SpaceXAI", 32.37),
        "ember-1" => ("Ember-1 (Max)", "Fireworks", 31.03),
        "kimi-k3" => ("Kimi K3 (Max)", "Kimi", 30.97),
        "qwen3-8-max-0902" => ("Qwen3.8 Max 0902 (Max)", "Alibaba", 30.86),
        "glm-5-3" => ("GLM-5.3 (Max)", "Z.ai", 30.41),
        "gpt-5-4" => ("GPT-5.4 (Max)", "OpenAI", 30.14),
        "claude-sonnet-5" => ("Claude Sonnet 5 (Max)", "Anthropic", 28.99),
        "mimo-v2-6-flash" => ("MiMo-V2.6-Flash (Max)", "Xiaomi", 27.96),
        "claude-opus-4-7" => ("Claude Opus 4.7 (Max)", "Anthropic", 27.09),
        "gpt-5-6-luna" => ("GPT-5.6 Luna (Max)", "OpenAI", 26.92),
        "muse-spark-1-2" => ("Muse Spark 1.2 (Max)", "Meta", 26.35),
        "deepseek-v4-flash-0731" => ("DeepSeek V4 Flash 0731 (Max)", "DeepSeek", 25.75),
        "deepseek-v4-pro-0813" => ("DeepSeek V4 Pro 0813 (Max)", "DeepSeek", 25.69),
        "gemini-3-1-pro" => ("Gemini 3.1 Pro (Max)", "Google", 25.58),
        "gemini-3-1-pro-preview" => ("Gemini 3.1 Pro Preview (Max)", "Google", 25.58),
        "hy4-flash" => ("Tencent Hy4 Flash (Max)", "Tencent", 25.56),
        "ling-3-1-flash" => ("Ling 3.1 Flash (Max)", "InclusionAI", 25.44),
        "grok-4-5" => ("Grok 4.5 (Max)", "SpaceXAI", 25.19),
        "gemini-3-flash-preview" => ("Gemini 3 Flash Preview (Max)", "Google", 25.13),
        "qwen3-7-max" => ("Qwen3.7 Max (Max)", "Alibaba", 25.07),
        "gemini-3-1-flash-lite" => ("Gemini 3.1 Flash Lite (Max)", "Google", 24.92),
        _ => return false,
    };
    let old_value = match key {
        "claude-opus-5" => 41.0,
        "gpt-6-sol" => 40.9,
        "muse-spark-1-3" => 33.4,
        "muse-ember" => 32.9,
        _ => value,
    };
    row.name == name
        && row.creator == creator
        && (row.score == value || (row.score - old_value).abs() < 1e-12)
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
        "hy4-flash" => "tencent-hy4-flash".into(),
        "devstral-2-123b" => "devstral-2".into(),
        "nvidia-nemotron-3-5-lightning-30b-a3b" => "nemotron-3-5-lightning".into(),
        "nvidia-nemotron-3-super-120b" => "nvidia-nemotron-3-super-120b-a12b".into(),
        "gemma-4-26b-a4b-it" => "gemma-4-26b-a4b".into(),
        "openai-gpt-oss-120b" => "gpt-oss-120b".into(),
        "openai-gpt-oss-20b" => "gpt-oss-20b".into(),
        other => other.replace('.', "-"),
    }
}

/// Temporary marketplace ratings for routing only, never AA measurements.
pub fn provisional_score(model: &str) -> Option<f64> {
    crate::policy::current().temporary_score(model)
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
        self.validate_with(now_ms, &crate::policy::current())
    }

    pub fn validate_with(&self, now_ms: i64, _policy: &crate::policy::Policy) -> Result<()> {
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
            // Persisted targets are reconciled against the current policy by
            // refresh_targets_with. In particular, an old provisional target
            // remains valid cache data after its override is removed, but has
            // no routing score and cannot be selected until then.
            if self.scores.get(&slug(model)).is_some_and(Option::is_some) {
                let score = self
                    .worker_score(model)
                    .with_context(|| format!("invalid tracked model {model}"))?;
                let parsed = DomainScore::try_from(score.score)?;
                ensure!(
                    parsed.qualifies(local),
                    "tracked model {model} does not clear the routing floor"
                );
            }
        }
        Ok(())
    }

    pub fn refresh_targets(&mut self, surplus_text: &BTreeSet<String>) -> Result<bool> {
        self.refresh_targets_with(surplus_text, &crate::policy::current())
    }

    pub fn refresh_targets_with(
        &mut self,
        surplus_text: &BTreeSet<String>,
        policy: &crate::policy::Policy,
    ) -> Result<bool> {
        let local = DomainScore::try_from(self.local_score()?)?;
        let pool: BTreeSet<&str> = TARGETS
            .into_iter()
            .chain(surplus_text.iter().map(String::as_str))
            .collect();
        let mut ranked = wanted_targets_with(self, local, pool, policy);
        ranked.sort_by(|(am, ascore), (bm, bscore)| {
            let a_astra = policy.prefer_astra && am.as_str() == ASTRA;
            let b_astra = policy.prefer_astra && bm.as_str() == ASTRA;
            b_astra
                .cmp(&a_astra)
                .then_with(|| Reverse(*ascore).cmp(&Reverse(*bscore)))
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

    pub fn routing_score(&self, model: &str) -> Option<f64> {
        self.routing_score_with(model, &crate::policy::current())
    }

    pub fn routing_score_with(&self, model: &str, policy: &crate::policy::Policy) -> Option<f64> {
        self.worker_score(model).map(|s| s.score).or_else(|| {
            let rating = policy.temporary_score(model)?;
            self.scores
                .get(&slug(model))
                .is_none_or(Option::is_none)
                .then_some(rating)
        })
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
        let Some(score) = row["intelligenceIndex"]
            .as_f64()
            .filter(|s| (0.0..=100.0).contains(s))
        else {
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

fn eligible(score: DomainScore, local: DomainScore, policy: &crate::policy::Policy) -> bool {
    score > local && score.get() >= policy.minimum_score
}

pub fn wanted_targets<'a>(
    scores: &Benchmarks,
    local: DomainScore,
    candidates: impl IntoIterator<Item = &'a str>,
) -> Vec<(ModelId, DomainScore)> {
    wanted_targets_with(scores, local, candidates, &crate::policy::current())
}

pub fn wanted_targets_with<'a>(
    scores: &Benchmarks,
    local: DomainScore,
    candidates: impl IntoIterator<Item = &'a str>,
    policy: &crate::policy::Policy,
) -> Vec<(ModelId, DomainScore)> {
    candidates
        .into_iter()
        .filter(|id| policy.allows(id) && valid_text_model(id))
        .filter_map(|id| {
            let s = DomainScore::try_from(scores.routing_score_with(id, policy)?).ok()?;
            Some((ModelId::try_from(id).ok()?, s))
        })
        .filter(|(_, s)| eligible(*s, local, policy))
        .collect()
}

fn stale(now: f64, updated: f64) -> bool {
    now - updated >= 25.0 * 3600.0
}

fn fallback_ok(now: f64, updated: f64) -> bool {
    (0.0..7.0 * 86_400.0).contains(&(now - updated))
}

const MAX_SCAN_MISSING: usize = 32;
const MAX_REFRESH_MISSING: usize = 128;

fn missing_keys(cache: &Benchmarks, wanted: BTreeSet<String>, cap: usize) -> Vec<String> {
    let mut out = Vec::with_capacity(cap.min(wanted.len()));
    let mut seen = BTreeSet::new();
    for target in [BASELINE_MODEL, ASTRA].into_iter().chain(TARGETS) {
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

async fn leaderboard(http: &Client) -> Result<BTreeMap<String, Option<Score>>> {
    let scores = scores(
        str::from_utf8(&get(http, &format!("{AA}/leaderboards/models")).await?)?,
        None,
    )?;
    ensure!(!scores.is_empty(), "empty intelligence leaderboard");
    Ok(scores)
}

async fn sitemap(http: &Client) -> Result<BTreeSet<String>> {
    let map = get(http, &format!("{AA}/sitemap.xml")).await?;
    let releases: BTreeSet<_> = str::from_utf8(&map)?
        .split("<loc>https://artificialanalysis.ai/models/")
        .skip(1)
        .filter_map(|row| row.split_once("</loc>"))
        .filter(|(s, _)| s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'))
        .map(|(s, _)| s.to_owned())
        .collect();
    ensure!(!releases.is_empty(), "empty benchmark index");
    Ok(releases)
}

fn combine(
    api: Option<Benchmarks>,
    board: Result<BTreeMap<String, Option<Score>>>,
    releases: Result<BTreeSet<String>>,
    now: f64,
    errors: &mut Vec<String>,
) -> Result<Benchmarks> {
    let Some(mut fresh) = api else {
        return Ok(Benchmarks {
            scores: board?,
            releases: releases?,
            updated: now,
            aa_only: true,
            ..Benchmarks::default()
        });
    };
    match board {
        Ok(rows) => {
            for (key, row) in rows {
                if fresh.scores.len() == MAX_SCORES {
                    break;
                }
                fresh.scores.entry(key).or_insert(row);
            }
        }
        Err(e) => errors.push(format!("AA leaderboard: {e}")),
    }
    match releases {
        Ok(keys) => fresh.releases.extend(keys),
        Err(e) => errors.push(format!("AA sitemap: {e}")),
    }
    Ok(fresh)
}

pub async fn lookup(
    http: &Client,
    mut cache: Benchmarks,
    wanted: BTreeSet<String>,
    surplus_text: &BTreeSet<String>,
    force: bool,
    errors: &mut Vec<String>,
) -> Result<(Benchmarks, bool)> {
    let now_ms = Utc::now().timestamp_millis();
    let now = now_ms as f64 / 1000.0;
    let targets = if surplus_text.is_empty() {
        cache.targets.clone()
    } else {
        surplus_text.clone()
    };
    if !force && !cache.migrated && !stale(now, cache.updated) && cache.validate(now_ms).is_ok() {
        let changed = supplement(http, &mut cache, wanted, MAX_SCAN_MISSING, errors).await;
        let targets_changed = cache.refresh_targets(&targets)?;
        return Ok((cache, changed || targets_changed));
    }
    let mut primary = None;
    if force && let Some(key) = crate::serve::artificial_analysis_key().await {
        match api::refresh(&key, now_ms, &targets).await {
            Ok(fresh) => primary = Some(fresh),
            Err(e) => errors.push(format!("AA API refresh: {e}; using public AA fallback")),
        }
    }
    let (board, releases) = tokio::join!(leaderboard(http), sitemap(http));
    let mut fresh = combine(primary, board, releases, now, errors);
    if let Ok(b) = &mut fresh {
        let cap = if force {
            MAX_REFRESH_MISSING
        } else {
            MAX_SCAN_MISSING
        };
        supplement(http, b, wanted, cap, errors).await;
    }
    finish_refresh(fresh, cache, &targets, now_ms, errors)
}

fn finish_refresh(
    fresh: Result<Benchmarks>,
    mut cache: Benchmarks,
    targets: &BTreeSet<String>,
    now_ms: i64,
    errors: &mut Vec<String>,
) -> Result<(Benchmarks, bool)> {
    let now = now_ms as f64 / 1000.0;
    let refreshed = fresh.and_then(|mut b| {
        b.refresh_targets(targets)?;
        b.validate(now_ms)?;
        Ok(b)
    });
    match refreshed {
        Ok(b) => Ok((b, true)),
        Err(e) if fallback_ok(now, cache.updated) && cache.validate(now_ms).is_ok() => {
            errors.push(format!("AA refresh: {e}; using cached scores"));
            let changed = cache.refresh_targets(targets)?;
            let migrated = std::mem::take(&mut cache.migrated);
            Ok((cache, migrated || changed))
        }
        Err(e) => Err(e.context("no recent benchmark scores")),
    }
}

async fn supplement(
    http: &Client,
    cache: &mut Benchmarks,
    wanted: BTreeSet<String>,
    cap: usize,
    errors: &mut Vec<String>,
) -> bool {
    let missing = missing_keys(
        cache,
        wanted,
        cap.min(MAX_SCORES.saturating_sub(cache.scores.len())),
    );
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
    let (merged, failed) = merge_scores(cache, missing, results);
    errors.extend(failed);
    merged
}

#[cfg(test)]
#[path = "benchmark/tests.rs"]
mod refresh_tests;

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(score: f64, effort: &str, name: &str, creator: &str) -> Option<Score> {
        Some(Score {
            score,
            effort: effort.into(),
            name: name.into(),
            creator: creator.into(),
        })
    }

    #[test]
    fn legacy_estimates_are_purged_before_selection_and_aa_lookup() -> Result<()> {
        let mut cache: Benchmarks = serde_json::from_value(serde_json::json!({
            "updated": 1800000000,
            "scores": {
                "gpt-6-2-astra": entry(58.23, "Max", "GPT-6.2 Astra (Max)", "OpenAI"),
                "gpt-6-sol": entry(40.9, "Max", "GPT-6 Sol (Max)", "OpenAI"),
                "deepseek-v4-1-flash-0910": entry(31.0, "High", "DeepSeek V4.1 Flash (Max)", "DeepSeek"),
                "deepseek-v4-1-flash-1017": entry(31.0, "High", "DeepSeek V4.1 Flash 1017 (Max)", "DeepSeek"),
                "claude-opus-5": entry(44.2, "Max", "Claude Opus 5 (Max)", "Anthropic")
            },
            "releases": ["gpt-6-2-astra"],
            "targets": ["gpt-6.2-astra", "gpt-6-sol", "deepseek-v4.1-flash", "claude-opus-5"]
        }))?;
        assert!(cache.migrated);
        assert_eq!(cache.scored_count(), 2);
        assert_eq!(cache.targets, BTreeSet::from(["claude-opus-5".into()]));
        assert!(cache.qualify("openai/gpt-6.2-astra").is_none());
        assert!(cache.worker_score("deepseek-v4.1-flash").is_none());
        assert!(cache.worker_score(OCTOBER).is_some());
        let key = slug("gpt-6.2-astra");
        let missing = missing_keys(&cache, BTreeSet::from([key.clone()]), 1);
        assert_eq!(missing, std::slice::from_ref(&key));
        let data = serde_json::json!({"initialModels": [
            {"release":{"slug":"gpt-6-2-astra"},"name":"GPT-6.2 Astra (Max)","suffix":"Max","modelCreatorName":"OpenAI","intelligenceIndex":58.23},
            {"release":{"slug":"gpt-6-3-astra"},"intelligenceIndex":null}
        ]});
        let page = format!(
            "self.__next_f.push([1,{}])",
            serde_json::to_string(&data.to_string())?
        );
        let mut measured = scores(&page, None)?;
        assert_eq!(measured.len(), 1);
        let (changed, errors) = merge_scores(
            &mut cache,
            missing,
            vec![Ok(measured.remove(&key).flatten())],
        );
        assert!(changed && errors.is_empty());
        let saved: Benchmarks = serde_json::from_slice(&serde_json::to_vec(&cache)?)?;
        assert!(!saved.migrated);
        assert_eq!(
            saved.worker_score("gpt-6.2-astra").map(|s| s.score),
            Some(58.23)
        );
        assert!(saved.worker_score(ASTRA).is_none());
        Ok(())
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
        b.releases.extend(TARGETS.map(slug));
        assert_eq!(missing_keys(&b, b.releases.clone(), 1), [slug(ASTRA)]);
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
            vec![
                (ModelId::try_from("at-floor")?, DomainScore::try_from(25.0)?),
                (
                    ModelId::try_from("clears-floor")?,
                    DomainScore::try_from(25.01)?
                )
            ]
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

        // Reject stale, media, below-local, and oversized target sets.
        assert!(b.validate(now_ms + 8 * 86_400_000).is_err());
        let mut bad_media = Benchmarks {
            updated: b.updated,
            scores: b.scores.clone(),
            targets: BTreeSet::from(["vision-image-pro".to_string()]),
            ..Benchmarks::default()
        };
        assert!(bad_media.validate(now_ms).is_err());
        bad_media.targets = BTreeSet::from(["unscored-model".to_string()]);
        bad_media.validate(now_ms)?;
        assert!(
            wanted_targets(
                &bad_media,
                DomainScore::try_from(23.97)?,
                ["unscored-model"]
            )
            .is_empty()
        );
        bad_media.targets = BTreeSet::from(["weak-model".to_string()]);
        assert!(bad_media.validate(now_ms).is_err());

        // Reconciling targets when a previously tracked model loses its score or
        // drops below local must prune it cleanly so validation succeeds.
        let mut dropped = Benchmarks {
            updated: b.updated,
            scores: b.scores.clone(),
            targets: BTreeSet::from(["new-frontier-1".to_string(), "mistral-5-nano".to_string()]),
            ..Benchmarks::default()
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
        assert!(!big.targets().contains(ASTRA));
        big.scores.insert(
            slug(ASTRA),
            entry(25.01, "Max", "GPT-6.3 Astra (Max)", "OpenAI"),
        );
        assert!(big.refresh_targets(&many_surplus)?);
        assert!(big.targets().contains(ASTRA));
        assert_eq!(big.targets().len(), MAX_TARGETS);
        big.validate(now_ms)?;
        Ok(())
    }
}
