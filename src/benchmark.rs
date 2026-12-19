use crate::{
    load,
    net::{SCAN_CONCURRENCY, get},
    save,
};
use anyhow::{Context, Result, ensure};
use chrono::Utc;
use futures_util::{StreamExt, stream};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

use crate::{FLOOR, FREE_GLM, LUNA, OCTOBER};
use ai_deals_core::domain::{LOCAL_MODEL, ModelId, Score as DomainScore};

const AA: &str = "https://artificialanalysis.ai";

#[derive(Serialize, Deserialize)]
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

    pub fn qualify(&self, model: &str) -> Option<&Score> {
        self.measured(model).filter(|entry| entry.score >= FLOOR)
    }

    pub fn local_score(&self) -> Result<f64> {
        let baseline = self
            .measured(LOCAL_MODEL)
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

const SURPLUS_TO_AA: f64 = 3.2;
const SURPLUS_ONLY: [(&str, &str, &str, f64); 4] = [
    ("claude-opus-5", "Claude Opus 5 (Max)", "Anthropic", 44.2),
    ("gpt-6-sol", "GPT-6 Sol (Max)", "OpenAI", 44.1),
    ("muse-spark-1.3", "Muse Spark 1.3 (Max)", "Meta", 36.6),
    ("muse-ember", "Muse Ember (Max)", "Meta", 36.1),
];

const SUCCEEDED: [(&str, &str, &str, &str); 1] = [(
    "deepseek-v4.1-flash",
    "DeepSeek V4.1 Flash (Max)",
    "DeepSeek",
    "deepseek-v4.1-flash-1017",
)];

fn backfill(cache: &mut Benchmarks) -> bool {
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
    for (model, name, creator, surplus) in SURPLUS_ONLY {
        let slot = cache.scores.entry(slug(model)).or_default();
        if slot.is_none() {
            *slot = Some(Score {
                score: surplus - SURPLUS_TO_AA,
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
            let s = scores.worker_score(id).filter(|b| {
                b.effort
                    .split(',')
                    .next()
                    .is_some_and(|e| e.trim().eq_ignore_ascii_case("max"))
            })?;
            Some((
                ModelId::try_from(id).ok()?,
                DomainScore::try_from(s.score).ok()?,
            ))
        })
        .filter(|(_, s)| *s > local)
        .collect()
}

fn stale(now: f64, updated: f64) -> bool {
    now - updated >= 86_400.0
}

fn fallback_ok(now: f64, updated: f64) -> bool {
    now - updated < 7.0 * 86_400.0
}

fn missing_keys(cache: &Benchmarks, wanted: BTreeSet<String>) -> Vec<String> {
    wanted
        .into_iter()
        .filter(|k| !cache.scores.contains_key(k) && cache.releases.contains(k))
        .take(32)
        .collect()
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
    })
}

pub async fn lookup(
    http: &Client,
    dir: &Path,
    wanted: BTreeSet<String>,
    errors: &mut Vec<String>,
) -> Result<Benchmarks> {
    let mut cache: Benchmarks = load(dir, "benchmarks.json")?;
    let now = Utc::now().timestamp_millis() as f64 / 1000.0;
    let mut changed = false;
    if stale(now, cache.updated) {
        match refresh(http, now).await {
            Ok(fresh) => {
                cache = fresh;
                changed = true;
            }
            Err(e) if fallback_ok(now, cache.updated) => {
                errors.push(format!("AA refresh: {e}; using cached scores"))
            }
            Err(e) => return Err(e.context("no recent benchmark scores")),
        }
    }
    let missing = missing_keys(&cache, wanted);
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
    changed |= backfill(&mut cache);
    errors.extend(failed);
    if changed {
        save(dir, "benchmarks.json", &cache)?;
    }
    Ok(cache)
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
                    DomainScore::try_from(41.0)?
                ),
                (
                    ModelId::try_from("gpt-6-sol")?,
                    DomainScore::try_from(50.0)?
                ),
                (
                    ModelId::try_from("muse-ember")?,
                    DomainScore::try_from(36.1 - SURPLUS_TO_AA)?
                ),
            ]
        );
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
        assert_eq!(missing_keys(&b, wanted), vec!["released".to_string()]);
        let many: BTreeSet<String> = (0..40).map(|i| format!("k{i:02}")).collect();
        for k in &many {
            b.releases.insert(k.clone());
        }
        assert_eq!(missing_keys(&b, many).len(), 32);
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
    fn annotated_max_effort_is_eligible_for_flagship_models() -> Result<()> {
        let mut b = Benchmarks::default();
        let local = DomainScore::try_from(24.0)?;
        for (id, score) in [("claude-fable-5.2", 61.6), ("claude-opus-5.5", 55.1)] {
            b.scores.insert(
                slug(id),
                entry(score, "Max, Default Fallback", id, "Anthropic"),
            );
            assert!(
                wanted_targets(&b, local, crate::TARGETS)
                    .contains(&(ModelId::try_from(id)?, DomainScore::try_from(score)?))
            );
        }
        Ok(())
    }

    #[test]
    fn wanted_targets_need_max_effort_above_local() -> Result<()> {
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
            vec![(ModelId::try_from("glm-5.4")?, DomainScore::try_from(37.2)?)],
            "LUNA worker name rule and default effort must filter"
        );
        let equal = DomainScore::try_from(37.2)?;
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
}
