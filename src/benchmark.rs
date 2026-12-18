use crate::{Http, load, save};
use anyhow::{Context, Result, ensure};
use chrono::Utc;
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

use ai_deals::{FLOOR, FREE_GLM, LOCAL_MODEL, LUNA, OCTOBER};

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

    pub(crate) fn local_score(&self) -> Result<f64> {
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
            _ => self.qualify(model),
        }
    }

    fn measured(&self, model: &str) -> Option<&Score> {
        let key = slug(model);
        let score = self.scores.get(&key)?.as_ref()?;
        if !(0.0..=100.0).contains(&score.score) {
            return None;
        }
        // The undated marketplace ID is an older build, unlike AA's undated slug.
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

// Decode only the JSON payloads, never run scripts supplied by a site.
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

fn refresh(http: &Http, now: f64) -> Result<Benchmarks> {
    let scores = scores(&http.get(&format!("{AA}/leaderboards/models"))?, None)?;
    ensure!(!scores.is_empty(), "empty intelligence leaderboard");
    let map = http.get(&format!("{AA}/sitemap.xml"))?;
    let releases: BTreeSet<_> = map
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

pub fn lookup(
    http: &Http,
    dir: &Path,
    wanted: BTreeSet<String>,
    errors: &mut Vec<String>,
) -> Result<Benchmarks> {
    let mut cache: Benchmarks = load(dir, "benchmarks.json")?;
    let now = Utc::now().timestamp_millis() as f64 / 1000.0;
    let mut changed = false;
    if now - cache.updated >= 86400.0 {
        match refresh(http, now) {
            Ok(fresh) => {
                cache = fresh;
                changed = true;
            }
            Err(e) if now - cache.updated < 7.0 * 86400.0 => {
                errors.push(format!("AA refresh: {e}; using cached scores"))
            }
            Err(e) => return Err(e.context("no recent benchmark scores")),
        }
    }
    let missing: Vec<_> = wanted
        .into_iter()
        .filter(|k| !cache.scores.contains_key(k) && cache.releases.contains(k))
        .take(32)
        .collect();
    let results: Vec<_> = missing
        .par_iter()
        .map(|key| {
            http.get(&format!("{AA}/models/{key}"))
                .and_then(|page| scores(&page, Some(key)))
        })
        .collect();
    for (key, result) in missing.into_iter().zip(results) {
        match result {
            Ok(mut data) => {
                let value = data.remove(&key).flatten();
                cache.scores.insert(key, value);
                changed = true;
            }
            Err(e) => errors.push(format!("AA {key}: {e}")),
        }
    }
    if changed {
        save(dir, "benchmarks.json", &cache)?;
    }
    Ok(cache)
}

#[cfg(test)]
mod tests {
    use super::*;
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
        assert!(b.worker_score(dated).is_none());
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
