use crate::benchmark::{Benchmarks, wanted_targets};
use crate::elog;
use crate::{
    MAX_TARGETS, TARGETS,
    net::{MAX_PAGE, get},
    valid_text_model,
};
use ai_deals_core::{
    book::{Heartbeat, Market, Speeds, speeds},
    domain::{CAP, Millis, ModelId, Score},
};
use anyhow::{Context, Result, ensure};
use futures_util::{StreamExt, stream};
use serde_json::Value;
use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::Arc,
};

const SPEED_TTL_MS: i64 = 300_000;
const BOOK_CONCURRENCY: usize = 8;
pub const WATCH_PRICE_CEILING: u64 = 100_000;

pub fn now() -> Millis {
    Millis::new(chrono::Utc::now().timestamp_millis())
}

#[derive(Default)]
struct Catalog {
    affordable: BTreeSet<String>,
    prices: BTreeMap<String, u64>,
}

fn parse_catalog(json: &[u8]) -> Result<Catalog> {
    let data: Value = serde_json::from_slice(json)?;
    let rows = data["markets"].as_array().context("missing catalog")?;
    let mut out = Catalog::default();
    for row in rows {
        if !row["media_unit"].is_null() {
            continue;
        }
        let Some(id) = row["model"].as_str().filter(|s| valid_text_model(s)) else {
            continue;
        };
        let providers = row["providers"].as_array().into_iter().flatten();
        let best = std::iter::once(row)
            .chain(providers)
            .filter_map(|r| r["best_output_per_1m"].as_u64())
            .min();
        if let Some(price) = best {
            out.prices
                .entry(id.to_owned())
                .and_modify(|existing| *existing = (*existing).min(price))
                .or_insert(price);
            if price <= CAP.get() {
                out.affordable.insert(id.to_owned());
            }
        }
    }
    Ok(out)
}

pub fn affordable(json: &[u8]) -> Result<BTreeSet<String>> {
    Ok(parse_catalog(json)?.affordable)
}

pub fn candidates(catalog: &BTreeSet<String>) -> BTreeSet<&str> {
    TARGETS
        .into_iter()
        .chain(catalog.iter().map(String::as_str))
        .collect()
}

fn select_candidates<'a>(scores: &'a Benchmarks, catalog: &'a Catalog) -> BTreeSet<&'a str> {
    let mut out: BTreeSet<&'a str> = catalog.affordable.iter().map(String::as_str).collect();
    let watch = TARGETS
        .into_iter()
        .chain(scores.targets().iter().map(String::as_str))
        .filter(|id| valid_text_model(id));
    for model in watch {
        let within_watch = catalog.prices.is_empty()
            || catalog
                .prices
                .get(model)
                .is_none_or(|&price| price <= WATCH_PRICE_CEILING);
        if within_watch {
            out.insert(model);
        }
    }
    out
}

fn prioritize_wanted(wanted: &mut Vec<(ModelId, Score)>, catalog: &Catalog) {
    wanted.sort_by(|(am, ascore), (bm, bscore)| {
        let a_affordable = catalog.affordable.contains(am.as_str());
        let b_affordable = catalog.affordable.contains(bm.as_str());
        b_affordable
            .cmp(&a_affordable)
            .then_with(|| Reverse(*ascore).cmp(&Reverse(*bscore)))
            .then_with(|| am.cmp(bm))
    });
    wanted.truncate(MAX_TARGETS);
}

#[derive(Default)]
pub struct SpeedCache(BTreeMap<String, (Millis, Arc<Speeds>)>);

impl SpeedCache {
    fn due(&self, at: Millis, models: &BTreeSet<&str>) -> Vec<String> {
        models
            .iter()
            .copied()
            .filter(|m| {
                self.0
                    .get(*m)
                    .is_none_or(|(t, _)| !(0..SPEED_TTL_MS).contains(&at.since(*t)))
            })
            .map(String::from)
            .collect()
    }

    fn cached(&self, model: &str, at: Millis) -> Option<&Arc<Speeds>> {
        self.0
            .get(model)
            .filter(|(t, _)| (0..SPEED_TTL_MS * 3).contains(&at.since(*t)))
            .map(|(_, s)| s)
    }

    async fn refresh(
        &mut self,
        http: &reqwest::Client,
        at: Millis,
        base: &str,
        models: &BTreeSet<&str>,
    ) {
        self.0.retain(|m, _| models.contains(m.as_str()));
        let due = self.due(at, models);
        let pages: Vec<(String, Result<bytes::Bytes>)> = stream::iter(due)
            .map(|model| {
                let url = format!("{base}/api/analytics/performance/{model}");
                async move { (model, get(http, &url).await) }
            })
            .buffer_unordered(BOOK_CONCURRENCY)
            .collect()
            .await;
        for (model, page) in pages {
            if let Some(parsed) = page.ok().and_then(|p| speeds(&p).ok()) {
                self.0.insert(model, (at, Arc::new(parsed)));
            }
        }
    }
}

async fn market(
    http: &reqwest::Client,
    model: ModelId,
    score: Score,
    speeds: &Speeds,
    base: &str,
) -> Result<Market> {
    let page = get(http, &format!("{base}/api/markets/{model}")).await?;
    Ok(Market::parse(model, score, &page, speeds, now())?)
}

pub async fn poll(
    http: &reqwest::Client,
    dir: &Path,
    cache: &mut SpeedCache,
    base: &str,
) -> Result<Heartbeat> {
    let raw = tokio::fs::read(dir.join("benchmarks.json"))
        .await
        .context("reading benchmarks")?;
    ensure!(raw.len() <= MAX_PAGE, "oversized benchmarks");
    let scores = serde_json::from_slice(&raw)?;
    with_scores(http, &scores, cache, base).await
}

pub(crate) async fn with_scores(
    http: &reqwest::Client,
    scores: &Benchmarks,
    cache: &mut SpeedCache,
    base: &str,
) -> Result<Heartbeat> {
    let at = now();
    ensure!(
        scores.recent(at.get()),
        "no recent scores; run billion-token-router --notify"
    );
    let local = Score::try_from(scores.local_score()?)?;
    let catalog = match get(http, &format!("{base}/api/markets")).await {
        Ok(page) => parse_catalog(&page).unwrap_or_else(|e| {
            elog!("Surplus catalog unreadable: {e:#}");
            Catalog::default()
        }),
        Err(e) => {
            elog!("Surplus catalog unavailable: {e:#}");
            Catalog::default()
        }
    };
    let models = select_candidates(scores, &catalog);
    let mut wanted = wanted_targets(scores, local, models.iter().copied());
    prioritize_wanted(&mut wanted, &catalog);
    let models = wanted.iter().map(|(m, _)| m.as_str()).collect();
    cache.refresh(http, at, base, &models).await;
    let empty = Arc::new(Speeds::new());
    let lookup = now();
    let jobs: Vec<(ModelId, Score, Arc<Speeds>)> = wanted
        .into_iter()
        .map(|(model, score)| {
            let speeds = cache
                .cached(model.as_str(), lookup)
                .map_or_else(|| Arc::clone(&empty), Arc::clone);
            (model, score, speeds)
        })
        .collect();
    let books: Vec<(ModelId, Result<Market>)> = stream::iter(jobs)
        .map(|(model, score, speeds)| {
            let name = model.clone();
            async move { (name, market(http, model, score, &speeds, base).await) }
        })
        .buffer_unordered(BOOK_CONCURRENCY)
        .collect()
        .await;
    let markets = books
        .into_iter()
        .filter_map(|(model, r)| r.inspect_err(|e| elog!("Skipping {model}: {e:#}")).ok())
        .collect();
    Ok(Heartbeat::new(at, local, markets))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ai_deals_core::domain::{SellerId, Tps};

    #[test]
    fn speed_cache_due_and_expiry_boundaries() {
        let base = Millis::new(1_000_000);
        let speeds = Arc::new(Speeds::from_iter([(
            SellerId::try_from("s1").unwrap(),
            Tps::measured(100.0, 50).unwrap(),
        )]));
        let mut cache = SpeedCache::default();
        cache
            .0
            .insert("glm-5.4".into(), (base, Arc::clone(&speeds)));
        let models = BTreeSet::from(["glm-5.4"]);
        assert!(cache.cached("glm-5.4", base.after(-1)).is_none());
        assert_eq!(cache.due(base.after(-1), &models), ["glm-5.4"]);
        assert!(
            cache
                .due(Millis::new(base.get() + SPEED_TTL_MS), &models)
                .iter()
                .any(|m| m == "glm-5.4")
        );
        assert!(
            !cache
                .due(Millis::new(base.get() + SPEED_TTL_MS - 1), &models)
                .iter()
                .any(|m| m == "glm-5.4")
        );
        assert_eq!(
            cache.cached("glm-5.4", Millis::new(base.get() + SPEED_TTL_MS * 3 - 1)),
            Some(&speeds)
        );
        assert_eq!(
            cache.cached("glm-5.4", Millis::new(base.get() + SPEED_TTL_MS * 3)),
            None
        );
    }

    #[test]
    fn catalog_admits_text_models_with_any_ask_within_the_cap() {
        let page = serde_json::json!({"markets":[
            {"model":"claude-opus-5","media_unit":null,"best_output_per_1m":3_946_850,
             "providers":[{"best_output_per_1m":50_000}]},
            {"model":"gpt-6-sol","media_unit":null,"best_output_per_1m":50_001},
            {"model":"glm-5.4","media_unit":null,"best_output_per_1m":50_000},
            {"model":"embed","media_unit":"1M tokens","best_output_per_1m":0},
            {"model":"","media_unit":null,"best_output_per_1m":0}
        ]});
        let got = affordable(page.to_string().as_bytes()).unwrap();
        assert_eq!(
            got.iter().map(String::as_str).collect::<Vec<_>>(),
            ["claude-opus-5", "glm-5.4"]
        );
        let all = candidates(&got);
        assert!(all.contains("claude-opus-5") && TARGETS.iter().all(|t| all.contains(t)));
    }

    #[test]
    fn select_candidates_uses_dynamic_targets_and_skips_far_over_budget_books() {
        let scores: Benchmarks = serde_json::from_value(serde_json::json!({
            "updated": 1.0,
            "scores": {},
            "targets": ["dynamic-cheap", "dynamic-expensive", "dynamic-missing-from-summary"]
        }))
        .unwrap();
        let page = serde_json::json!({"markets":[
            {"model":"dynamic-cheap","media_unit":null,"best_output_per_1m":35_000},
            {"model":"dynamic-expensive","media_unit":null,"best_output_per_1m":5_000_000},
            {"model":"flash-bargain","media_unit":null,"best_output_per_1m":15_000},
            {"model":"claude-opus-5.6","media_unit":null,"best_output_per_1m":12_000_000},
            {"model":"gemini-tts-preview","media_unit":null,"best_output_per_1m":1_000}
        ]});
        let cat = parse_catalog(page.to_string().as_bytes()).unwrap();
        let picked = select_candidates(&scores, &cat);
        assert!(picked.contains("dynamic-cheap"));
        assert!(picked.contains("flash-bargain"));
        assert!(picked.contains("dynamic-missing-from-summary"));
        assert!(!picked.contains("dynamic-expensive"));
        assert!(!picked.contains("claude-opus-5.6"));
        assert!(!picked.contains("gemini-tts-preview"));

        // When catalog summary is unavailable, fall back to full seed + dynamic target sets.
        let empty_catalog = Catalog::default();
        let fallback = select_candidates(&scores, &empty_catalog);
        assert!(fallback.contains("claude-opus-5.6"));
        assert!(fallback.contains("dynamic-expensive"));
    }

    #[test]
    fn duplicate_catalog_rows_keep_lowest_price_and_affordable_outranks_watch_only() {
        let page = serde_json::json!({"markets":[
            {"model":"dup-model","media_unit":null,"best_output_per_1m":15_000},
            {"model":"dup-model","media_unit":null,"best_output_per_1m":5_000_000}
        ]});
        let cat = parse_catalog(page.to_string().as_bytes()).unwrap();
        assert_eq!(cat.prices.get("dup-model"), Some(&15_000));
        assert!(cat.affordable.contains("dup-model"));

        let mut wanted = Vec::new();
        for i in 0..(MAX_TARGETS + 5) {
            wanted.push((
                ModelId::try_from(format!("watch-{i:03}")).unwrap(),
                Score::try_from(80.0 - (i as f64) * 0.1).unwrap(),
            ));
        }
        wanted.push((
            ModelId::try_from("dup-model").unwrap(),
            Score::try_from(25.0).unwrap(),
        ));
        prioritize_wanted(&mut wanted, &cat);
        assert_eq!(wanted.len(), MAX_TARGETS);
        assert_eq!(wanted[0].0.as_str(), "dup-model");
    }
}
