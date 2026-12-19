use crate::benchmark::{Benchmarks, wanted_targets};
use crate::{TARGETS, valid};
use ai_deals_core::{
    book::{Heartbeat, Market, Speeds, speeds},
    domain::{CAP, Millis, ModelId, Score},
};
use anyhow::{Context, Result, ensure};
use bytes::{Bytes, BytesMut};
use futures_util::{StreamExt, future::join_all};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    time::Duration,
};

const MAX_PAGE: usize = 12_000_000;
const PAGE_TIMEOUT: Duration = Duration::from_secs(10);
const SPEED_TTL_MS: i64 = 300_000;

pub fn now() -> Millis {
    Millis::new(chrono::Utc::now().timestamp_millis())
}

pub async fn get(http: &reqwest::Client, url: &str) -> Result<Bytes> {
    let send = http.get(url).header("User-Agent", "ai-deals/2.0").send();
    let response = tokio::time::timeout(PAGE_TIMEOUT, send)
        .await??
        .error_for_status()?;
    let mut body = BytesMut::new();
    let mut stream = response.bytes_stream();
    let read = async {
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            ensure!(body.len() + chunk.len() <= MAX_PAGE, "oversized page");
            body.extend_from_slice(&chunk);
        }
        Ok(())
    };
    tokio::time::timeout(PAGE_TIMEOUT, read).await??;
    Ok(body.freeze())
}

pub fn affordable(json: &[u8]) -> Result<BTreeSet<String>> {
    let data: Value = serde_json::from_slice(json)?;
    let rows = data["markets"].as_array().context("missing catalog")?;
    Ok(rows
        .iter()
        .filter(|row| row["media_unit"].is_null())
        .filter(|row| {
            let providers = row["providers"].as_array().into_iter().flatten();
            std::iter::once(*row).chain(providers).any(|r| {
                r["best_output_per_1m"]
                    .as_u64()
                    .is_some_and(|p| p <= CAP.get())
            })
        })
        .filter_map(|row| row["model"].as_str().filter(|s| valid(s)))
        .map(String::from)
        .collect())
}

pub fn candidates(catalog: &BTreeSet<String>) -> BTreeSet<&str> {
    TARGETS
        .into_iter()
        .chain(catalog.iter().map(String::as_str))
        .collect()
}

#[derive(Default)]
pub struct SpeedCache(BTreeMap<String, (Millis, Speeds)>);

impl SpeedCache {
    fn due<'a>(&self, at: Millis, models: &BTreeSet<&'a str>) -> Vec<&'a str> {
        models
            .iter()
            .copied()
            .filter(|m| {
                self.0
                    .get(*m)
                    .is_none_or(|(t, _)| at.since(*t) >= SPEED_TTL_MS)
            })
            .collect()
    }

    fn cached(&self, model: &str, at: Millis) -> Speeds {
        self.0
            .get(model)
            .filter(|(t, _)| at.since(*t) < SPEED_TTL_MS * 3)
            .map(|(_, s)| s.clone())
            .unwrap_or_default()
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
        let pages = join_all(due.iter().map(|m| {
            let url = format!("{base}/api/analytics/performance/{m}");
            async move { get(http, &url).await }
        }))
        .await;
        for (model, page) in due.into_iter().zip(pages) {
            if let Some(parsed) = page.ok().and_then(|p| speeds(&p).ok()) {
                self.0.insert(model.to_owned(), (at, parsed));
            }
        }
    }
}

async fn market(
    http: &reqwest::Client,
    model: ModelId,
    score: Score,
    speeds: Speeds,
    base: &str,
) -> Result<Market> {
    let page = get(http, &format!("{base}/api/markets/{model}")).await?;
    Ok(Market::parse(model, score, &page, &speeds, now())?)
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
    let scores: Benchmarks = serde_json::from_slice(&raw)?;
    let at = now();
    ensure!(
        scores.recent(at.get()),
        "no recent scores; run ai-deals --notify"
    );
    let local = Score::try_from(scores.local_score()?)?;
    let catalog = match get(http, &format!("{base}/api/markets")).await {
        Ok(page) => affordable(&page).unwrap_or_else(|e| {
            eprintln!("Surplus catalog unreadable: {e:#}");
            BTreeSet::new()
        }),
        Err(e) => {
            eprintln!("Surplus catalog unavailable: {e:#}");
            BTreeSet::new()
        }
    };
    let models = candidates(&catalog);
    let wanted = wanted_targets(&scores, local, models.iter().copied());
    let models = wanted.iter().map(|(m, _)| m.as_str()).collect();
    cache.refresh(http, at, base, &models).await;
    let books = join_all(wanted.into_iter().map(|(model, score)| {
        let speeds = cache.cached(model.as_str(), at);
        let name = model.clone();
        let base = base.to_owned();
        async move { (name, market(http, model, score, speeds, &base).await) }
    }))
    .await;
    let markets = books
        .into_iter()
        .filter_map(|(model, r)| r.inspect_err(|e| eprintln!("Skipping {model}: {e:#}")).ok())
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
        let speeds: Speeds = Speeds::from_iter([(
            SellerId::try_from("s1").unwrap(),
            Tps::measured(100.0, 50).unwrap(),
        )]);
        let mut cache = SpeedCache::default();
        cache.0.insert("glm-5.4".into(), (base, speeds.clone()));
        let models = BTreeSet::from(["glm-5.4"]);
        assert!(
            cache
                .due(Millis::new(base.get() + SPEED_TTL_MS), &models)
                .contains(&"glm-5.4")
        );
        assert!(
            !cache
                .due(Millis::new(base.get() + SPEED_TTL_MS - 1), &models)
                .contains(&"glm-5.4")
        );
        assert_eq!(
            cache.cached("glm-5.4", Millis::new(base.get() + SPEED_TTL_MS * 3 - 1)),
            speeds
        );
        assert_eq!(
            cache.cached("glm-5.4", Millis::new(base.get() + SPEED_TTL_MS * 3)),
            Speeds::default()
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
}
