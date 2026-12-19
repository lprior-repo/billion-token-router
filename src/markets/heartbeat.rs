use crate::TARGETS;
use crate::benchmark::Benchmarks;
use ai_deals_core::{
    book::{Heartbeat, Market, Speeds, speeds},
    domain::{Millis, ModelId, Score},
};
use anyhow::{Context, Result, ensure};
use bytes::{Bytes, BytesMut};
use futures_util::{StreamExt, future::join_all};
use std::{collections::BTreeMap, path::Path, time::Duration};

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

#[derive(Default)]
pub struct SpeedCache(BTreeMap<&'static str, (Millis, Speeds)>);

impl SpeedCache {
    async fn refresh(&mut self, http: &reqwest::Client, at: Millis, base: &str) {
        let due: Vec<&'static str> = TARGETS
            .into_iter()
            .filter(|m| {
                self.0
                    .get(m)
                    .is_none_or(|(t, _)| at.since(*t) >= SPEED_TTL_MS)
            })
            .collect();
        let pages = join_all(due.iter().map(|m| {
            let url = format!("{base}/api/analytics/performance/{m}");
            async move { get(http, &url).await }
        }))
        .await;
        for (model, page) in due.into_iter().zip(pages) {
            if let Some(parsed) = page.ok().and_then(|p| speeds(&p).ok()) {
                self.0.insert(model, (at, parsed));
            }
        }
    }

    fn get(&self, model: &str) -> Speeds {
        self.0
            .get(model)
            .map(|(_, s)| s.clone())
            .unwrap_or_default()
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
    cache.refresh(http, at, base).await;
    let wanted: Vec<(ModelId, Score)> = TARGETS
        .into_iter()
        .filter_map(|id| {
            let s = scores
                .worker_score(id)
                .filter(|b| b.effort.eq_ignore_ascii_case("max"))?;
            Some((ModelId::try_from(id).ok()?, Score::try_from(s.score).ok()?))
        })
        .filter(|(_, s)| *s > local)
        .collect();
    let books = join_all(wanted.into_iter().map(|(model, score)| {
        let speeds = cache.get(model.as_str());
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
