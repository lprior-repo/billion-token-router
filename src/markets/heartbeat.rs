use crate::benchmark::{Benchmarks, wanted_targets_with};
use crate::elog;
use crate::policy::Policy;
use crate::{
    MAX_TARGETS, TARGETS,
    net::{MAX_PAGE, get},
    valid_text_model,
};
use ai_deals_core::{
    book::{Heartbeat, Market, Speeds, is_astra_63, speeds, usd_to_micro},
    core::WINDOW,
    domain::{CAP, MAIN_CAP, Millis, ModelId, Score},
};
use anyhow::{Context, Result, ensure};
use futures_util::{StreamExt, stream};
use serde_json::Value;
use std::{
    borrow::Cow,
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

impl Catalog {
    fn record(&mut self, id: &str, price: u64) {
        self.prices
            .entry(id.to_owned())
            .and_modify(|existing| *existing = (*existing).min(price))
            .or_insert(price);
        if price <= CAP.get() {
            self.affordable.insert(id.to_owned());
        }
    }
}

fn surplus_id(model: &str) -> Cow<'_, str> {
    if !model.starts_with("claude-") {
        return Cow::Borrowed(model);
    }
    let Some((prefix, minor)) = model.rsplit_once('-') else {
        return Cow::Borrowed(model);
    };
    let Some((_, major)) = prefix.rsplit_once('-') else {
        return Cow::Borrowed(model);
    };
    if major.is_empty()
        || !(1..=2).contains(&minor.len())
        || !major.bytes().all(|b| b.is_ascii_digit())
        || !minor.bytes().all(|b| b.is_ascii_digit())
    {
        return Cow::Borrowed(model);
    }
    Cow::Owned(format!("{prefix}.{minor}"))
}

fn surplus_policy_allows(policy: &Policy, model: &str) -> bool {
    let canonical = surplus_id(model);
    policy.allows(model)
        && policy
            .exclusions
            .iter()
            .all(|excluded| surplus_id(excluded).as_ref() != canonical.as_ref())
}

fn parse_unused_catalog(json: &[u8]) -> Result<Catalog> {
    let rows: Vec<Value> = serde_json::from_slice(json)?;
    let mut catalog = Catalog::default();
    for row in rows {
        let Some(id) = row["id"].as_str().filter(|s| valid_text_model(s)) else {
            continue;
        };
        if row["contextTokens"]
            .as_u64()
            .is_none_or(|n| n < u64::from(WINDOW))
        {
            continue;
        }
        if let Some(price) = row["bestOutputPricePerM"]
            .as_number()
            .and_then(usd_to_micro)
        {
            catalog.record(id, price.get());
        }
    }
    Ok(catalog)
}

async fn unused_catalog(http: &reqwest::Client, base: &str) -> Result<Catalog> {
    let page = get(http, &format!("{base}/api/v1/marketplace?sort=price")).await?;
    parse_unused_catalog(&page)
}

pub async fn unused_text(http: &reqwest::Client, base: &str) -> Result<BTreeSet<String>> {
    Ok(unused_catalog(http, base)
        .await?
        .prices
        .into_keys()
        .collect())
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
        let id = surplus_id(id);
        let providers = row["providers"].as_array().into_iter().flatten();
        let best = std::iter::once(row)
            .chain(providers)
            .filter_map(|r| r["best_output_per_1m"].as_u64())
            .min();
        if let Some(price) = best {
            out.record(id.as_ref(), price);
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

fn watch_models(scores: &Benchmarks) -> impl Iterator<Item = &str> {
    TARGETS
        .into_iter()
        .chain(scores.targets().iter().map(String::as_str))
        .filter(|id| valid_text_model(id))
}

fn within_watch(catalog: &Catalog, model: &str, ceiling: u64) -> bool {
    catalog.prices.is_empty()
        || catalog
            .prices
            .get(model)
            .is_none_or(|&price| price <= ceiling)
}

fn select_candidates<'a>(scores: &'a Benchmarks, catalog: &'a Catalog) -> BTreeSet<&'a str> {
    let mut out: BTreeSet<&'a str> = catalog.affordable.iter().map(String::as_str).collect();
    for model in watch_models(scores) {
        if within_watch(catalog, model, WATCH_PRICE_CEILING) {
            out.insert(model);
        }
    }
    out
}

fn select_surplus_candidates(scores: &Benchmarks, catalog: &Catalog) -> BTreeSet<String> {
    let mut out: BTreeSet<String> = catalog
        .affordable
        .iter()
        .map(|id| surplus_id(id).into_owned())
        .collect();
    for model in watch_models(scores) {
        let model = surplus_id(model);
        if within_watch(catalog, model.as_ref(), WATCH_PRICE_CEILING) {
            out.insert(model.into_owned());
        }
    }
    out
}

fn select_main_candidates<'a>(scores: &'a Benchmarks, catalog: &'a Catalog) -> BTreeSet<&'a str> {
    let mut out: BTreeSet<&'a str> = catalog
        .prices
        .iter()
        .filter(|(_, price)| **price <= MAIN_CAP.get())
        .map(|(id, _)| id.as_str())
        .collect();
    for model in watch_models(scores) {
        if within_watch(catalog, model, MAIN_CAP.get()) {
            out.insert(model);
        }
    }
    out
}

fn select_surplus_main_candidates(scores: &Benchmarks, catalog: &Catalog) -> BTreeSet<String> {
    let mut out: BTreeSet<String> = catalog
        .prices
        .iter()
        .filter(|(_, price)| **price <= MAIN_CAP.get())
        .map(|(id, _)| surplus_id(id).into_owned())
        .collect();
    for model in watch_models(scores) {
        let model = surplus_id(model);
        if within_watch(catalog, model.as_ref(), MAIN_CAP.get()) {
            out.insert(model.into_owned());
        }
    }
    out
}

fn wanted_main<'a>(
    scores: &Benchmarks,
    local: Score,
    candidates: impl IntoIterator<Item = &'a str>,
    policy: &Policy,
) -> Vec<(ModelId, Score)> {
    candidates
        .into_iter()
        .filter(|id| policy.allows(id) && valid_text_model(id))
        .filter_map(|id| {
            let score = Score::try_from(scores.routing_score_with(id, policy)?).ok()?;
            Some((ModelId::try_from(id).ok()?, score))
        })
        .filter(|(_, score)| *score > local && score.get() >= policy.main.minimum_score)
        .collect()
}

fn prioritize_wanted(wanted: &mut Vec<(ModelId, Score)>, catalog: &Catalog) {
    wanted.sort_by(|(am, ascore), (bm, bscore)| {
        let a_affordable = catalog.affordable.contains(am.as_str());
        let b_affordable = catalog.affordable.contains(bm.as_str());
        b_affordable
            .cmp(&a_affordable)
            .then_with(|| is_astra_63(bm).cmp(&is_astra_63(am)))
            .then_with(|| Reverse(*ascore).cmp(&Reverse(*bscore)))
            .then_with(|| am.cmp(bm))
    });
    wanted.truncate(MAX_TARGETS);
}

fn prioritize_main(wanted: &mut Vec<(ModelId, Score)>, catalog: &Catalog, policy: &Policy) {
    wanted.sort_by(|(am, ascore), (bm, bscore)| {
        let cap = policy.main.maximum_output_price.get();
        let a_affordable = catalog
            .prices
            .get(am.as_str())
            .is_some_and(|price| *price <= cap);
        let b_affordable = catalog
            .prices
            .get(bm.as_str())
            .is_some_and(|price| *price <= cap);
        let a_astra = policy.main.prefer_astra && is_astra_63(am);
        let b_astra = policy.main.prefer_astra && is_astra_63(bm);
        b_affordable
            .cmp(&a_affordable)
            .then_with(|| b_astra.cmp(&a_astra))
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

pub async fn poll(
    http: &reqwest::Client,
    dir: &Path,
    cache: &mut SpeedCache,
    base: &str,
) -> Result<Heartbeat> {
    poll_venues(http, dir, cache, base, None).await
}

pub async fn poll_venues(
    http: &reqwest::Client,
    dir: &Path,
    cache: &mut SpeedCache,
    base: &str,
    unused: Option<&str>,
) -> Result<Heartbeat> {
    poll_venues_at(http, dir, cache, base, unused, None).await
}

pub(crate) async fn poll_venues_at(
    http: &reqwest::Client,
    dir: &Path,
    cache: &mut SpeedCache,
    base: &str,
    unused: Option<&str>,
    unused_at: Option<Millis>,
) -> Result<Heartbeat> {
    let raw = tokio::fs::read(dir.join("benchmarks.json"))
        .await
        .context("reading benchmarks")?;
    ensure!(raw.len() <= MAX_PAGE, "oversized benchmarks");
    let scores = serde_json::from_slice(&raw)?;
    with_scores_venues_at(http, &scores, cache, base, unused, unused_at).await
}

pub async fn with_scores_venues(
    http: &reqwest::Client,
    scores: &Benchmarks,
    cache: &mut SpeedCache,
    base: &str,
    unused: Option<&str>,
) -> Result<Heartbeat> {
    with_scores_venues_at(http, scores, cache, base, unused, None).await
}

pub(crate) async fn with_scores_venues_at(
    http: &reqwest::Client,
    scores: &Benchmarks,
    cache: &mut SpeedCache,
    base: &str,
    unused: Option<&str>,
    unused_at: Option<Millis>,
) -> Result<Heartbeat> {
    let policy = crate::policy::current();
    with_scores_venues_using(http, scores, cache, base, unused, unused_at, &policy).await
}

async fn with_scores_venues_using(
    http: &reqwest::Client,
    scores: &Benchmarks,
    cache: &mut SpeedCache,
    base: &str,
    unused: Option<&str>,
    unused_at: Option<Millis>,
    policy: &Policy,
) -> Result<Heartbeat> {
    let at = now();
    ensure!(
        scores.recent(at.get()),
        "no recent scores; run billion-token-router --notify"
    );
    let local = Score::try_from(scores.local_score()?)?;
    let surplus = surplus_markets(http, scores, policy, cache, base, at, local);
    let sets = match unused {
        Some(unused) => {
            let (mut sets, other) = tokio::join!(
                bounded_poll("Surplus", surplus),
                bounded_poll(
                    "Unused",
                    unused_markets(http, scores, policy, unused, unused_at.unwrap_or(at), local)
                ),
            );
            sets.extend(other);
            sets
        }
        None => surplus.await,
    };
    Ok(finish_heartbeat(at, local, sets, policy))
}

#[derive(Default)]
struct MarketSets {
    auto: Vec<Market>,
    main: Vec<Market>,
}

impl MarketSets {
    fn extend(&mut self, other: Self) {
        self.auto.extend(other.auto);
        self.main.extend(other.main);
    }
}

#[derive(Clone, Copy)]
struct Fetch {
    score: Score,
    auto: bool,
    main: bool,
}

fn fetch_jobs(auto: Vec<(ModelId, Score)>, main: Vec<(ModelId, Score)>) -> Vec<(ModelId, Fetch)> {
    let mut jobs: BTreeMap<ModelId, Fetch> = BTreeMap::new();
    for (model, score) in auto {
        jobs.entry(model)
            .or_insert(Fetch {
                score,
                auto: false,
                main: false,
            })
            .auto = true;
    }
    for (model, score) in main {
        jobs.entry(model)
            .or_insert(Fetch {
                score,
                auto: false,
                main: false,
            })
            .main = true;
    }
    jobs.into_iter().collect()
}

fn collect_sets(books: Vec<(Option<Market>, Option<Market>)>) -> MarketSets {
    let mut sets = MarketSets::default();
    for (auto, main) in books {
        sets.auto.extend(auto);
        sets.main.extend(main);
    }
    sets
}

fn finish_heartbeat(at: Millis, local: Score, sets: MarketSets, policy: &Policy) -> Heartbeat {
    Heartbeat::with_policy_revision(at, local, sets.auto, policy.into(), policy.revision())
        .with_main(sets.main, policy.main_routing_policy())
}

async fn bounded_poll<T: Default>(venue: &str, poll: impl Future<Output = T>) -> T {
    match tokio::time::timeout(std::time::Duration::from_secs(25), poll).await {
        Ok(output) => output,
        Err(_) => {
            elog!("{venue} poll timed out");
            T::default()
        }
    }
}

async fn unused_markets(
    http: &reqwest::Client,
    scores: &Benchmarks,
    policy: &Policy,
    base: &str,
    at: Millis,
    local: Score,
) -> MarketSets {
    let catalog = match unused_catalog(http, base).await {
        Ok(catalog) => catalog,
        Err(e) => {
            elog!("Unused catalog unavailable: {e:#}");
            return MarketSets::default();
        }
    };
    let models = select_candidates(scores, &catalog);
    let mut auto = wanted_targets_with(
        scores,
        local,
        models
            .into_iter()
            .filter(|id| catalog.prices.contains_key(*id)),
        policy,
    );
    prioritize_wanted(&mut auto, &catalog);
    let models = select_main_candidates(scores, &catalog);
    let mut main = wanted_main(
        scores,
        local,
        models
            .into_iter()
            .filter(|id| catalog.prices.contains_key(*id)),
        policy,
    );
    prioritize_main(&mut main, &catalog, policy);
    let books: Vec<(Option<Market>, Option<Market>)> = stream::iter(fetch_jobs(auto, main))
        .map(|(model, fetch)| async move {
            let name = model.clone();
            let page = get(http, &format!("{base}/api/v1/marketplace/{model}")).await;
            match page {
                Ok(page) => {
                    let auto = fetch
                        .auto
                        .then(|| Market::parse_unused(model.clone(), fetch.score, &page, at))
                        .and_then(|result| {
                            result
                                .inspect_err(|e| elog!("Skipping unused/{name}: {e:#}"))
                                .ok()
                        });
                    let main = fetch
                        .main
                        .then(|| Market::parse_unused_main(model.clone(), fetch.score, &page, at))
                        .and_then(|result| {
                            result
                                .inspect_err(|e| elog!("Skipping main-unused/{name}: {e:#}"))
                                .ok()
                        });
                    (auto, main)
                }
                Err(e) => {
                    elog!("Skipping unused/{name}: {e:#}");
                    (None, None)
                }
            }
        })
        .buffer_unordered(BOOK_CONCURRENCY)
        .collect()
        .await;
    collect_sets(books)
}

async fn surplus_markets(
    http: &reqwest::Client,
    scores: &Benchmarks,
    policy: &Policy,
    cache: &mut SpeedCache,
    base: &str,
    at: Millis,
    local: Score,
) -> MarketSets {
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
    let models = select_surplus_candidates(scores, &catalog);
    let mut auto = wanted_targets_with(
        scores,
        local,
        models
            .iter()
            .map(String::as_str)
            .filter(|id| surplus_policy_allows(policy, id)),
        policy,
    );
    prioritize_wanted(&mut auto, &catalog);
    let models = select_surplus_main_candidates(scores, &catalog);
    let mut main = wanted_main(
        scores,
        local,
        models
            .iter()
            .map(String::as_str)
            .filter(|id| surplus_policy_allows(policy, id)),
        policy,
    );
    prioritize_main(&mut main, &catalog, policy);
    let jobs = fetch_jobs(auto, main);
    let models: BTreeSet<&str> = jobs.iter().map(|(model, _)| model.as_str()).collect();
    cache.refresh(http, at, base, &models).await;
    let empty = Arc::new(Speeds::new());
    let lookup = now();
    let jobs: Vec<(ModelId, Fetch, Arc<Speeds>)> = jobs
        .into_iter()
        .map(|(model, fetch)| {
            let speeds = cache
                .cached(model.as_str(), lookup)
                .map_or_else(|| Arc::clone(&empty), Arc::clone);
            (model, fetch, speeds)
        })
        .collect();
    let books: Vec<(Option<Market>, Option<Market>)> = stream::iter(jobs)
        .map(|(model, fetch, speeds)| async move {
            let name = model.clone();
            let page = get(http, &format!("{base}/api/markets/{model}")).await;
            match page {
                Ok(page) => {
                    let parsed_at = now();
                    let auto = fetch
                        .auto
                        .then(|| {
                            Market::parse(model.clone(), fetch.score, &page, &speeds, parsed_at)
                        })
                        .and_then(|result| {
                            result.inspect_err(|e| elog!("Skipping {name}: {e:#}")).ok()
                        });
                    let main = fetch
                        .main
                        .then(|| {
                            Market::parse_main(
                                model.clone(),
                                fetch.score,
                                &page,
                                &speeds,
                                parsed_at,
                            )
                        })
                        .and_then(|result| {
                            result
                                .inspect_err(|e| elog!("Skipping main/{name}: {e:#}"))
                                .ok()
                        });
                    (auto, main)
                }
                Err(e) => {
                    elog!("Skipping {name}: {e:#}");
                    (None, None)
                }
            }
        })
        .buffer_unordered(BOOK_CONCURRENCY)
        .collect()
        .await;
    collect_sets(books)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ai_deals_core::domain::{SellerId, Tps};

    #[test]
    fn both_catalogs_exclude_vision_models_even_at_text_prices() {
        let ids = [
            "qwen3-vl-235b-a22b-instruct",
            "qwen2.5-VL",
            "palmyra-vision-7b",
            "nemotron-3-5-super-vl",
            "deepseek-v4-flash-vision-exp",
            "InternVL3.5-78B",
            "lab_VLM_instruct",
            "deepseek.OcR.2",
            "claude-sonnet-5.6",
            "gpt-6.3-astra",
            "revision-coder",
            "devlab-socrates",
        ];
        let rows = ids.map(|id| {
            serde_json::json!({
                "id": id, "contextTokens": WINDOW, "bestOutputPricePerM": 0.01,
                "model": id, "best_output_per_1m": 10_000,
            })
        });
        let unused = parse_unused_catalog(&serde_json::to_vec(&rows).unwrap()).unwrap();
        let surplus =
            parse_catalog(serde_json::json!({"markets": rows}).to_string().as_bytes()).unwrap();
        let expected = BTreeSet::from([
            "claude-sonnet-5.6".into(),
            "gpt-6.3-astra".into(),
            "revision-coder".into(),
            "devlab-socrates".into(),
        ]);
        for catalog in [unused, surplus] {
            assert_eq!(catalog.affordable, expected);
            assert!(catalog.prices.keys().eq(expected.iter()));
        }
    }

    #[test]
    fn unused_catalog_checks_window_text_and_exact_price() {
        let catalog = parse_unused_catalog(
            br#"[
            {"id":"cheap","contextTokens":131072,"bestOutputPricePerM":0.05},
            {"id":"cheap","contextTokens":131072,"bestOutputPricePerM":1},
            {"id":"watch","contextTokens":131072,"bestOutputPricePerM":0.05000001},
            {"id":"tiny","contextTokens":131071,"bestOutputPricePerM":0.01},
            {"id":"image-model","contextTokens":131072,"bestOutputPricePerM":0.01},
            {"id":"../other","contextTokens":131072,"bestOutputPricePerM":0.01},
            {"id":"invalid","contextTokens":131072,"bestOutputPricePerM":-1}
        ]"#,
        )
        .unwrap();
        assert_eq!(catalog.affordable, BTreeSet::from(["cheap".into()]));
        assert_eq!(
            catalog.prices,
            BTreeMap::from([("cheap".into(), 50_000), ("watch".into(), 50_001)])
        );
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_venue_returns_before_books_expire() {
        let start = tokio::time::Instant::now();
        let markets: Vec<Market> = bounded_poll("stalled", std::future::pending()).await;
        assert!(markets.is_empty());
        assert_eq!(start.elapsed(), std::time::Duration::from_secs(25));
    }

    #[tokio::test]
    async fn concurrent_unused_discovery_survives_surplus_failure() {
        use axum::{
            Json, Router,
            http::{StatusCode, Uri},
            routing::get,
        };
        use serde_json::json;
        let gate = Arc::new(tokio::sync::Barrier::new(2));
        let surplus = gate.clone();
        let app = Router::new()
            .route("/api/markets", get(move || async move {
                surplus.wait().await;
                StatusCode::SERVICE_UNAVAILABLE
            }))
            .route("/api/v1/marketplace", get(move |uri: Uri| async move {
                gate.wait().await;
                assert_eq!(uri.query(), Some("sort=price"));
                Json(json!([{"id":"new-frontier-1","contextTokens":131072,"bestOutputPricePerM":0.04}]))
            }))
            .route("/api/v1/marketplace/new-frontier-1", get(|| async {
                Json(json!({"model":{"id":"new-frontier-1","contextTokens":131072},
                    "offers":[{"id":"s1","inputPricePerM":0.01,"outputPricePerM":0.04,"availableTokens":500000}]}))
            }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let scores = serde_json::from_value(json!({
            "updated": now().get() / 1000,
            "scores": {
                "qwen4-35b-a3b":{"score":23.97,"effort":"Xhigh","name":"Qwen4 35B A3B (Xhigh)","creator":"Alibaba"},
                "new-frontier-1":{"score":42.0,"effort":"Max","name":"New Frontier 1","creator":"Lab"}
            }
        })).unwrap();
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let mut cache = SpeedCache::default();
        let policy = crate::policy::current();
        let beat = tokio::select! {
            _ = axum::serve(listener, app) => panic!("test server stopped"),
            result = tokio::time::timeout(std::time::Duration::from_secs(3), with_scores_venues_using(&http, &scores, &mut cache, &base, Some(&base), None, &policy)) => result.unwrap().unwrap(),
        };
        assert_eq!(beat.policy_revision(), policy.revision());
        assert_eq!(
            beat.policy(),
            &ai_deals_core::book::RoutingPolicy::from(policy.as_ref())
        );
        assert_eq!(beat.markets().len(), 1);
        assert_eq!(beat.markets()[0].model.as_str(), "new-frontier-1");
        assert_eq!(beat.markets()[0].book, beat.at);
        assert_eq!(
            beat.markets()[0].venue,
            ai_deals_core::domain::Venue::UnusedMarket
        );
    }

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
    fn surplus_claude_version_aliases_are_canonical() {
        for (model, expected) in [
            ("claude-haiku-5-5", "claude-haiku-5.5"),
            ("claude-haiku-5.5", "claude-haiku-5.5"),
            ("claude-haiku-5-55", "claude-haiku-5.55"),
        ] {
            assert_eq!(surplus_id(model).as_ref(), expected);
        }
        for model in [
            "claude-haiku-5-5-20261101",
            "claude-haiku-5-123",
            "claude-haiku-5-5-preview",
            "gpt-6-3-astra",
        ] {
            assert_eq!(surplus_id(model).as_ref(), model);
        }
    }

    #[test]
    fn surplus_claude_benchmark_and_policy_accept_both_spellings() {
        const HYPHEN: &str = "claude-haiku-5-5";
        const DOTTED: &str = "claude-haiku-5.5";
        let spellings = [HYPHEN, DOTTED];
        let scores: Benchmarks = serde_json::from_value(serde_json::json!({
            "updated": 1.0,
            "scores": {
                "qwen4-35b-a3b":{"score":23.97,"effort":"Xhigh","name":"Qwen4 35B A3B (Xhigh)","creator":"Alibaba"},
                "claude-haiku-5-5":{"score":42.0,"effort":"Max","name":"Claude Haiku 5.5 (Max)","creator":"Anthropic"}
            },
            "targets": [HYPHEN, DOTTED]
        }))
        .unwrap();
        let catalog = parse_catalog(
            serde_json::json!({"markets":[
                {"model":HYPHEN,"media_unit":null,"best_output_per_1m":10_000}
            ]})
            .to_string()
            .as_bytes(),
        )
        .unwrap();
        assert_eq!(
            catalog
                .prices
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            [DOTTED]
        );
        assert_eq!(
            catalog
                .affordable
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            [DOTTED]
        );
        let local = Score::try_from(scores.local_score().unwrap()).unwrap();
        let policy = Policy::default();
        for model in spellings {
            let wanted = wanted_targets_with(&scores, local, [model], &policy);
            assert_eq!(wanted.len(), 1);
            assert_eq!(wanted[0].1.get(), 42.0);
            let mut excluded = Policy::default();
            excluded.exclusions.insert(model.into());
            for candidate in spellings {
                assert!(!surplus_policy_allows(&excluded, candidate));
            }
        }
        let models = select_surplus_candidates(&scores, &catalog);
        let aliases: BTreeSet<&str> = models
            .iter()
            .map(String::as_str)
            .filter(|id| id.starts_with("claude-haiku-5"))
            .collect();
        assert_eq!(aliases, BTreeSet::from([DOTTED]));
        let wanted = wanted_targets_with(
            &scores,
            local,
            models
                .iter()
                .map(String::as_str)
                .filter(|id| surplus_policy_allows(&policy, id)),
            &policy,
        );
        let haiku: Vec<_> = wanted
            .iter()
            .filter(|(model, _)| model.as_str().starts_with("claude-haiku-5"))
            .collect();
        assert_eq!(haiku.len(), 1);
        assert_eq!(haiku[0].0.as_str(), DOTTED);
        assert_eq!(haiku[0].1.get(), 42.0);
        let main_models = select_surplus_main_candidates(&scores, &catalog);
        let main = wanted_main(
            &scores,
            local,
            main_models
                .iter()
                .map(String::as_str)
                .filter(|id| surplus_policy_allows(&policy, id)),
            &policy,
        );
        assert!(
            main.iter()
                .any(|(model, score)| model.as_str() == DOTTED && score.get() == 42.0)
        );
        assert!(!main.iter().any(|(model, _)| model.as_str() == HYPHEN));
    }

    #[test]
    fn affordable_astra_survives_target_limit_but_watch_only_astra_does_not_displace_affordable_models()
     {
        let mut catalog = Catalog::default();
        let mut wanted = Vec::new();
        for i in 0..MAX_TARGETS {
            let name = format!("cheap-{i:03}");
            catalog.affordable.insert(name.clone());
            wanted.push((
                ModelId::try_from(name).unwrap(),
                Score::try_from(80.0).unwrap(),
            ));
        }
        let astra = "gpt-6.3-astra";
        wanted.push((
            ModelId::try_from(astra).unwrap(),
            Score::try_from(1.0).unwrap(),
        ));
        let mut watch_only = wanted.clone();
        prioritize_wanted(&mut watch_only, &catalog);
        assert!(watch_only.iter().all(|(model, _)| model.as_str() != astra));

        catalog.affordable.insert(astra.into());
        prioritize_wanted(&mut wanted, &catalog);
        assert_eq!(wanted.len(), MAX_TARGETS);
        assert_eq!(wanted[0].0.as_str(), astra);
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
