use super::{AA, Benchmarks, MAX_SCORES, Score};
use crate::net::{self, MAX_PAGE, PAGE_TIMEOUT};
use anyhow::{Result, anyhow, ensure};
use reqwest::{Client, Request, header::HeaderValue};
use serde::Deserialize;
use std::collections::BTreeSet;

const MAX_PAGES: usize = 25;

#[derive(Deserialize)]
struct Page {
    intelligence_index_version: f64,
    pagination: Pagination,
    data: Vec<Model>,
}

#[derive(Deserialize)]
struct Pagination {
    page: usize,
    page_size: usize,
    total_pages: usize,
    has_more: bool,
}

#[derive(Deserialize)]
struct Model {
    slug: String,
    name: String,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    model_creator: Option<Creator>,
    evaluations: Evaluations,
}

#[derive(Deserialize)]
struct Creator {
    name: String,
}

#[derive(Deserialize)]
struct Evaluations {
    #[serde(deserialize_with = "Deserialize::deserialize")]
    artificial_analysis_intelligence_index: Option<f64>,
}

fn request(http: &Client, key: &str, page: usize) -> Result<Request> {
    ensure!(!key.trim().is_empty(), "missing AA key");
    let mut value = HeaderValue::from_str(key).map_err(|_| anyhow!("invalid AA key"))?;
    value.set_sensitive(true);
    http.get(format!("{AA}/api/v2/language/models/free?page={page}"))
        .header("x-api-key", value)
        .build()
        .map_err(|_| anyhow!("invalid AA request"))
}

async fn fetch(http: &Client, key: &str, page: usize) -> Result<Page> {
    let response = http
        .execute(request(http, key, page)?)
        .await
        .map_err(|_| anyhow!("AA request failed"))?;
    ensure!(
        response.status() == reqwest::StatusCode::OK,
        "AA HTTP {}",
        response.status().as_u16()
    );
    let body = net::capped(response.bytes_stream(), MAX_PAGE)
        .await
        .map_err(|_| anyhow!("failed reading AA page"))?;
    serde_json::from_slice(&body).map_err(|_| anyhow!("invalid AA response"))
}

#[derive(Default)]
struct Catalog {
    snapshot: Option<(usize, usize, f64)>,
    benchmarks: Benchmarks,
}

impl Catalog {
    fn add_page(&mut self, expected: usize, page: Page, key: &str) -> Result<bool> {
        let p = page.pagination;
        let snapshot = (p.total_pages, p.page_size, page.intelligence_index_version);
        ensure!(
            p.page == expected
                && (expected..=MAX_PAGES).contains(&p.total_pages)
                && p.has_more == (expected < p.total_pages)
                && !page.data.is_empty()
                && page.data.len() <= p.page_size
                && (!p.has_more || page.data.len() == p.page_size)
                && page.intelligence_index_version > 0.0
                && *self.snapshot.get_or_insert(snapshot) == snapshot,
            "inconsistent or oversized AA catalog"
        );
        for model in page.data {
            self.add_model(model, key)?;
        }
        Ok(p.has_more)
    }

    fn add_model(&mut self, model: Model, key: &str) -> Result<()> {
        let (Some(score), Some(creator)) = (
            model.evaluations.artificial_analysis_intelligence_index,
            model.model_creator,
        ) else {
            return Ok(());
        };
        ensure!(
            (0.0..=100.0).contains(&score)
                && [&model.slug, &model.name, &creator.name]
                    .into_iter()
                    .all(|field| {
                        !field.trim().is_empty()
                            && field.len() <= 256
                            && !field.contains(key)
                            && !field.contains(char::is_control)
                    }),
            "invalid AA measurement"
        );
        let scores = &mut self.benchmarks.scores;
        ensure!(
            scores.len() < MAX_SCORES || scores.contains_key(&model.slug),
            "oversized AA score table"
        );
        let slot = scores.entry(model.slug).or_default();
        if slot.as_ref().is_some_and(|old| old.score >= score) {
            return Ok(());
        }
        let effort = model
            .name
            .strip_suffix(')')
            .and_then(|s| s.rsplit_once(" ("))
            .map_or("default", |(_, suffix)| suffix)
            .to_owned();
        *slot = Some(Score {
            score,
            name: model.name,
            creator: creator.name,
            effort,
        });
        Ok(())
    }

    fn finish(mut self, now_ms: i64, targets: &BTreeSet<String>) -> Result<Benchmarks> {
        let b = &mut self.benchmarks;
        b.updated = now_ms as f64 / 1000.0;
        b.aa_only = true;
        b.releases.extend(b.scores.keys().cloned());
        b.refresh_targets(targets)?;
        b.validate(now_ms)?;
        Ok(self.benchmarks)
    }
}

pub(super) async fn refresh(
    key: &str,
    now_ms: i64,
    targets: &BTreeSet<String>,
) -> Result<Benchmarks> {
    let http = net::client()
        .user_agent("billion-token-router/2.0")
        .https_only(true)
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .timeout(PAGE_TIMEOUT)
        .build()
        .map_err(|_| anyhow!("AA client unavailable"))?;
    let mut catalog = Catalog::default();
    for page in 1..=MAX_PAGES {
        let response = fetch(&http, key, page).await?;
        if !catalog.add_page(page, response, key)? {
            return catalog.finish(now_ms, targets);
        }
    }
    Err(anyhow!("incomplete AA catalog"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    const MARKER: &str = "synthetic-test-marker";

    fn model(slug: &str, name: &str, creator: &str, score: f64) -> Value {
        json!({"slug":slug,"name":name,"model_creator":{"name":creator},
            "evaluations":{"artificial_analysis_intelligence_index":score}})
    }

    fn page(number: usize, total: usize, data: Vec<Value>) -> Page {
        serde_json::from_value(json!({
            "intelligence_index_version":5.1,
            "pagination":{"page":number,"page_size":data.len(),"total_pages":total,"has_more":number<total},
            "data":data
        })).unwrap()
    }

    #[test]
    fn paginated_measurements_discover_catalog_models_and_keep_best_effort() -> Result<()> {
        let mut catalog = Catalog::default();
        let mut unscored = model("unscored", "Unscored", "Lab", 90.0);
        unscored["evaluations"]["artificial_analysis_intelligence_index"] = Value::Null;
        let mut anonymous = model("anonymous", "Anonymous", "Lab", 90.0);
        anonymous["model_creator"] = Value::Null;
        let first = page(
            1,
            2,
            vec![
                model("qwen4-35b-a3b", "Qwen4 35B A3B (Xhigh)", "Alibaba", 24.0),
                model("frontier-7-1", "Frontier (High)", "Lab", 21.0),
                model("at-floor", "At floor", "Lab", 25.0),
                unscored,
            ],
        );
        let last = page(
            2,
            2,
            vec![
                model("frontier-7-1", "Frontier (Max)", "Lab", 42.0),
                model("frontier-7-1", "Frontier (Low)", "Lab", 26.0),
                model("unlisted", "Unlisted", "Lab", 70.0),
                anonymous,
            ],
        );
        assert!(catalog.add_page(1, first, MARKER)?);
        assert!(!catalog.add_page(2, last, MARKER)?);
        let candidates = ["frontier-7.1", "at-floor", "unscored", "anonymous"]
            .map(String::from)
            .into();
        let b = catalog.finish(1_800_000_000_000, &candidates)?;
        assert_eq!(
            b.targets(),
            &BTreeSet::from(["frontier-7.1".into(), "at-floor".into()])
        );
        let score = b.worker_score("frontier-7.1").unwrap();
        assert_eq!((score.score, score.effort.as_str()), (42.0, "Max"));
        assert_eq!(b.scored_count(), 4);
        assert!(!serde_json::to_string(&b)?.contains(MARKER));
        Ok(())
    }

    #[test]
    fn rejects_partial_or_inconsistent_pages_and_bad_baseline() -> Result<()> {
        let rows = vec![model("qwen4-35b-a3b", "Qwen4 35B A3B (Max)", "Other", 24.0)];
        let mut catalog = Catalog::default();
        let mut short = page(1, 2, rows.clone());
        short.pagination.page_size = 200;
        assert!(catalog.add_page(1, short, MARKER).is_err());
        assert!(
            catalog
                .add_page(1, page(1, 26, rows.clone()), MARKER)
                .is_err()
        );
        assert!(catalog.add_page(1, page(1, 2, rows.clone()), MARKER)?);
        assert!(
            catalog
                .add_page(2, page(1, 2, rows.clone()), MARKER)
                .is_err()
        );
        let mut changed = page(2, 2, rows.clone());
        changed.intelligence_index_version = 6.0;
        assert!(catalog.add_page(2, changed, MARKER).is_err());
        assert!(!catalog.add_page(2, page(2, 2, rows), MARKER)?);
        assert!(catalog.finish(1_800_000_000_000, &BTreeSet::new()).is_err());
        assert!(serde_json::from_value::<Evaluations>(json!({})).is_err());
        Ok(())
    }

    #[test]
    fn sensitive_header_is_confined_to_aa_and_not_echoed() -> Result<()> {
        let http = net::client().build()?;
        let req = request(&http, MARKER, 2)?;
        assert_eq!(
            req.url().as_str(),
            "https://artificialanalysis.ai/api/v2/language/models/free?page=2"
        );
        assert!(req.headers()["x-api-key"].is_sensitive());
        assert!(!format!("{req:?}").contains(MARKER));
        assert!(!http.get(AA).build()?.headers().contains_key("x-api-key"));
        let invalid = request(&http, &format!("{MARKER}\n"), 1).unwrap_err();
        assert!(!format!("{invalid:#}").contains(MARKER));
        let mut catalog = Catalog::default();
        let echo = page(1, 1, vec![model("model", MARKER, "Lab", 40.0)]);
        let error = catalog.add_page(1, echo, MARKER).unwrap_err();
        assert!(!format!("{error:#}").contains(MARKER));
        assert_eq!(catalog.benchmarks.scored_count(), 0);
        Ok(())
    }
}
