use super::{SI, available, order_book, valid};
use crate::{
    Http,
    benchmark::{Benchmarks, FLOOR, LUNA, OCTOBER},
    load, save,
};
use anyhow::{Result, ensure};
use chrono::Utc;
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::BTreeMap, fs, path::Path};

// Only configured OMP worker routes, never a model supplied by a marketplace.
const TARGETS: [(&str, u64); 7] = [
    (LUNA, 99),
    (OCTOBER, 90),
    ("deepseek-v4.1-flash-1214", 90),
    ("glm-5.4", 90),
    ("gpt-6.2-sol", 99),
    ("gpt-6.1-sol", 99),
    ("gpt-6-sol", 99),
];
const FILE: &str = "heartbeat.json";
const TTL_MS: i64 = 90_000;

#[derive(Serialize, Deserialize)]
struct Sale {
    model: String,
    provider_id: String,
    output_micro: u64,
    score: f64,
    book_ms: i64,
    #[serde(default)]
    since_ms: i64,
}
#[derive(Default, Serialize, Deserialize)]
struct Heartbeat {
    at_ms: i64,
    sale: Option<Sale>,
    #[serde(default)]
    bulk: Option<Sale>,
    // Other sellers still eligible to renew existing assignments.
    #[serde(default)]
    retained: Vec<Sale>,
}
fn fresh(ms: i64, now: i64) -> bool {
    (0..TTL_MS).contains(&now.saturating_sub(ms))
}
fn offer(row: &Value, floor: u64) -> Option<(u64, &str)> {
    let price = row["effective_output_per_1m"].as_u64()?;
    let seller = row["provider_id"].as_str()?;
    if price > 50_000 || !valid(seller) || !available(row) {
        return None;
    }
    // Match the configured minNN combined discount, without trusting rounded percentages.
    let list = u128::from(row["direct_input_per_1m"].as_u64()?)
        + u128::from(row["direct_output_per_1m"].as_u64()?);
    let ask = u128::from(row["effective_input_per_1m"].as_u64()?) + u128::from(price);
    (list > 0 && ask * 100 <= list * u128::from(100 - floor)).then_some((price, seller))
}
fn select(id: &str, floor: u64, score: f64, data: &Value, now: i64) -> Result<Vec<Sale>> {
    let (book_ms, rows) = order_book(id, data, now)?;
    ensure!(fresh(book_ms, now), "expired or future book");
    let mut prices = BTreeMap::new();
    for (price, seller) in rows.iter().filter_map(|row| offer(row, floor)) {
        let best = prices.entry(seller).or_insert(price);
        *best = (*best).min(price);
    }
    Ok(prices
        .into_iter()
        .map(|(seller, output_micro)| Sale {
            model: id.into(),
            provider_id: seller.into(),
            output_micro,
            score,
            book_ms,
            since_ms: now,
        })
        .collect())
}
fn candidates(dir: &Path) -> Result<Vec<Sale>> {
    let scores: Benchmarks = load(dir, "benchmarks.json")?;
    ensure!(
        scores.recent(Utc::now().timestamp_millis()),
        "no recent scores; run ai-deals --notify"
    );
    let http = Http::new();
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(TARGETS.len())
        .build()?;
    Ok(pool.install(|| {
        TARGETS
            .par_iter()
            .filter_map(|&(id, floor)| {
                let benchmark = scores.worker_score(id)?;
                if !benchmark.effort.eq_ignore_ascii_case("max") {
                    return None;
                }
                let result = http.get(&format!("{SI}/{id}")).and_then(|raw| {
                    select(
                        id,
                        floor,
                        benchmark.score,
                        &serde_json::from_str(&raw)?,
                        Utc::now().timestamp_millis(),
                    )
                });
                match result {
                    Ok(offers) => Some(offers),
                    Err(e) => {
                        eprintln!("Skipping {id}: {e:#}");
                        None
                    }
                }
            })
            .flatten_iter()
            .collect()
    }))
}
impl Heartbeat {
    fn renewals(&self, offers: &mut [Sale], at_ms: i64) {
        // A missed sale or expired heartbeat ends the lease even if the worker was idle.
        let prior: BTreeMap<_, _> = self
            .sale
            .iter()
            .chain(&self.bulk)
            .chain(&self.retained)
            .filter(|s| fresh(s.book_ms, at_ms) && s.since_ms > 0 && s.since_ms <= self.at_ms)
            .map(|s| ((s.model.as_str(), s.provider_id.as_str()), s.since_ms))
            .collect();
        for sale in offers {
            sale.since_ms = prior
                .get(&(sale.model.as_str(), sale.provider_id.as_str()))
                .copied()
                .unwrap_or(at_ms);
        }
    }
    fn choose(mut offers: Vec<Sale>, at_ms: i64) -> Self {
        offers.retain(|s| fresh(s.book_ms, at_ms));
        let quality = offers
            .iter()
            .enumerate()
            .filter(|(_, s)| s.score >= FLOOR && !matches!(s.model.as_str(), OCTOBER | LUNA))
            .max_by(|(_, a), (_, b)| {
                a.score
                    .total_cmp(&b.score)
                    .then_with(|| b.output_micro.cmp(&a.output_micro))
            })
            .map(|(i, _)| i);
        let sale = quality.map(|i| offers.swap_remove(i));
        // A missing bulk override means the quality winner is also cheapest.
        let cheapest = offers
            .iter()
            .enumerate()
            .filter(|(_, s)| {
                sale.as_ref()
                    .is_none_or(|q| s.output_micro < q.output_micro)
            })
            .min_by(|(_, a), (_, b)| {
                a.output_micro
                    .cmp(&b.output_micro)
                    .then_with(|| b.score.total_cmp(&a.score))
            })
            .map(|(i, _)| i);
        let bulk = cheapest.map(|i| offers.swap_remove(i));
        Self {
            at_ms,
            sale,
            bulk,
            retained: offers,
        }
    }

    fn display(&self, now: i64) {
        let quality = self.sale.as_ref().filter(|s| fresh(s.book_ms, now));
        let bulk = self
            .bulk
            .as_ref()
            .filter(|s| fresh(s.book_ms, now))
            .or(quality);
        for (label, route) in [("Quality", quality), ("Bulk", bulk)] {
            let Some(sale) = route.filter(|_| fresh(self.at_ms, now)) else {
                println!("{label}: local · no active Surplus lease");
                continue;
            };
            println!(
                "{label}: Surplus {}:max via {} · AA {:.2} · ${:.6}/M output · {}s remaining",
                sale.model,
                sale.provider_id,
                sale.score,
                sale.output_micro as f64 / 1_000_000.0,
                (TTL_MS - (now - sale.book_ms)) / 1000
            );
        }
        println!("Local order: RTX 5090 Qwen:max → RTX 3090 Qwen:high");
    }
}
pub(crate) fn display(dir: &Path) -> Result<()> {
    let beat: Heartbeat = load(dir, FILE)?;
    beat.display(Utc::now().timestamp_millis());
    Ok(())
}
pub(crate) fn renew(dir: &Path) -> Result<()> {
    let lock = fs::File::options()
        .create(true)
        .write(true)
        .truncate(false)
        .open(dir.join("heartbeat.lock"))?;
    lock.try_lock()?;
    let result = load::<Heartbeat>(dir, FILE).and_then(|previous| {
        let mut offers = candidates(dir)?;
        let at_ms = Utc::now().timestamp_millis();
        previous.renewals(&mut offers, at_ms);
        Ok(Heartbeat::choose(offers, at_ms))
    });
    let beat = match result {
        Ok(beat) => beat,
        Err(e) => {
            save(dir, FILE, &Heartbeat::default())?;
            return Err(e);
        }
    };
    save(dir, FILE, &beat)?;
    beat.display(beat.at_ms);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn quality_and_bulk_choose_independently() {
        let candidate = |model: &str, score, output_micro| Sale {
            model: model.into(),
            score,
            output_micro,
            provider_id: "vendor".into(),
            book_ms: 1000,
            since_ms: 1000,
        };
        let routes = Heartbeat::choose(
            vec![
                candidate("gpt-6.2-sol", 57.26, 49_000),
                candidate("glm-5.4", 41.68, 20_000),
                candidate(OCTOBER, 32.40, 12_000),
            ],
            1000,
        );
        assert_eq!(
            routes.sale.as_ref().map(|s| s.model.as_str()),
            Some("gpt-6.2-sol")
        );
        assert_eq!(
            routes.bulk.as_ref().map(|s| s.model.as_str()),
            Some(OCTOBER)
        );
        for (price, winner) in [(545, LUNA), (12_000, OCTOBER), (13_000, OCTOBER)] {
            let deals = Heartbeat::choose(
                vec![
                    candidate(LUNA, 27.86, price),
                    candidate(OCTOBER, 32.40, 12_000),
                ],
                1000,
            );
            assert!(deals.sale.is_none());
            assert_eq!(deals.bulk.as_ref().map(|s| s.model.as_str()), Some(winner));
        }
        let only = Heartbeat::choose(vec![candidate(OCTOBER, 32.40, 100)], 1000);
        assert!(only.sale.is_none());
        assert!(only.bulk.is_some());
        let tie = Heartbeat::choose(
            vec![candidate(OCTOBER, 32.40, 0), candidate("glm-5.4", 35.0, 0)],
            1000,
        );
        assert_eq!(tie.sale.as_ref().map(|s| s.model.as_str()), Some("glm-5.4"));
        assert!(tie.bulk.is_none());
    }
    #[test]
    fn same_seller_renews_when_outbid_but_not_after_an_interruption() -> Result<()> {
        let id = "glm-5.4";
        let row = |seller: &str, price| {
            json!({"provider_id":seller,"healthy":true,
            "available":true,"pricing_mode":"per_token","direct_input_per_1m":100000,
            "direct_output_per_1m":500000,"effective_input_per_1m":10,"effective_output_per_1m":price})
        };
        let next = |prev: &Heartbeat, time, offers: Vec<Value>| -> Result<Heartbeat> {
            let data = json!({"model":id,"book_as_of":time,"offers":offers});
            let mut list = select(id, 90, 41.68, &data, time)?;
            prev.renewals(&mut list, time);
            Ok(Heartbeat::choose(list, time))
        };
        let first = next(&Heartbeat::default(), 1000, vec![row("old", 30000)])?;
        let beat = next(
            &first,
            61000,
            vec![row("old", 40000), row("new", 5000), row("old", 35000)],
        )?;
        assert_eq!(
            beat.sale.as_ref().map(|s| s.provider_id.as_str()),
            Some("new")
        );
        assert_eq!(
            beat.retained.first().map(|s| (s.since_ms, s.output_micro)),
            Some((1000, 35000))
        );
        let expired = next(&beat, 121000, vec![row("old", 50001)])?;
        let back = next(&expired, 181000, vec![row("old", 1000)])?;
        assert_eq!(back.sale.map(|s| s.since_ms), Some(181000));
        let gap = next(&first, 91000, vec![row("old", 1000)])?;
        assert_eq!(gap.sale.map(|s| s.since_ms), Some(91000));
        Ok(())
    }
    #[test]
    fn min99_accepts_free_and_sub_cent_output_without_lowering_discount() -> Result<()> {
        let now = 1_000_000;
        for id in [LUNA, "gpt-6-sol", "gpt-6.1-sol", "gpt-6.2-sol"] {
            let mut book = json!({"model":id,"book_as_of":now,"offers":[{
                "provider_id":"vendor","available":true,"healthy":true,"pricing_mode":"per_token",
                "direct_input_per_1m":1_000_000,"direct_output_per_1m":4_000_000,
                "effective_input_per_1m":0,"effective_output_per_1m":0
            }]});
            for price in [0, 1, 99, 100, 9_999, 10_000, 50_000] {
                book["offers"][0]["effective_output_per_1m"] = json!(price);
                let sale = select(id, 99, 44.1, &book, now)?;
                assert_eq!(sale.first().map(|s| s.output_micro), Some(price));
            }
            book["offers"][0]["effective_output_per_1m"] = json!(99);
            book["offers"][0]["effective_input_per_1m"] = json!(50_000);
            assert!(select(id, 99, 44.1, &book, now)?.is_empty());
        }
        Ok(())
    }
    #[test]
    fn sale_exit_and_reentry_respect_book_age_and_floor() -> Result<()> {
        let id = "deepseek-v4.1-flash-1214";
        let now = 1_000_000;
        let mut book = json!({"model":id,"book_as_of":now,"offers":[{"provider_id":"vendor","available":true,"healthy":true,"pricing_mode":"per_token","direct_input_per_1m":120000,"direct_output_per_1m":500000,"effective_input_per_1m":12000,"effective_output_per_1m":50000}]});
        let choose = |book: &Value, time| select(id, 90, 40.64, book, time);
        assert_eq!(
            choose(&book, now)?.first().map(|s| s.output_micro),
            Some(50000)
        );
        book["offers"][0]["effective_output_per_1m"] = json!(50001);
        book["offers"][0]["effective_input_per_1m"] = json!(100);
        assert!(choose(&book, now)?.is_empty());
        book["offers"][0]["effective_output_per_1m"] = json!(47000);
        assert_eq!(
            choose(&book, now)?.first().map(|s| s.provider_id.as_str()),
            Some("vendor")
        );
        assert!(select(id, 99, 40.64, &book, now)?.is_empty());
        assert!(choose(&book, now + 90_000).is_err());
        assert!(choose(&book, now - 1).is_err());
        book["offers"][0]["healthy"] = json!(false);
        assert!(choose(&book, now)?.is_empty());
        Ok(())
    }
}
