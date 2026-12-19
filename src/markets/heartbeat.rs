use super::{SI, available, order_book};
use crate::{Http, Snapshot, benchmark::Benchmarks, load, save};
use ai_deals::{
    HUB, Heartbeat, LUNA, MART, MAX_OUTPUT, NIM, SOURCES, Sale, TARGETS, TTL_MS, floor_for, fresh,
    source, valid,
};
use anyhow::{Result, ensure};
use chrono::Utc;
use rayon::prelude::*;
use serde_json::Value;
use std::{collections::BTreeMap, fs, path::Path};

const FILE: &str = "heartbeat.json";

// Returns (output price, seller, minNN floor). The floor is the weaker of the input and output
// discounts in integer arithmetic, so it never trusts a rounded percentage.
fn offer(row: &Value) -> Option<(u64, &str, u8)> {
    let price = row["effective_output_per_1m"].as_u64()?;
    let seller = row["provider_id"].as_str()?;
    if price > MAX_OUTPUT || !valid(seller) || !available(row) {
        return None;
    }
    let floor = floor_for(
        row["direct_input_per_1m"].as_u64()?.into(),
        row["effective_input_per_1m"].as_u64()?.into(),
        row["direct_output_per_1m"].as_u64()?.into(),
        price.into(),
    )?;
    Some((price, seller, floor))
}
fn select(id: &str, score: f64, data: &Value, now: i64) -> Result<Vec<Sale>> {
    let (book_ms, rows) = order_book(id, data, now)?;
    ensure!(fresh(book_ms, now), "expired or future book");
    // One entry per seller: its cheapest eligible ask, routed through that ask's own floor.
    let mut best: BTreeMap<&str, (u64, u8)> = BTreeMap::new();
    for (price, seller, floor) in rows.iter().filter_map(offer) {
        let entry = best.entry(seller).or_insert((price, floor));
        if price < entry.0 {
            *entry = (price, floor);
        }
    }
    Ok(best
        .into_iter()
        .map(|(seller, (output_micro, floor))| Sale {
            model: id.into(),
            provider_id: seller.into(),
            output_micro,
            score,
            book_ms,
            since_ms: now,
            floor,
        })
        .collect())
}
fn supplement(offers: &mut Vec<Sale>, snapshot: Snapshot, scores: &Benchmarks, now: i64) {
    // The scan runs every five minutes. Never renew a stopped feed indefinitely.
    let Ok(checked) = chrono::DateTime::parse_from_rfc3339(&snapshot.checked) else {
        return;
    };
    let age = now.saturating_sub(checked.timestamp_millis());
    if !(0..360_000).contains(&age) {
        return;
    }
    for (model, output_micro) in snapshot.capacity {
        let Some(s) = source(&model) else { continue };
        let identity = match s.model {
            MART => LUNA,
            HUB => "glm-5.4",
            id => id,
        };
        let Some(benchmark) = scores.worker_score(identity) else {
            continue;
        };
        let effort = if s.model == NIM { "default" } else { "max" };
        if !benchmark.effort.eq_ignore_ascii_case(effort) {
            continue;
        }
        offers.push(Sale {
            model,
            provider_id: s.provider.into(),
            output_micro,
            score: benchmark.score,
            book_ms: now - (age - (360_000 - TTL_MS)).max(0),
            since_ms: now,
            floor: 0,
        });
    }
}

fn candidates(dir: &Path) -> Result<(Vec<Sale>, f64)> {
    let scores: Benchmarks = load(dir, "benchmarks.json")?;
    ensure!(
        scores.recent(Utc::now().timestamp_millis()),
        "no recent scores; run ai-deals --notify"
    );
    let http = Http::new();
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(TARGETS.len())
        .build()?;
    let local = scores.local_score()?;
    let mut offers = pool.install(|| {
        TARGETS
            .par_iter()
            .filter_map(|&id| {
                let benchmark = scores.worker_score(id)?;
                if !benchmark.effort.eq_ignore_ascii_case("max") {
                    return None;
                }
                let result = http.get(&format!("{SI}/{id}")).and_then(|raw| {
                    select(
                        id,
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
            .collect::<Vec<_>>()
    });
    match load(dir, "offers.json") {
        Ok(snapshot) => supplement(
            &mut offers,
            snapshot,
            &scores,
            Utc::now().timestamp_millis(),
        ),
        Err(e) => eprintln!("Skipping supplemental capacity: {e:#}"),
    }
    Ok((offers, local))
}
fn show(beat: &Heartbeat, now: i64) {
    let public = std::env::var("AI_DEALS_PUBLIC").as_deref() == Ok("1");
    let mut router = ai_deals::Router::create();
    for s in SOURCES {
        let configured = std::env::var_os(s.key).is_some_and(|k| !k.is_empty());
        router.access(s.provider, configured, public);
    }
    if let Some(score) = beat.local_score {
        println!("Cloud must beat local Qwen4 35B A3B · AA {score:.2}");
    }
    match beat.winner(now, |s| router.allowed(s)) {
        None => println!("Route: local · nothing under $0.01/M beats it"),
        Some(sale) => println!(
            "Route: {} via {} · AA {:.2} · ${:.6}/M output · min{} · {}s remaining",
            sale.model,
            sale.provider_id,
            sale.score,
            sale.output_micro as f64 / 1_000_000.0,
            sale.floor,
            (TTL_MS - (now - sale.book_ms)) / 1000
        ),
    }
    println!("Local order: RTX 5090 Qwen:max → RTX 3090 Qwen:high");
}
pub(crate) fn display(dir: &Path) -> Result<()> {
    let beat: Heartbeat = load(dir, FILE)?;
    show(&beat, Utc::now().timestamp_millis());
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
        let (mut offers, local) = candidates(dir)?;
        let at_ms = Utc::now().timestamp_millis();
        previous.renewals(&mut offers, at_ms);
        Ok(Heartbeat::choose(offers, at_ms, local))
    });
    let beat = match result {
        Ok(beat) => beat,
        Err(e) => {
            save(dir, FILE, &Heartbeat::default())?;
            return Err(e);
        }
    };
    save(dir, FILE, &beat)?;
    show(&beat, beat.at_ms);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use ai_deals::{OCTOBER, floor_for};
    use serde_json::json;

    fn candidate(model: &str, score: f64, output_micro: u64) -> Sale {
        Sale {
            model: model.into(),
            score,
            output_micro,
            provider_id: "vendor".into(),
            book_ms: 1000,
            since_ms: 1000,
            floor: 99,
        }
    }
    fn row(seller: &str, input: u64, output: u64) -> Value {
        json!({"provider_id":seller,"healthy":true,"available":true,"pricing_mode":"per_token",
            "direct_input_per_1m":1_000_000,"direct_output_per_1m":4_000_000,
            "effective_input_per_1m":input,"effective_output_per_1m":output})
    }
    fn book(id: &str, now: i64, offers: Vec<Value>) -> Value {
        json!({"model":id,"book_as_of":now,"offers":offers})
    }

    #[test]
    fn smartest_model_under_the_cap_wins_and_price_only_breaks_ties() {
        let routes = Heartbeat::choose(
            vec![
                candidate("gpt-6.2-sol", 57.26, 9_000),
                candidate("glm-5.4", 41.68, 2_000),
                candidate(OCTOBER, 32.40, 100),
                candidate("gpt-6.1-sol", 60.0, 10_001),
            ],
            1000,
            24.71,
        );
        let top = routes.sale.as_ref().unwrap();
        assert_eq!(top.model, "gpt-6.2-sol");
        assert_eq!(routes.retained.len(), 2);
        let tie = Heartbeat::choose(
            vec![
                candidate("glm-5.4", 41.68, 5_000),
                Sale {
                    provider_id: "cheap".into(),
                    ..candidate("glm-5.4", 41.68, 4_000)
                },
            ],
            1000,
            24.71,
        );
        assert_eq!(tie.sale.unwrap().provider_id, "cheap");
        let none = Heartbeat::choose(vec![candidate("gpt-6.2-sol", 57.26, 10_001)], 1000, 24.71);
        assert!(none.sale.is_none());
    }

    #[test]
    fn floor_follows_the_weaker_side_down_to_ninety_and_never_overstates_it() {
        for (ask, expected) in [
            (0, Some(99)),
            (1, Some(99)),
            (2, Some(98)),
            (5, Some(95)),
            (10, Some(90)),
            (11, None),
        ] {
            assert_eq!(floor_for(100, ask, 100, 0), expected, "in {ask}");
            assert_eq!(floor_for(100, 0, 100, ask), expected, "out {ask}");
            assert_eq!(floor_for(100, ask, 100, ask), expected, "both {ask}");
        }
        // An input-heavy request is gated on input prices alone, so the input side can bind.
        assert_eq!(floor_for(100, 10, 100, 0), Some(90));
        assert_eq!(floor_for(100, 0, 100, 10), Some(90));
        assert_eq!(floor_for(0, 0, 100, 0), None);
        assert_eq!(floor_for(100, 0, 0, 0), None);
        assert_eq!(floor_for(100, 101, 100, 0), None);
        // 98.99% is a 98 floor, not 99.
        assert_eq!(floor_for(10_000, 101, 10_000, 0), Some(98));
    }

    #[test]
    fn each_seller_is_routed_through_its_own_tightest_floor() -> Result<()> {
        let now = 1_000_000;
        // Input list is 1_000_000 and output list 4_000_000, so the input side binds: an input
        // ask of 10_000 is 1% off (min99), 20_000 is 2% (min98), 300_000 is 30% (below min90).
        let data = book(
            "glm-5.4",
            now,
            vec![
                row("a", 0, 10_000),
                row("b", 10_000, 9_999),
                row("c", 20_000, 5_000),
                row("d", 300_000, 0),
                row("e", 0, 10_001),
            ],
        );
        let sales = select("glm-5.4", 41.68, &data, now)?;
        let floors: Vec<_> = sales
            .iter()
            .map(|s| (s.provider_id.as_str(), s.floor))
            .collect();
        assert_eq!(floors, [("a", 99), ("b", 99), ("c", 98)]);
        Ok(())
    }

    #[test]
    fn seller_keeps_its_cheapest_ask_and_that_asks_floor() -> Result<()> {
        let now = 1_000_000;
        let data = book(
            "glm-5.4",
            now,
            vec![row("a", 0, 9_000), row("a", 60_000, 1_000)],
        );
        let sale = &select("glm-5.4", 41.68, &data, now)?[0];
        assert_eq!((sale.output_micro, sale.floor), (1_000, 94));
        Ok(())
    }

    #[test]
    fn same_seller_renews_when_outbid_and_when_its_floor_slips_but_not_after_an_interruption()
    -> Result<()> {
        let id = "glm-5.4";
        let next = |prev: &Heartbeat, time, offers: Vec<Value>| -> Result<Heartbeat> {
            let mut list = select(id, 41.68, &book(id, time, offers), time)?;
            prev.renewals(&mut list, time);
            Ok(Heartbeat::choose(list, time, 24.71))
        };
        let first = next(&Heartbeat::default(), 1000, vec![row("old", 0, 3_000)])?;
        assert_eq!(first.sale.as_ref().map(|s| s.floor), Some(99));
        let beat = next(
            &first,
            61000,
            vec![
                row("old", 20_000, 4_000),
                row("new", 0, 500),
                row("old", 0, 3_500),
            ],
        )?;
        assert_eq!(
            beat.sale.as_ref().map(|s| s.provider_id.as_str()),
            Some("new")
        );
        let old = beat.retained.first().unwrap();
        assert_eq!(
            (old.since_ms, old.output_micro, old.floor),
            (1000, 3_500, 99)
        );
        // The floor slips from 99 to 98: same lease, same since.
        let slipped = next(&beat, 121000, vec![row("old", 20_000, 3_500)])?;
        let slipped = slipped.sale.unwrap();
        assert_eq!((slipped.since_ms, slipped.floor), (1000, 98));
        let expired = next(&beat, 181000, vec![row("old", 0, 10_001)])?;
        let back = next(&expired, 241000, vec![row("old", 0, 1000)])?;
        assert_eq!(back.sale.map(|s| s.since_ms), Some(241000));
        let gap = next(&first, 91000, vec![row("old", 0, 1000)])?;
        assert_eq!(gap.sale.map(|s| s.since_ms), Some(91000));
        Ok(())
    }

    #[test]
    fn books_must_be_fresh_matching_healthy_and_available() -> Result<()> {
        let id = "gpt-6-sol";
        let now = 1_000_000;
        let mut data = book(id, now, vec![row("vendor", 0, 5_000)]);
        assert_eq!(select(id, 44.1, &data, now)?.len(), 1);
        assert!(select(id, 44.1, &data, now + 90_000).is_err());
        assert!(select(id, 44.1, &data, now - 1).is_err());
        assert!(select("other", 44.1, &data, now).is_err());
        data["offers"][0]["healthy"] = json!(false);
        assert!(select(id, 44.1, &data, now)?.is_empty());
        data["offers"][0]["healthy"] = json!(true);
        data["offers"][0]["available"] = json!(false);
        assert!(select(id, 44.1, &data, now)?.is_empty());
        Ok(())
    }
}
