use super::*;
use serde_json::json;
use std::collections::BTreeMap;

#[test]
fn history_dst() -> Result<()> {
    let seeds = std::env::var("DST_SEEDS").map_or(Ok(8), |n| n.parse::<u64>())?;
    ensure!(seeds > 0);
    for seed in 0..seeds {
        simulate(seed).with_context(|| format!("history seed {seed}"))?;
    }
    Ok(())
}

fn simulate(seed: u64) -> Result<()> {
    let dir = std::env::temp_dir().join(format!(
        "btr-dst-{}-{seed}-{}",
        std::process::id(),
        crate::heartbeat::now().get()
    ));
    std::fs::create_dir(&dir)?;
    let mut store = Store::open(&dir)?;
    let mut state = seed;
    let mut next = || {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        state >> 16
    };
    let mut traces = BTreeMap::<(u32, u64), (u64, bool, Value)>::new();
    let mut samples = Vec::<(u64, Value)>::new();
    let mut now = 2 * RETENTION_MS;
    for step in 0..96 {
        now += next() % 1000;
        let mut batch = Vec::new();
        match next() % 16 {
            0 => {
                drop(store);
                store = Store::open(&dir)?;
            }
            1 => now += RETENTION_MS - next() % 2000,
            2 => store.prune(now)?,
            3..=5 => {
                let data = json!({"step":step,"at_ms":now});
                samples.push((now, data.clone()));
                batch.push(Record::Metrics { at_ms: now, data });
            }
            _ => {
                let pid = (next() % 2) as u32 + 1;
                let id = next() % 5 + (1u64 << 33);
                for _ in 0..=next() % 3 {
                    let old = traces.get(&(pid, id));
                    let at_ms = match next() % 4 {
                        0 => now,
                        1 => now - RETENTION_MS,
                        _ => old.map_or(now, |r| r.0),
                    };
                    let done = next() % 2 == 0;
                    let data = json!({"pid":pid,"id":id,"at_ms":at_ms,"step":step,"stream_completed":done.then_some(next()%2 == 0)});
                    if at_ms > now - RETENTION_MS
                        && old.is_none_or(|(t, end, _)| match at_ms.cmp(t) {
                            std::cmp::Ordering::Less => false,
                            std::cmp::Ordering::Equal => done || !end,
                            std::cmp::Ordering::Greater => true,
                        })
                    {
                        traces.insert((pid, id), (at_ms, done, data.clone()));
                    }
                    batch.push(Record::Trace {
                        pid,
                        id,
                        at_ms,
                        data,
                    });
                }
            }
        }
        if !batch.is_empty() {
            store.put(batch, now)?;
        }
        traces.retain(|_, r| r.0 > now - RETENTION_MS);
        samples.retain(|r| r.0 > now - RETENTION_MS);
        let before = if next() % 2 == 0 { now } else { u64::MAX };
        let mut order: Vec<_> = traces
            .iter()
            .filter(|(_, r)| r.0 < before)
            .map(|(key, r)| ((r.0, *key), r.2.clone()))
            .collect();
        order.sort_by_key(|r| std::cmp::Reverse(r.0));
        let expected: Vec<_> = order.into_iter().take(4).map(|r| r.1).collect();
        assert_eq!(
            store.before(false, 4, now, before)?,
            expected,
            "trace seed {seed} step {step}"
        );
        let expected: Vec<_> = samples
            .iter()
            .rev()
            .filter(|r| r.0 < before)
            .take(4)
            .map(|r| r.1.clone())
            .collect();
        assert_eq!(
            store.before(true, 4, now, before)?,
            expected,
            "samples seed {seed} step {step}"
        );
        for (&(pid, id), r) in &traces {
            assert_eq!(
                store.get(pid, id, now)?.as_ref(),
                Some(&r.2),
                "lookup seed {seed} step {step}"
            );
        }
    }
    store.prune(now + RETENTION_MS)?;
    assert_eq!(store.bytes(), 0, "seed {seed}");
    drop(store);
    std::fs::remove_dir_all(dir)?;
    Ok(())
}
