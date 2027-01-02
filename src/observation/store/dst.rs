use super::*;
use serde_json::json;
use std::collections::{BTreeMap, HashSet};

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
    let mut samples = BTreeMap::<(u64, u64), Value>::new();
    let mut metrics_sequence = 0_u64;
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
                for _ in 0..=next() % 2 {
                    let sequence = metrics_sequence;
                    metrics_sequence = metrics_sequence
                        .checked_add(1)
                        .context("metrics sequence exhausted")?;
                    let data = json!({"step":step,"at_ms":now,"sample":sequence});
                    samples.insert((now, sequence), data.clone());
                    batch.push(Record::Metrics { at_ms: now, data });
                }
            }
            _ => {
                for identity in 0..=next() % 2 {
                    let (pid, id) = if identity == 0 {
                        ((next() % 2) as u32 + 1, next() % 5 + (1u64 << 33))
                    } else {
                        (3, next() % 5 + (1u64 << 33))
                    };
                    record_trace(&mut traces, &mut batch, now, step, pid, id, &mut next);
                }
            }
        }
        if !batch.is_empty() {
            store.put(batch, now)?;
        }
        traces.retain(|_, r| r.0 > now - RETENTION_MS);
        samples.retain(|(at_ms, _), _| *at_ms > now - RETENTION_MS);
        let before = if next() % 2 == 0 { now } else { u64::MAX };
        let expected = trace_values(&traces, now, before);
        assert_eq!(
            store.before(false, 4, now, before)?,
            expected.into_iter().take(4).collect::<Vec<_>>(),
            "trace seed {seed} step {step}"
        );
        let expected = metrics_values(&samples, now, before);
        assert_eq!(
            store.before(true, 4, now, before)?,
            expected.into_iter().take(4).collect::<Vec<_>>(),
            "samples seed {seed} step {step}"
        );
        for (&(pid, id), r) in &traces {
            assert_eq!(
                store.get(pid, id, now)?.as_ref(),
                Some(&r.2),
                "lookup seed {seed} step {step}"
            );
        }
        for metrics in [true, false] {
            let expected = if metrics {
                metrics_values(&samples, now, u64::MAX)
            } else {
                trace_values(&traces, now, u64::MAX)
            };
            for limit in [1, 2, 3, 5] {
                page_walk(
                    &store,
                    metrics,
                    limit,
                    now,
                    &expected,
                    &format!("page seed {seed} step {step} metrics {metrics} limit {limit}"),
                )?;
            }
            page_walk(
                &store,
                metrics,
                expected.len().saturating_add(1),
                now,
                &expected,
                &format!("page seed {seed} step {step} metrics {metrics} all"),
            )?;
            let (empty, cursor) = store.page(metrics, 0, now, None)?;
            assert!(empty.is_empty(), "zero seed {seed} step {step}");
            assert!(cursor.is_none(), "zero cursor seed {seed} step {step}");
        }
    }
    store.prune(now + RETENTION_MS)?;
    assert_eq!(store.bytes(), 0, "seed {seed}");
    drop(store);
    std::fs::remove_dir_all(dir)?;
    Ok(())
}

fn record_trace(
    traces: &mut BTreeMap<(u32, u64), (u64, bool, Value)>,
    batch: &mut Vec<Record>,
    now: u64,
    step: usize,
    pid: u32,
    id: u64,
    next: &mut impl FnMut() -> u64,
) {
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

fn trace_values(
    traces: &BTreeMap<(u32, u64), (u64, bool, Value)>,
    now: u64,
    before: u64,
) -> Vec<Value> {
    let floor = now.saturating_sub(RETENTION_MS);
    let mut ordered: Vec<_> = traces
        .iter()
        .filter(|(_, r)| r.0 < before && r.0 > floor)
        .map(|(&(pid, id), r)| ((r.0, pid, id), r.2.clone()))
        .collect();
    ordered.sort_by_key(|(order, _)| std::cmp::Reverse(*order));
    ordered.into_iter().map(|(_, value)| value).collect()
}

fn metrics_values(samples: &BTreeMap<(u64, u64), Value>, now: u64, before: u64) -> Vec<Value> {
    let floor = now.saturating_sub(RETENTION_MS);
    let mut ordered: Vec<_> = samples
        .iter()
        .filter(|(order, _)| order.0 < before && order.0 > floor)
        .map(|(order, value)| (*order, value.clone()))
        .collect();
    ordered.sort_by_key(|(order, _)| std::cmp::Reverse(*order));
    ordered.into_iter().map(|(_, value)| value).collect()
}

fn page_walk(
    store: &Store,
    metrics: bool,
    limit: usize,
    now: u64,
    expected: &[Value],
    label: &str,
) -> Result<()> {
    let mut values = Vec::new();
    let mut cursors = HashSet::new();
    let mut cursor = None;
    for _ in 0..=expected.len() {
        let (page, next) = store.page(metrics, limit, now, cursor.as_deref())?;
        ensure!(page.len() <= limit, "{label}");
        let end = values
            .len()
            .checked_add(page.len())
            .context("page length overflow")?;
        let expected_page = expected
            .get(values.len()..end)
            .with_context(|| label.to_owned())?;
        assert_eq!(page.as_slice(), expected_page, "{label}");
        let page_is_empty = page.is_empty();
        values.extend(page);
        if page_is_empty {
            ensure!(next.is_none(), "{label}");
            break;
        }
        let Some(next) = next else {
            break;
        };
        ensure!(limit > 0, "{label}");
        ensure!(cursors.insert(next.clone()), "{label}");
        cursor = Some(next);
    }
    assert_eq!(values, expected, "{label}");
    Ok(())
}
