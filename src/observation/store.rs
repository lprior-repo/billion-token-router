use super::{
    Record,
    policy::{expired, fits, supersedes},
};

#[cfg(test)]
mod dst;
use anyhow::{Context, Result, bail, ensure};
use fjall::{
    Database, Keyspace, KeyspaceCreateOptions, OwnedWriteBatch, PersistMode, Readable, Snapshot,
};
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet},
    path::Path,
};

const TRACE: u8 = b't';
const METRICS: u8 = b'm';
const PRUNE_TIME: &[u8] = b"prune-time";
const STATE_KEY: &[u8] = b"state";
const STATE_VERSION: u8 = 1;
#[cfg(test)]
const RETENTION_MS: u64 = 7 * 24 * 60 * 60 * 1_000;
const MAX_RECORD_BYTES: usize = 32 * 1024;
const MAX_READ_BYTES: usize = 768 * 1024;
const MAX_PUT_RECORDS: usize = 4_096;
const MAX_READ_SCAN: usize = 4096;
const MAX_EVICTION_SCAN: usize = 131_072;
const PRUNE_PER_KIND: usize = 64;
const TRACE_BUDGET: u64 = 224 * 1024 * 1024;
const METRICS_BUDGET: u64 = 160 * 1024 * 1024;

pub(super) struct Store {
    db: Database,
    records: Keyspace,
    indexes: Keyspace,
    meta: Keyspace,
    next_sequence: u64,
    trace_bytes: u64,
    metrics_bytes: u64,
    trace_budget: u64,
    metrics_budget: u64,
    pruned_at: u64,
}

#[derive(Clone, Copy)]
struct State {
    next_sequence: u64,
    trace_bytes: u64,
    metrics_bytes: u64,
}

struct Pending {
    key: Vec<u8>,
    index_key: Option<Vec<u8>>,
    value: Vec<u8>,
    logical_bytes: u64,
    metrics: bool,
}

struct Candidate {
    primary_key: Vec<u8>,
    index_key: Option<Vec<u8>>,
    at_ms: u64,
}

struct Header {
    at_ms: u64,
    data_len: usize,
    logical_bytes: u64,
}

impl Store {
    pub(super) fn open(dir: &Path) -> Result<Self> {
        let path = dir.join("observations-v1");
        std::fs::create_dir_all(&path)
            .with_context(|| format!("create observation database {}", path.display()))?;
        let db = Database::builder(path)
            .open()
            .context("open observation database")?;
        let records = db
            .keyspace("records", KeyspaceCreateOptions::default)
            .context("open observation records")?;
        let indexes = db
            .keyspace("trace-index", KeyspaceCreateOptions::default)
            .context("open observation trace index")?;
        let meta = db
            .keyspace("meta", KeyspaceCreateOptions::default)
            .context("open observation metadata")?;
        let pruned_at = match meta.get(PRUNE_TIME)? {
            Some(bytes) => u64::from_be_bytes(bytes.as_ref().try_into()?),
            None => 0,
        };
        let mut store = Self {
            db,
            records,
            indexes,
            meta,
            next_sequence: 0,
            trace_bytes: 0,
            metrics_bytes: 0,
            trace_budget: TRACE_BUDGET,
            metrics_budget: METRICS_BUDGET,
            pruned_at,
        };
        let state = store.read_state()?;
        store.apply(state);
        Ok(store)
    }

    pub(super) fn put(&mut self, records: Vec<Record>, now: u64) -> Result<()> {
        self.prune(now)?;
        let (pending, next_sequence) = self.prepare(records, now.max(self.pruned_at))?;
        if pending.is_empty() {
            return Ok(());
        }
        let mut state = State {
            next_sequence,
            trace_bytes: self.trace_bytes,
            metrics_bytes: self.metrics_bytes,
        };
        let mut batch = self.batch();
        self.stage_updates(&pending, &mut batch, &mut state)?;
        self.evict_for_capacity(&pending, &mut batch, &mut state)?;
        self.stage_pending(pending, &mut batch);
        self.stage_state(&mut batch, state);
        batch.commit().context("commit observation records")?;
        self.apply(state);
        Ok(())
    }

    pub(super) fn prune(&mut self, now: u64) -> Result<()> {
        let now = now.max(self.pruned_at);
        let mut state = State {
            next_sequence: self.next_sequence,
            trace_bytes: self.trace_bytes,
            metrics_bytes: self.metrics_bytes,
        };
        let mut batch = self.batch();
        let traces = self.prune_kind(false, now, &mut batch, &mut state.trace_bytes)?;
        let metrics = self.prune_kind(true, now, &mut batch, &mut state.metrics_bytes)?;
        if traces == 0 && metrics == 0 {
            return Ok(());
        }
        self.stage_state(&mut batch, state);
        batch.insert(&self.meta, PRUNE_TIME, now.to_be_bytes());
        batch.commit().context("prune observation records")?;
        self.pruned_at = now;
        self.apply(state);
        Ok(())
    }

    pub(super) fn get(&self, pid: u32, id: u64, now: u64) -> Result<Option<Value>> {
        let key = trace_key(pid, id);
        let Some(value) = self.records.get(key.as_slice())? else {
            return Ok(None);
        };
        let header = decode_header(&key, &value)?;
        if expired(header.at_ms, now.max(self.pruned_at)) {
            return Ok(None);
        }
        decode_data(&value).map(Some)
    }

    pub(super) fn recent(&self, metrics: bool, limit: usize, now: u64) -> Result<Vec<Value>> {
        self.before(metrics, limit, now, u64::MAX)
    }

    pub(super) fn page(
        &self,
        metrics: bool,
        limit: usize,
        now: u64,
        cursor: Option<&str>,
    ) -> Result<(Vec<Value>, Option<String>)> {
        let limit = limit.min(MAX_READ_SCAN);
        let snapshot = self.db.snapshot();
        let kind = if metrics { METRICS } else { TRACE };
        let (start, _) = time_range(kind, u64::MAX);
        let end = if let Some(cursor) = cursor {
            let expected_len = if metrics { 34 } else { 42 };
            ensure!(
                cursor.len() == expected_len && cursor.bytes().all(|byte| byte.is_ascii_hexdigit()),
                "invalid observation cursor"
            );
            let mut key = Vec::with_capacity(cursor.len() / 2);
            for pair in cursor.as_bytes().as_chunks::<2>().0 {
                let digits = std::str::from_utf8(pair).context("invalid observation cursor")?;
                key.push(u8::from_str_radix(digits, 16).context("invalid observation cursor")?);
            }
            decode_candidate(&key, metrics).context("invalid observation cursor")?;
            key
        } else {
            vec![kind + 1]
        };
        if limit == 0 {
            return Ok((Vec::new(), None));
        }
        let iter = if metrics {
            snapshot.range(&self.records, start..end)
        } else {
            snapshot.range(&self.indexes, start..end)
        };
        self.collect_recent(iter, &snapshot, metrics, limit, now)
    }

    pub(super) fn before(
        &self,
        metrics: bool,
        limit: usize,
        now: u64,
        before_ms: u64,
    ) -> Result<Vec<Value>> {
        let limit = limit.min(MAX_READ_SCAN);
        if limit == 0 {
            return Ok(Vec::new());
        }
        let snapshot = self.db.snapshot();
        let (start, end) = time_range(if metrics { METRICS } else { TRACE }, before_ms);
        let iter = if metrics {
            snapshot.range(&self.records, start..end)
        } else {
            snapshot.range(&self.indexes, start..end)
        };
        self.collect_recent(iter, &snapshot, metrics, limit, now)
            .map(|(values, _)| values)
    }

    pub(super) fn bytes(&self) -> u64 {
        self.trace_bytes.saturating_add(self.metrics_bytes)
    }

    fn prepare(&self, records: Vec<Record>, now: u64) -> Result<(Vec<Pending>, u64)> {
        ensure!(
            records.len() <= MAX_PUT_RECORDS,
            "observation batch exceeds {MAX_PUT_RECORDS} records"
        );
        let mut pending = Vec::new();
        let mut traces = HashMap::<(u32, u64), usize>::new();
        let mut next_sequence = self.next_sequence;
        for record in records {
            let next = match record {
                Record::Trace {
                    pid,
                    id,
                    at_ms,
                    data,
                } => self.prepare_trace(pid, id, at_ms, data, now),
                Record::Metrics { at_ms, data } => {
                    if expired(at_ms, now) {
                        continue;
                    }
                    next_sequence = next_sequence
                        .checked_add(1)
                        .context("observation metrics sequence exhausted")?;
                    let key = metrics_key(at_ms, next_sequence - 1);
                    self.prepare_pending(key, None, at_ms, data, true)
                }
            }?;
            let Some(next) = next else {
                continue;
            };
            if next.metrics {
                pending.push(next);
            } else if let Some((pid, id)) = trace_identity(&next.key)? {
                if let Some(position) = traces.get(&(pid, id)).copied() {
                    let Some(slot) = pending.get_mut(position) else {
                        bail!("observation trace batch index is invalid");
                    };
                    if should_replace(&next.key, &slot.value, &next.value)? {
                        *slot = next;
                    }
                } else {
                    traces.insert((pid, id), pending.len());
                    pending.push(next);
                }
            }
        }
        self.check_pending_budgets(&pending)?;
        Ok((pending, next_sequence))
    }

    fn prepare_trace(
        &self,
        pid: u32,
        id: u64,
        at_ms: u64,
        data: Value,
        now: u64,
    ) -> Result<Option<Pending>> {
        if expired(at_ms, now) {
            return Ok(None);
        }
        let key = trace_key(pid, id);
        let index_key = trace_index_key(pid, id, at_ms);
        let pending = self.prepare_pending(key, Some(index_key), at_ms, data, false)?;
        if let Some(next) = &pending
            && let Some(old) = self.records.get(&next.key)?
            && !should_replace(&next.key, &old, &next.value)?
        {
            return Ok(None);
        }
        Ok(pending)
    }

    fn prepare_pending(
        &self,
        key: Vec<u8>,
        index_key: Option<Vec<u8>>,
        at_ms: u64,
        data: Value,
        metrics: bool,
    ) -> Result<Option<Pending>> {
        let data = serde_json::to_vec(&data).context("encode observation data")?;
        ensure!(
            data.len() <= MAX_RECORD_BYTES,
            "observation record exceeds {MAX_RECORD_BYTES} bytes"
        );
        let mut value = Vec::new();
        value
            .try_reserve_exact(8 + data.len())
            .context("reserve observation record")?;
        value.extend_from_slice(&at_ms.to_be_bytes());
        value.extend_from_slice(&data);
        let logical_bytes = u64::try_from(key.len())?
            .checked_add(u64::try_from(value.len())?)
            .context("observation record size overflow")?;
        Ok(Some(Pending {
            key,
            index_key,
            value,
            logical_bytes,
            metrics,
        }))
    }

    fn check_pending_budgets(&self, pending: &[Pending]) -> Result<()> {
        let mut traces = 0_u64;
        let mut metrics = 0_u64;
        for record in pending {
            if record.metrics {
                metrics = metrics
                    .checked_add(record.logical_bytes)
                    .context("observation metrics batch size overflow")?;
            } else {
                traces = traces
                    .checked_add(record.logical_bytes)
                    .context("observation trace batch size overflow")?;
            }
        }
        ensure!(
            traces <= self.trace_budget,
            "observation trace batch exceeds budget"
        );
        ensure!(
            metrics <= self.metrics_budget,
            "observation metrics batch exceeds budget"
        );
        Ok(())
    }

    fn stage_updates(
        &self,
        pending: &[Pending],
        batch: &mut OwnedWriteBatch,
        state: &mut State,
    ) -> Result<()> {
        for record in pending {
            if record.metrics {
                state.metrics_bytes = state
                    .metrics_bytes
                    .checked_add(record.logical_bytes)
                    .context("observation metrics bytes overflow")?;
                continue;
            }
            if let Some(value) = self.records.get(record.key.as_slice())? {
                let old = decode_header(&record.key, &value)?;
                state.trace_bytes = state
                    .trace_bytes
                    .checked_sub(old.logical_bytes)
                    .context("observation trace accounting underflow")?;
                let (pid, id) =
                    trace_identity(&record.key)?.context("observation trace key is invalid")?;
                batch.remove(&self.indexes, trace_index_key(pid, id, old.at_ms));
            }
            state.trace_bytes = state
                .trace_bytes
                .checked_add(record.logical_bytes)
                .context("observation trace bytes overflow")?;
        }
        Ok(())
    }

    fn evict_for_capacity(
        &self,
        pending: &[Pending],
        batch: &mut OwnedWriteBatch,
        state: &mut State,
    ) -> Result<()> {
        let excluded: HashSet<&[u8]> = pending.iter().map(|record| record.key.as_slice()).collect();
        self.evict_kind(false, &excluded, batch, &mut state.trace_bytes)?;
        self.evict_kind(true, &excluded, batch, &mut state.metrics_bytes)
    }

    fn evict_kind(
        &self,
        metrics: bool,
        excluded: &HashSet<&[u8]>,
        batch: &mut OwnedWriteBatch,
        bytes: &mut u64,
    ) -> Result<()> {
        let budget = self.budget(metrics);
        for item in self.oldest(metrics).take(MAX_EVICTION_SCAN) {
            if *bytes <= budget {
                return Ok(());
            }
            let key = item.key().context("read observation eviction key")?;
            let candidate = decode_candidate(&key, metrics)?;
            if excluded.contains(candidate.primary_key.as_slice()) {
                continue;
            }
            let removed = self.stage_remove(&candidate, batch)?;
            *bytes = bytes
                .checked_sub(removed)
                .context("observation eviction accounting underflow")?;
        }
        ensure!(*bytes <= budget, "observation eviction scan limit reached");
        Ok(())
    }

    fn stage_pending(&self, pending: Vec<Pending>, batch: &mut OwnedWriteBatch) {
        for record in pending {
            batch.insert(&self.records, record.key, record.value);
            if let Some(key) = record.index_key {
                batch.insert(&self.indexes, key, Vec::new());
            }
        }
    }

    fn prune_kind(
        &self,
        metrics: bool,
        now: u64,
        batch: &mut OwnedWriteBatch,
        bytes: &mut u64,
    ) -> Result<usize> {
        let mut removed = 0_usize;
        for item in self.oldest(metrics).take(PRUNE_PER_KIND) {
            let key = item.key().context("read observation prune key")?;
            let candidate = decode_candidate(&key, metrics)?;
            if !expired(candidate.at_ms, now) && *bytes <= self.budget(metrics) {
                break;
            }
            let logical_bytes = self.stage_remove(&candidate, batch)?;
            *bytes = bytes
                .checked_sub(logical_bytes)
                .context("observation prune accounting underflow")?;
            removed += 1;
        }
        Ok(removed)
    }

    fn stage_remove(&self, candidate: &Candidate, batch: &mut OwnedWriteBatch) -> Result<u64> {
        let value = self
            .records
            .get(candidate.primary_key.as_slice())?
            .context("observation index points to a missing record")?;
        let header = decode_header(&candidate.primary_key, &value)?;
        ensure!(
            header.at_ms == candidate.at_ms,
            "observation index timestamp does not match its record"
        );
        batch.remove(&self.records, candidate.primary_key.clone());
        if let Some(key) = &candidate.index_key {
            batch.remove(&self.indexes, key.clone());
        }
        Ok(header.logical_bytes)
    }

    fn collect_recent(
        &self,
        iter: fjall::Iter,
        snapshot: &Snapshot,
        metrics: bool,
        limit: usize,
        now: u64,
    ) -> Result<(Vec<Value>, Option<String>)> {
        let mut values = Vec::new();
        let mut last_key = None;
        let mut read_bytes = 0_usize;
        for item in iter.rev().take(MAX_READ_SCAN) {
            if values.len() >= limit {
                break;
            }
            let key = item.key().context("read recent observation key")?;
            let candidate = decode_candidate(&key, metrics)?;
            if expired(candidate.at_ms, now.max(self.pruned_at)) {
                break;
            }
            let value = snapshot
                .get(&self.records, candidate.primary_key.as_slice())?
                .context("observation index points to a missing record")?;
            let header = decode_header(&candidate.primary_key, &value)?;
            ensure!(
                header.at_ms == candidate.at_ms,
                "observation index timestamp does not match its record"
            );
            if !fits(
                read_bytes as u64,
                header.data_len as u64,
                MAX_READ_BYTES as u64,
            ) {
                break;
            }
            values.push(decode_data(&value)?);
            read_bytes += header.data_len;
            last_key = Some(key.to_vec());
        }
        let cursor = last_key.map(|key| key.iter().map(|byte| format!("{byte:02x}")).collect());
        Ok((values, cursor))
    }

    fn oldest(&self, metrics: bool) -> fjall::Iter {
        if metrics {
            self.records.prefix([METRICS])
        } else {
            self.indexes.prefix([TRACE])
        }
    }

    fn budget(&self, metrics: bool) -> u64 {
        if metrics {
            self.metrics_budget
        } else {
            self.trace_budget
        }
    }

    fn batch(&self) -> OwnedWriteBatch {
        self.db.batch().durability(Some(PersistMode::SyncAll))
    }

    fn read_state(&self) -> Result<State> {
        match self.meta.get(STATE_KEY)? {
            Some(value) => decode_state(&value),
            None => Ok(State {
                next_sequence: 0,
                trace_bytes: 0,
                metrics_bytes: 0,
            }),
        }
    }

    fn stage_state(&self, batch: &mut OwnedWriteBatch, state: State) {
        batch.insert(&self.meta, STATE_KEY, encode_state(state));
    }

    fn apply(&mut self, state: State) {
        self.next_sequence = state.next_sequence;
        self.trace_bytes = state.trace_bytes;
        self.metrics_bytes = state.metrics_bytes;
    }
}

fn trace_key(pid: u32, id: u64) -> Vec<u8> {
    let mut key = Vec::with_capacity(13);
    key.push(TRACE);
    key.extend_from_slice(&pid.to_be_bytes());
    key.extend_from_slice(&id.to_be_bytes());
    key
}

fn trace_index_key(pid: u32, id: u64, at_ms: u64) -> Vec<u8> {
    let mut key = Vec::with_capacity(21);
    key.push(TRACE);
    key.extend_from_slice(&at_ms.to_be_bytes());
    key.extend_from_slice(&pid.to_be_bytes());
    key.extend_from_slice(&id.to_be_bytes());
    key
}

fn metrics_key(at_ms: u64, sequence: u64) -> Vec<u8> {
    let mut key = Vec::with_capacity(17);
    key.push(METRICS);
    key.extend_from_slice(&at_ms.to_be_bytes());
    key.extend_from_slice(&sequence.to_be_bytes());
    key
}

fn time_range(kind: u8, before_ms: u64) -> (Vec<u8>, Vec<u8>) {
    let mut end = Vec::with_capacity(9);
    end.push(kind);
    end.extend_from_slice(&before_ms.to_be_bytes());
    (vec![kind], end)
}

fn trace_identity(key: &[u8]) -> Result<Option<(u32, u64)>> {
    if key.len() != 13 || key.first() != Some(&TRACE) {
        return Ok(None);
    }
    let pid = u32::from_be_bytes(key[1..5].try_into()?);
    let id = u64::from_be_bytes(key[5..13].try_into()?);
    Ok(Some((pid, id)))
}

fn decode_candidate(key: &[u8], metrics: bool) -> Result<Candidate> {
    if metrics {
        ensure!(
            key.len() == 17 && key.first() == Some(&METRICS),
            "invalid metrics key"
        );
        let at_ms = u64::from_be_bytes(key[1..9].try_into()?);
        return Ok(Candidate {
            primary_key: key.to_vec(),
            index_key: None,
            at_ms,
        });
    }
    ensure!(
        key.len() == 21 && key.first() == Some(&TRACE),
        "invalid trace index key"
    );
    let at_ms = u64::from_be_bytes(key[1..9].try_into()?);
    let pid = u32::from_be_bytes(key[9..13].try_into()?);
    let id = u64::from_be_bytes(key[13..21].try_into()?);
    Ok(Candidate {
        primary_key: trace_key(pid, id),
        index_key: Some(key.to_vec()),
        at_ms,
    })
}

fn decode_header(key: &[u8], value: &[u8]) -> Result<Header> {
    let timestamp = value.get(..8).context("observation record is truncated")?;
    let data = value.get(8..).context("observation record is truncated")?;
    ensure!(
        !data.is_empty() && data.len() <= MAX_RECORD_BYTES,
        "invalid observation record size"
    );
    let logical_bytes = u64::try_from(key.len())?
        .checked_add(u64::try_from(value.len())?)
        .context("observation record size overflow")?;
    Ok(Header {
        at_ms: u64::from_be_bytes(timestamp.try_into()?),
        data_len: data.len(),
        logical_bytes,
    })
}

fn decode_data(value: &[u8]) -> Result<Value> {
    let data = value.get(8..).context("observation record is truncated")?;
    serde_json::from_slice(data).context("decode observation data")
}

fn encode_state(state: State) -> Vec<u8> {
    let mut value = Vec::with_capacity(25);
    value.push(STATE_VERSION);
    value.extend_from_slice(&state.next_sequence.to_be_bytes());
    value.extend_from_slice(&state.trace_bytes.to_be_bytes());
    value.extend_from_slice(&state.metrics_bytes.to_be_bytes());
    value
}

fn decode_state(value: &[u8]) -> Result<State> {
    ensure!(
        value.len() == 25 && value.first() == Some(&STATE_VERSION),
        "invalid observation metadata"
    );
    Ok(State {
        next_sequence: u64::from_be_bytes(value[1..9].try_into()?),
        trace_bytes: u64::from_be_bytes(value[9..17].try_into()?),
        metrics_bytes: u64::from_be_bytes(value[17..25].try_into()?),
    })
}

fn should_replace(key: &[u8], old: &[u8], new: &[u8]) -> Result<bool> {
    let terminal = |data: Value| {
        let response_status = data["response_status"].as_u64();
        data["cancelled"] == true
            || response_status.is_some_and(|status| !(200..300).contains(&status))
            || (response_status.is_some() && data["stream"] != true)
            || data["stream_completed"].is_boolean()
    };
    Ok(supersedes(
        decode_header(key, old)?.at_ms,
        terminal(decode_data(old)?),
        decode_header(key, new)?.at_ms,
        terminal(decode_data(new)?),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::{
        path::PathBuf,
        sync::atomic::{AtomicU64, Ordering},
        time::{SystemTime, UNIX_EPOCH},
    };

    static NEXT_DIR: AtomicU64 = AtomicU64::new(0);
    const NOW: u64 = 1_000_000;

    struct TestDir(PathBuf);

    impl TestDir {
        fn new() -> Result<Self> {
            let sequence = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
            let nonce = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
            let path = std::env::temp_dir().join(format!(
                "btr-observation-store-{}-{nonce}-{sequence}",
                std::process::id()
            ));
            std::fs::create_dir(&path)?;
            Ok(Self(path))
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn trace(pid: u32, id: u64, at_ms: u64, value: Value) -> Record {
        Record::Trace {
            pid,
            id,
            at_ms,
            data: value,
        }
    }

    fn metrics(at_ms: u64, value: Value) -> Record {
        Record::Metrics { at_ms, data: value }
    }

    #[test]
    fn pruned_terminal_cannot_reappear_pending_after_clock_rollback() -> Result<()> {
        let dir = TestDir::new()?;
        let mut store = Store::open(&dir.0)?;
        store.put(
            vec![trace(7, 1, NOW, json!({"stream_completed":false}))],
            NOW,
        )?;
        let expiry = NOW + RETENTION_MS;
        store.prune(expiry)?;
        drop(store);
        let mut store = Store::open(&dir.0)?;
        store.put(
            vec![trace(7, 1, NOW, json!({"stream_completed":null}))],
            expiry - 1,
        )?;
        assert!(store.get(7, 1, expiry - 1)?.is_none());
        Ok(())
    }

    #[test]
    fn page_paginates_same_timestamp_metrics_and_traces() -> Result<()> {
        let dir = TestDir::new()?;
        let mut store = Store::open(&dir.0)?;
        store.put(
            vec![
                metrics(NOW, json!({"sequence": 1})),
                metrics(NOW, json!({"sequence": 2})),
                metrics(NOW, json!({"sequence": 3})),
                trace(7, 1, NOW, json!({"sequence": 1})),
                trace(7, 2, NOW, json!({"sequence": 2})),
                trace(7, 3, NOW, json!({"sequence": 3})),
            ],
            NOW,
        )?;

        for kind in [true, false] {
            let expected = store.recent(kind, 3, NOW)?;
            assert_eq!(expected.len(), 3);
            let mut values = Vec::new();
            let mut cursor = None;
            for _ in 0..4 {
                let (page, next) = store.page(kind, 1, NOW, cursor.as_deref())?;
                values.extend(page);
                let Some(next) = next else {
                    break;
                };
                cursor = Some(next);
            }
            assert_eq!(values, expected);
        }
        Ok(())
    }

    #[test]
    fn same_admission_terminal_rows_reject_stale_pending() -> Result<()> {
        let dir = TestDir::new()?;
        let mut store = Store::open(&dir.0)?;
        for (id, terminal) in [
            (1, json!({"response_status":200,"stream":false})),
            (2, json!({"response_status":500,"stream":true})),
            (3, json!({"stream_completed":false})),
        ] {
            store.put(vec![trace(7, id, NOW, terminal.clone())], NOW)?;
            store.put(
                vec![trace(
                    7,
                    id,
                    NOW,
                    json!({"response_status":null,"stream":true,"pending":true}),
                )],
                NOW,
            )?;
            assert_eq!(store.get(7, id, NOW)?, Some(terminal));

            let newer = json!({"response_status":null,"stream":true,"newer":id});
            store.put(vec![trace(7, id, NOW + 1, newer.clone())], NOW + 1)?;
            assert_eq!(store.get(7, id, NOW + 1)?, Some(newer));
        }
        Ok(())
    }

    #[test]
    #[ignore = "subprocess for an unclean history writer exit"]
    fn write_and_exit() -> Result<()> {
        if std::env::var_os("BTR_TEST_OBSERVATION_CHILD").is_none() {
            return Ok(());
        }
        let mut store = Store::open(Path::new("."))?;
        store.put(
            vec![trace(7, 9, NOW, json!({"stream_completed":null}))],
            NOW,
        )?;
        store.put(
            vec![
                trace(7, 9, NOW, json!({"stream_completed":false})),
                metrics(NOW, json!(17)),
            ],
            NOW,
        )?;
        std::process::exit(47);
    }

    #[test]
    fn committed_batch_survives_exit_without_destructors() -> Result<()> {
        let dir = TestDir::new()?;
        let status = std::process::Command::new(std::env::current_exe()?)
            .current_dir(&dir.0)
            .env("BTR_TEST_OBSERVATION_CHILD", "1")
            .args([
                "--ignored",
                "--exact",
                "observation::store::tests::write_and_exit",
            ])
            .status()?;
        assert_eq!(status.code(), Some(47));
        let mut store = Store::open(&dir.0)?;
        let expected = json!({"stream_completed":false});
        assert_eq!(store.get(7, 9, NOW)?.as_ref(), Some(&expected));
        assert_eq!(store.recent(false, 2, NOW)?, vec![expected]);
        assert_eq!(store.recent(true, 2, NOW)?, vec![json!(17)]);
        assert!(store.bytes() > 0);
        store.prune(NOW + RETENTION_MS)?;
        assert_eq!(store.bytes(), 0);
        Ok(())
    }

    #[test]
    fn reopen_update_and_metric_sequence() -> Result<()> {
        let dir = TestDir::new()?;
        let mut store = Store::open(&dir.0)?;
        store.put(
            vec![
                trace(7, 9, NOW, json!({"version":1})),
                metrics(NOW, json!({"sample":1})),
                metrics(NOW, json!({"sample":2})),
            ],
            NOW,
        )?;
        drop(store);
        let mut store = Store::open(&dir.0)?;
        assert_eq!(store.get(7, 9, NOW)?, Some(json!({"version":1})));
        store.put(
            vec![
                trace(7, 9, NOW + 1, json!({"version":2})),
                metrics(NOW, json!({"sample":3})),
            ],
            NOW + 1,
        )?;
        assert_eq!(store.get(7, 9, NOW + 1)?, Some(json!({"version":2})));
        assert_eq!(store.recent(false, 10, NOW + 1)?.len(), 1);
        assert_eq!(store.recent(true, 10, NOW + 1)?.len(), 3);
        Ok(())
    }

    #[test]
    fn idle_prune_is_bounded_and_eventually_deletes() -> Result<()> {
        let dir = TestDir::new()?;
        let mut store = Store::open(&dir.0)?;
        let records = (0..(PRUNE_PER_KIND * 2 + 2))
            .map(|id| trace(1, id as u64, NOW, json!({"id":id})))
            .collect();
        store.put(records, NOW)?;
        let initial = store.bytes();
        let expiry = NOW + RETENTION_MS;
        assert_eq!(store.get(1, 0, expiry)?, None);
        store.prune(expiry)?;
        assert!(store.bytes() < initial && store.bytes() > 0);
        store.prune(expiry)?;
        assert!(store.bytes() > 0);
        store.prune(expiry)?;
        assert_eq!(store.bytes(), 0);
        Ok(())
    }

    #[test]
    fn recent_and_before_are_ordered_with_exclusive_bound() -> Result<()> {
        let dir = TestDir::new()?;
        let mut store = Store::open(&dir.0)?;
        store.put(
            vec![
                trace(7, 3, 30, json!({"at_ms":30})),
                trace(7, 1, 10, json!({"at_ms":10})),
                trace(7, 2, 20, json!({"at_ms":20})),
                metrics(300, json!({"at_ms":300})),
                metrics(100, json!({"at_ms":100})),
                metrics(200, json!({"at_ms":200})),
            ],
            300,
        )?;
        assert_eq!(
            store.recent(false, 2, 300)?,
            vec![json!({"at_ms":30}), json!({"at_ms":20})]
        );
        assert_eq!(
            store.before(true, 10, 300, 300)?,
            vec![json!({"at_ms":200}), json!({"at_ms":100})]
        );
        assert_eq!(
            store.before(true, 10, 300, 200)?,
            vec![json!({"at_ms":100})]
        );
        assert!(store.before(false, 10, 300, 0)?.is_empty());
        Ok(())
    }

    #[test]
    fn separate_budgets_enforce_cap_without_evicting_metrics() -> Result<()> {
        let dir = TestDir::new()?;
        let mut store = Store::open(&dir.0)?;
        store.trace_budget = 256;
        store.metrics_budget = 256;
        let metric = json!({"at_ms":NOW,"padding":"m".repeat(80)});
        store.put(vec![metrics(NOW, metric.clone())], NOW)?;
        for id in 0..12 {
            let value = json!({"id":id,"padding":"t".repeat(80)});
            store.put(vec![trace(7, id, NOW + id, value)], NOW)?;
            assert!(store.bytes() <= store.trace_budget + store.metrics_budget);
            assert!(store.trace_bytes <= store.trace_budget);
            assert_eq!(store.get(7, 99, NOW)?, None);
            assert_eq!(store.recent(true, 10, NOW)?.first(), Some(&metric));
        }
        assert!(store.recent(false, 20, NOW)?.len() < 12);
        Ok(())
    }

    #[test]
    fn read_budget_and_record_size_are_enforced() -> Result<()> {
        let dir = TestDir::new()?;
        let mut store = Store::open(&dir.0)?;
        let data = Value::String("x".repeat(MAX_RECORD_BYTES - 2));
        let records = (0..25)
            .map(|sequence| metrics(NOW + sequence, data.clone()))
            .collect();
        store.put(records, NOW)?;
        let values = store.recent(true, 25, NOW)?;
        assert_eq!(values.len(), MAX_READ_BYTES / MAX_RECORD_BYTES);
        let read_bytes = values.iter().try_fold(0_usize, |total, value| {
            total
                .checked_add(serde_json::to_vec(value)?.len())
                .context("read size overflow")
        })?;
        assert_eq!(read_bytes, MAX_READ_BYTES);
        let before = store.bytes();
        let oversized = Value::String("x".repeat(MAX_RECORD_BYTES));
        assert!(store.put(vec![metrics(NOW, oversized)], NOW).is_err());
        assert_eq!(store.bytes(), before);
        Ok(())
    }
}
