use super::{Intent, Settlement, Summary};
use ai_deals_core::{
    core::{
        MAX_CLOUD, MAX_PENALTIES, MAX_SESSIONS,
        recovery::{RecoverySnapshot, SessionAffinity},
    },
    domain::{Gpu, Venue},
};
use anyhow::{Context, Result, bail};
use fjall::{Database, Keyspace, KeyspaceCreateOptions, OwnedWriteBatch, PersistMode};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    collections::{HashMap, VecDeque},
    hash::Hash,
    path::Path,
    time::{SystemTime, UNIX_EPOCH},
};

const SCHEMA: &[u8] = b"orchestration-store-v1";
const SCHEMA_KEY: &str = "schema";
const HIGH_WATER_KEY: &str = "high-water";
const SUMMARY_KEY: &str = "summary";
const HISTORY_COUNT_KEY: &str = "history-count";
const SNAPSHOT_KEY: &str = "recovery-snapshot";
const MAX_HISTORY: usize = 4_096;
const MAX_PENDING: usize = MAX_CLOUD + Gpu::TOTAL_SLOTS;
const MAX_INTENT_BYTES: usize = 64 * 1024;
const MAX_SNAPSHOT_BYTES: usize = 16 * 1024 * 1024;
const MAX_SELLER_FAILURES: usize = MAX_PENALTIES;

#[derive(Debug, Serialize, Deserialize)]
struct Attempt {
    intent: Intent,
    settlement: Option<Settlement>,
}

pub(super) struct Store {
    db: Database,
    meta: Keyspace,
    pending: Keyspace,
    history: Keyspace,
}

impl Store {
    pub(super) fn open(dir: &Path) -> Result<Self> {
        let db = Database::builder(dir.join("orchestration-v1"))
            .open()
            .context("open durable orchestration database")?;
        let meta = db.keyspace("meta", KeyspaceCreateOptions::default)?;
        let pending = db.keyspace("pending", KeyspaceCreateOptions::default)?;
        let history = db.keyspace("history", KeyspaceCreateOptions::default)?;
        let mut store = Self {
            db,
            meta,
            pending,
            history,
        };
        store.initialize()?;
        store.recover_pending()?;
        Ok(store)
    }

    pub(super) fn begin(&mut self, intent: &Intent) -> Result<u64> {
        super::validate(intent)?;
        if self.pending_len()? >= MAX_PENDING {
            bail!("durable pending attempt limit of {MAX_PENDING} reached");
        }
        let high_water = self.high_water()?;
        let id = high_water
            .checked_add(1)
            .context("durable attempt ID space exhausted")?;
        let attempt = Attempt {
            intent: intent.clone(),
            settlement: None,
        };
        let body = encode(&attempt, MAX_INTENT_BYTES, "durable intent")?;
        let mut summary = self.summary()?;
        summary.attempts = summary
            .attempts
            .checked_add(1)
            .context("durable attempt summary overflow")?;
        let mut batch = self.batch();
        batch.insert(&self.pending, id_key(id), body);
        batch.insert(&self.meta, HIGH_WATER_KEY, id.to_be_bytes().to_vec());
        batch.insert(&self.meta, SUMMARY_KEY, encode(&summary, 1024, "summary")?);
        batch.commit().context("commit durable attempt")?;
        Ok(id)
    }

    pub(super) fn settle(&mut self, id: u64, result: &Settlement) -> Result<()> {
        let key = id_key(id);
        if let Some(body) = self.pending.get(key)? {
            return self.settle_pending(id, key, &body, result);
        }
        self.check_duplicate(&key, result)
    }

    pub(super) fn summary(&mut self) -> Result<Summary> {
        read_json(self.meta.get(SUMMARY_KEY)?, "durable summary")
    }

    pub(super) fn load(&mut self) -> Result<RecoverySnapshot> {
        self.read_snapshot()
    }

    pub(super) fn checkpoint(&mut self, snapshot: RecoverySnapshot) -> Result<()> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .context("system clock is before the Unix epoch")?;
        let now_ms =
            i64::try_from(now.as_millis()).context("system clock milliseconds overflow")?;
        self.checkpoint_at(snapshot, now_ms)
    }

    fn initialize(&self) -> Result<()> {
        match self.meta.get(SCHEMA_KEY)? {
            Some(version) if version.as_slice() == SCHEMA => Ok(()),
            Some(_) => bail!("unsupported durable orchestration schema"),
            None => self.create_schema(),
        }
    }

    fn create_schema(&self) -> Result<()> {
        if self.meta.iter().next().is_some()
            || self.pending.iter().next().is_some()
            || self.history.iter().next().is_some()
        {
            bail!("durable database has records but no schema");
        }
        let mut batch = self.batch();
        batch.insert(&self.meta, SCHEMA_KEY, SCHEMA);
        batch.insert(&self.meta, HIGH_WATER_KEY, 0_u64.to_be_bytes().to_vec());
        batch.insert(&self.meta, HISTORY_COUNT_KEY, 0_u64.to_be_bytes().to_vec());
        batch.insert(
            &self.meta,
            SUMMARY_KEY,
            encode(&Summary::default(), 1024, "summary")?,
        );
        batch.commit().context("initialize durable schema")
    }

    fn batch(&self) -> OwnedWriteBatch {
        self.db.batch().durability(Some(PersistMode::SyncAll))
    }

    fn high_water(&self) -> Result<u64> {
        let body = self
            .meta
            .get(HIGH_WATER_KEY)?
            .context("durable high-water mark is missing")?;
        let bytes: [u8; 8] = body
            .as_slice()
            .try_into()
            .context("invalid durable high-water mark")?;
        Ok(u64::from_be_bytes(bytes))
    }

    fn pending_len(&self) -> Result<usize> {
        let mut len = 0_usize;
        for item in self.pending.iter().take(MAX_PENDING + 1) {
            item.key().context("read durable pending key")?;
            len += 1;
        }
        Ok(len)
    }

    fn history_count(&self) -> Result<usize> {
        let body = self
            .meta
            .get(HISTORY_COUNT_KEY)?
            .context("durable history count is missing")?;
        let bytes: [u8; 8] = body
            .as_slice()
            .try_into()
            .context("invalid durable history count")?;
        usize::try_from(u64::from_be_bytes(bytes)).context("durable history count overflow")
    }

    fn put_history_count(&self, batch: &mut OwnedWriteBatch, count: usize) -> Result<()> {
        let count = u64::try_from(count).context("durable history count overflow")?;
        batch.insert(&self.meta, HISTORY_COUNT_KEY, count.to_be_bytes().to_vec());
        Ok(())
    }

    fn oldest_history_ids(&self, limit: usize) -> Result<Vec<u64>> {
        let mut ids = Vec::new();
        for item in self.history.iter().take(limit) {
            let key = item.key().context("read durable history key")?;
            let key: [u8; 8] = key
                .as_slice()
                .try_into()
                .context("invalid durable history key")?;
            ids.push(u64::from_be_bytes(key));
        }
        if ids.len() != limit {
            bail!("durable history count does not match its records");
        }
        Ok(ids)
    }

    fn settle_pending(
        &mut self,
        id: u64,
        key: [u8; 8],
        body: &[u8],
        result: &Settlement,
    ) -> Result<()> {
        let attempt: Attempt = decode(body, "durable pending attempt")?;
        if attempt.settlement.is_some() {
            bail!("durable pending attempt {id} already has a settlement");
        }
        let settled = Attempt {
            intent: attempt.intent,
            settlement: Some(*result),
        };
        let body = encode(&settled, MAX_INTENT_BYTES + 1024, "durable settlement")?;
        let mut summary = self.summary()?;
        add_settlement(&mut summary, result)?;
        let old_count = self.history_count()?;
        if old_count > MAX_HISTORY {
            bail!("durable history exceeds its retention bound");
        }
        let new_total = old_count.checked_add(1).context("history count overflow")?;
        let prune_count = new_total.saturating_sub(MAX_HISTORY);
        let oldest = self.oldest_history_ids(prune_count)?;
        let prune = prune_ids(oldest, [id], prune_count);
        let new_count = new_total - prune.len();
        let mut batch = self.batch();
        batch.remove(&self.pending, key);
        batch.insert(&self.history, key, body);
        batch.insert(&self.meta, SUMMARY_KEY, encode(&summary, 1024, "summary")?);
        self.put_history_count(&mut batch, new_count)?;
        remove_oldest(&mut batch, &self.history, &prune);
        batch.commit().context("commit durable settlement")
    }

    fn check_duplicate(&self, key: &[u8; 8], result: &Settlement) -> Result<()> {
        let Some(body) = self.history.get(key)? else {
            bail!("durable attempt ID is unknown or expired from retention");
        };
        let attempt: Attempt = decode(&body, "durable historical attempt")?;
        match attempt.settlement {
            Some(previous) if &previous == result => Ok(()),
            Some(_) => bail!("durable attempt already has a conflicting settlement"),
            None => bail!("durable historical attempt has no settlement"),
        }
    }

    fn recover_pending(&mut self) -> Result<()> {
        let pending = self.pending_attempts()?;
        let old_count = self.history_count()?;
        if old_count > MAX_HISTORY {
            bail!("durable history exceeds its retention bound");
        }
        if pending.is_empty() {
            return Ok(());
        }
        let new_total = old_count
            .checked_add(pending.len())
            .context("history count overflow")?;
        let prune_count = new_total.saturating_sub(MAX_HISTORY);
        let oldest = self.oldest_history_ids(prune_count)?;
        let new_ids = pending.iter().map(|(id, _)| *id);
        let prune = prune_ids(oldest, new_ids, prune_count);
        let new_count = new_total - prune.len();
        let mut summary = self.summary()?;
        let mut batch = self.batch();
        for (id, body) in &pending {
            let attempt: Attempt = decode(body, "durable interrupted attempt")?;
            if attempt.settlement.is_some() {
                bail!("durable pending attempt {} is already settled", id);
            }
            let unknown = Settlement::Failed(super::Failure {
                unknown: true,
                usage: None,
            });
            add_settlement(&mut summary, &unknown)?;
            let settled = Attempt {
                intent: attempt.intent,
                settlement: Some(unknown),
            };
            batch.remove(&self.pending, id_key(*id));
            batch.insert(
                &self.history,
                id_key(*id),
                encode(&settled, MAX_INTENT_BYTES + 1024, "durable recovery")?,
            );
        }
        batch.insert(&self.meta, SUMMARY_KEY, encode(&summary, 1024, "summary")?);
        self.put_history_count(&mut batch, new_count)?;
        remove_oldest(&mut batch, &self.history, &prune);
        batch
            .commit()
            .context("recover interrupted durable attempts")
    }

    fn pending_attempts(&self) -> Result<Vec<(u64, Vec<u8>)>> {
        let mut attempts = Vec::new();
        for item in self.pending.iter().take(MAX_PENDING + 1) {
            let (key, value) = item.into_inner().context("read durable pending attempt")?;
            let key: [u8; 8] = key
                .as_slice()
                .try_into()
                .context("invalid durable pending key")?;
            attempts.push((u64::from_be_bytes(key), value.to_vec()));
        }
        if attempts.len() > MAX_PENDING {
            bail!("durable pending attempt limit exceeded during recovery");
        }
        Ok(attempts)
    }

    fn read_snapshot(&self) -> Result<RecoverySnapshot> {
        match self.meta.get(SNAPSHOT_KEY)? {
            Some(body) => decode(&body, "durable recovery snapshot"),
            None => Ok(RecoverySnapshot::default()),
        }
    }

    fn checkpoint_at(&mut self, snapshot: RecoverySnapshot, now_ms: i64) -> Result<()> {
        validate_session_hashes(&snapshot.sessions)?;
        let previous = self.read_snapshot()?;
        validate_session_hashes(&previous.sessions)?;
        let merged = merge_snapshot(previous, snapshot, now_ms);
        let body = encode(&merged, MAX_SNAPSHOT_BYTES, "durable recovery snapshot")?;
        let mut batch = self.batch();
        batch.insert(&self.meta, SNAPSHOT_KEY, body);
        batch.commit().context("commit durable recovery checkpoint")
    }
}

fn add_settlement(summary: &mut Summary, settlement: &Settlement) -> Result<()> {
    let cost = match settlement {
        Settlement::Completed(completion) => {
            summary.completed = summary
                .completed
                .checked_add(1)
                .context("summary overflow")?;
            completion.cost_micro
        }
        Settlement::Failed(failure) => {
            summary.failed = summary.failed.checked_add(1).context("summary overflow")?;
            if failure.unknown {
                summary.unknown = summary.unknown.checked_add(1).context("summary overflow")?;
            }
            failure.usage.and_then(|usage| usage.cost_micro)
        }
    };
    if let Some(cost) = cost {
        summary.cost_micro = summary
            .cost_micro
            .checked_add(cost)
            .context("durable cost summary overflow")?;
    }
    Ok(())
}

fn encode<T: Serialize>(value: &T, limit: usize, what: &'static str) -> Result<Vec<u8>> {
    let body = serde_json::to_vec(value).with_context(|| format!("encode {what}"))?;
    if body.len() > limit {
        bail!("{what} exceeds its {limit}-byte limit");
    }
    Ok(body)
}

fn decode<T: DeserializeOwned>(body: &[u8], what: &'static str) -> Result<T> {
    serde_json::from_slice(body).with_context(|| format!("decode {what}"))
}

fn read_json<T: DeserializeOwned>(body: Option<impl AsRef<[u8]>>, what: &'static str) -> Result<T> {
    let body = body.with_context(|| format!("{what} is missing"))?;
    decode(body.as_ref(), what)
}

fn id_key(id: u64) -> [u8; 8] {
    id.to_be_bytes()
}

fn prune_ids(
    mut candidates: Vec<u64>,
    new_ids: impl IntoIterator<Item = u64>,
    count: usize,
) -> Vec<u64> {
    candidates.extend(new_ids);
    candidates.sort_unstable();
    candidates.dedup();
    candidates.truncate(count);
    candidates
}

fn remove_oldest(batch: &mut OwnedWriteBatch, history: &Keyspace, ids: &[u64]) {
    for id in ids {
        batch.remove(history, id_key(*id));
    }
}

fn valid_session_hash(hash: &str) -> bool {
    hash.len() == 64
        && hash
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn validate_session_hashes(sessions: &[SessionAffinity]) -> Result<()> {
    if sessions
        .iter()
        .any(|session| !valid_session_hash(&session.session_hash))
    {
        bail!("durable recovery snapshot contains an invalid session hash");
    }
    Ok(())
}

fn merge_snapshot(
    previous: RecoverySnapshot,
    incoming: RecoverySnapshot,
    now_ms: i64,
) -> RecoverySnapshot {
    RecoverySnapshot {
        sessions: merge_records(
            previous.sessions,
            incoming.sessions,
            MAX_SESSIONS,
            |row| row.session_hash.clone(),
            |_| true,
            |current, incoming| {
                if incoming.committed_at_ms >= current.committed_at_ms {
                    *current = incoming;
                }
            },
        ),
        credit_pauses: merge_records(
            previous.credit_pauses,
            incoming.credit_pauses,
            Venue::ALL.len(),
            |row| row.venue,
            |row| row.until_ms > now_ms,
            |current, incoming| current.until_ms = current.until_ms.max(incoming.until_ms),
        ),
        cooldowns: merge_records(
            previous.cooldowns,
            incoming.cooldowns,
            Venue::ALL.len(),
            |row| row.venue,
            |row| row.until_ms > now_ms,
            |current, incoming| current.until_ms = current.until_ms.max(incoming.until_ms),
        ),
        seller_failures: merge_records(
            previous.seller_failures,
            incoming.seller_failures,
            MAX_SELLER_FAILURES,
            |row| (row.venue, row.model.clone(), row.seller.clone()),
            |row| row.until_ms > now_ms,
            |current, incoming| current.until_ms = current.until_ms.max(incoming.until_ms),
        ),
        model_failures: merge_records(
            previous.model_failures,
            incoming.model_failures,
            MAX_PENALTIES,
            |row| (row.venue, row.model.clone()),
            |row| row.until_ms > now_ms,
            |current, incoming| current.until_ms = current.until_ms.max(incoming.until_ms),
        ),
    }
}

fn merge_records<T, K>(
    previous: Vec<T>,
    incoming: Vec<T>,
    limit: usize,
    key: impl Fn(&T) -> K,
    active: impl Fn(&T) -> bool,
    merge: impl Fn(&mut T, T),
) -> Vec<T>
where
    K: Eq + Hash + Clone,
{
    let mut values = HashMap::new();
    let mut order = VecDeque::new();
    for record in previous
        .into_iter()
        .chain(incoming)
        .filter(|row| active(row))
    {
        let record_key = key(&record);
        if let Some(previous) = values.get_mut(&record_key) {
            merge(previous, record);
            continue;
        }
        if values.len() >= limit
            && !order.is_empty()
            && let Some(oldest) = order.pop_front()
        {
            values.remove(&oldest);
        }
        order.push_back(record_key.clone());
        values.insert(record_key, record);
    }
    order
        .into_iter()
        .filter_map(|record_key| values.remove(&record_key))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use ai_deals_core::{
        core::recovery::{Cooldown, CreditPause, SessionAffinity},
        domain::{ModelId, SellerId},
    };
    use std::{
        fs,
        path::PathBuf,
        sync::atomic::{AtomicU64, Ordering},
    };

    static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

    struct TestDir(PathBuf);

    impl TestDir {
        fn new() -> Self {
            let sequence = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "btr-durable-store-{}-{sequence}",
                std::process::id()
            ));
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn intent(request_id: u64) -> Intent {
        Intent {
            request_id,
            session: Some("a".repeat(64)),
            target: super::super::Target::Gpu(Gpu::Rtx3090),
            max_tokens: 32,
        }
    }

    fn completion(cost_micro: u64) -> Settlement {
        Settlement::Completed(super::super::Completion {
            prompt_tokens: 3,
            completion_tokens: 5,
            cost_micro: Some(cost_micro),
        })
    }

    #[test]
    fn reopens_with_unique_ids_and_summary() -> Result<()> {
        let dir = TestDir::new();
        let mut store = Store::open(&dir.0)?;
        let first = store.begin(&intent(10))?;
        store.settle(first, &completion(7))?;
        drop(store);

        let mut store = Store::open(&dir.0)?;
        assert_eq!(
            store.summary()?,
            Summary {
                attempts: 1,
                completed: 1,
                failed: 0,
                unknown: 0,
                cost_micro: 7,
            }
        );
        let second = store.begin(&intent(11))?;
        assert!(second > first);
        Ok(())
    }

    #[test]
    fn interrupted_attempt_recovers_as_unknown() -> Result<()> {
        let dir = TestDir::new();
        let mut store = Store::open(&dir.0)?;
        let id = store.begin(&intent(20))?;
        drop(store);

        let mut store = Store::open(&dir.0)?;
        let summary = store.summary()?;
        assert_eq!(
            (summary.attempts, summary.failed, summary.unknown),
            (1, 1, 1)
        );
        assert_eq!(store.pending_len()?, 0);
        assert!(store.settle(id, &completion(9)).is_err());
        Ok(())
    }

    #[test]
    fn duplicate_settlement_is_idempotent() -> Result<()> {
        let dir = TestDir::new();
        let mut store = Store::open(&dir.0)?;
        let id = store.begin(&intent(30))?;
        store.settle(id, &completion(11))?;
        store.settle(id, &completion(11))?;
        assert!(store.settle(id, &completion(12)).is_err());
        assert_eq!(store.summary()?.cost_micro, 11);
        assert_eq!(store.summary()?.completed, 1);
        Ok(())
    }

    #[test]
    fn checkpoint_merges_sessions_and_active_deadlines() -> Result<()> {
        let dir = TestDir::new();
        let mut store = Store::open(&dir.0)?;
        let model: ModelId = ModelId::try_from("model-a")?;
        let seller: SellerId = SellerId::try_from("seller-a")?;
        let newer_seller: SellerId = SellerId::try_from("seller-b")?;
        let stale_seller: SellerId = SellerId::try_from("seller-c")?;
        let session = |hash: char, committed_at_ms: i64, seller: &SellerId| SessionAffinity {
            session_hash: hash.to_string().repeat(64),
            venue: Venue::Surplus,
            model: model.clone(),
            seller: Some(seller.clone()),
            committed_at_ms,
        };
        store.checkpoint_at(
            RecoverySnapshot {
                sessions: vec![session('a', 10, &seller), session('b', 10, &seller)],
                credit_pauses: vec![CreditPause {
                    venue: Venue::Surplus,
                    until_ms: 2_000,
                }],
                cooldowns: vec![Cooldown {
                    venue: Venue::UnusedMarket,
                    until_ms: 4_000,
                }],
                ..RecoverySnapshot::default()
            },
            1_000,
        )?;
        store.checkpoint_at(
            RecoverySnapshot {
                sessions: vec![session('b', 20, &newer_seller), session('c', 20, &seller)],
                credit_pauses: vec![CreditPause {
                    venue: Venue::Surplus,
                    until_ms: 1_500,
                }],
                cooldowns: vec![Cooldown {
                    venue: Venue::UnusedMarket,
                    until_ms: 3_000,
                }],
                ..RecoverySnapshot::default()
            },
            1_000,
        )?;

        let snapshot = store.load()?;
        assert_eq!(snapshot.sessions.len(), 3);
        assert_eq!(snapshot.credit_pauses.len(), 1);
        assert_eq!(snapshot.credit_pauses[0].until_ms, 2_000);
        assert_eq!(snapshot.cooldowns.len(), 1);
        assert_eq!(snapshot.cooldowns[0].until_ms, 4_000);

        store.checkpoint_at(
            RecoverySnapshot {
                sessions: vec![session('b', 15, &stale_seller)],
                ..RecoverySnapshot::default()
            },
            1_500,
        )?;
        let snapshot = store.load()?;
        let current = snapshot
            .sessions
            .iter()
            .find(|row| row.session_hash == "b".repeat(64))
            .unwrap();
        assert_eq!(current.committed_at_ms, 20);
        assert_eq!(current.seller.as_ref(), Some(&newer_seller));

        store.checkpoint_at(RecoverySnapshot::default(), 2_500)?;
        let snapshot = store.load()?;
        assert!(snapshot.credit_pauses.is_empty());
        assert_eq!(snapshot.cooldowns.len(), 1);
        Ok(())
    }
}
