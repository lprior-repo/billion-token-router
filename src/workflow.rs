use anyhow::{Context, Result, anyhow, bail, ensure};
use billion_token_router::benchmark::Benchmarks;
use chrono::Utc;
use fjall::{Database, Keyspace, KeyspaceCreateOptions, PersistMode, Readable, Snapshot};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, fs, path::Path, sync::Mutex, time::Duration};

const FORMAT_VERSION: u32 = 1;
const SCAN_LOCK_ATTEMPTS: usize = 240;
const SCAN_LOCK_POLL: Duration = Duration::from_millis(250);
const CURRENT_KEY: &[u8] = b"current";
const COMPLETION_KEY: &[u8] = b"completion";
const MAX_CATALOG_ITEMS: usize = 4_096;
const MAX_MODEL_BYTES: usize = 160;
const MAX_CHECKPOINT_BYTES: usize = 12_000_000;
const MAX_COMPLETION_BYTES: usize = 4_096;
const PARTIAL_JOB_TTL_MS: i64 = 24 * 60 * 60 * 1_000;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Checkpoint {
    version: u32,
    job_id: u64,
    started_at_ms: i64,
    catalog: Option<BTreeSet<String>>,
    scores: Option<Benchmarks>,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Completion {
    version: u32,
    job_id: u64,
    completed_at_ms: i64,
    checkpoint_blake3: String,
}

struct State {
    checkpoint: Option<Checkpoint>,
    checkpoint_blake3: Option<String>,
    completion: Option<Completion>,
}

/// One synchronous owner of a refresh workflow and its on-disk lock.
///
/// The caller must publish and validate `benchmarks.json` before `finish`.
/// Checkpoint scores always retain their original benchmark timestamp.
pub struct Job {
    db: Database,
    keyspace: Keyspace,
    write_lock: Mutex<()>,
    // Declared last so the database is dropped before the scan lock is released.
    _scan_lock: fs::File,
}

impl Job {
    pub fn open(dir: &Path) -> Result<Self> {
        fs::create_dir_all(dir)
            .with_context(|| format!("create workflow directory {}", dir.display()))?;
        let scan_lock = acquire_scan_lock(dir)?;
        let db = Database::builder(dir.join("refresh-v1"))
            .open()
            .context("open refresh workflow database")?;
        let keyspace = db
            .keyspace("workflow", KeyspaceCreateOptions::default)
            .context("open refresh workflow keyspace")?;
        let job = Self {
            db,
            keyspace,
            write_lock: Mutex::new(()),
            _scan_lock: scan_lock,
        };
        job.recover()?;
        Ok(job)
    }

    pub fn catalog(&self) -> Result<Option<BTreeSet<String>>> {
        let _guard = self.lock()?;
        Ok(self
            .read_state()?
            .checkpoint
            .and_then(|state| state.catalog))
    }

    pub fn save_catalog(&self, catalog: &BTreeSet<String>) -> Result<()> {
        validate_catalog(catalog)?;
        let now = Utc::now().timestamp_millis();
        let _guard = self.lock()?;
        let state = self.read_state()?;
        let mut checkpoint = match state.checkpoint {
            Some(checkpoint) => checkpoint,
            None => Checkpoint {
                version: FORMAT_VERSION,
                job_id: next_job_id(state.completion.as_ref())?,
                started_at_ms: now,
                catalog: Some(catalog.clone()),
                scores: None,
            },
        };
        if checkpoint.scores.is_some() {
            ensure!(
                checkpoint.catalog.as_ref() == Some(catalog),
                "cannot change a catalog after scores are checkpointed"
            );
            validate_scores(checkpoint.scores.as_ref(), now)?;
            return Ok(());
        }
        checkpoint.catalog = Some(catalog.clone());
        self.write_checkpoint(&checkpoint, now)
    }

    pub fn scores(&self) -> Result<Option<Benchmarks>> {
        let now = Utc::now().timestamp_millis();
        let _guard = self.lock()?;
        let scores = self.read_state()?.checkpoint.and_then(|state| state.scores);
        validate_scores(scores.as_ref(), now)?;
        Ok(scores)
    }

    pub fn save_scores(&self, scores: &Benchmarks) -> Result<()> {
        let now = Utc::now().timestamp_millis();
        scores
            .validate(now)
            .context("refusing to checkpoint invalid or stale scores")?;
        let scores = copy_scores(scores)?;
        let _guard = self.lock()?;
        let state = self.read_state()?;
        let mut checkpoint = match state.checkpoint {
            Some(checkpoint) => checkpoint,
            None => Checkpoint {
                version: FORMAT_VERSION,
                job_id: next_job_id(state.completion.as_ref())?,
                started_at_ms: now,
                catalog: None,
                scores: None,
            },
        };
        checkpoint.scores = Some(scores);
        self.write_checkpoint(&checkpoint, now)
    }

    pub fn finish(&self) -> Result<()> {
        let now = Utc::now().timestamp_millis();
        let _guard = self.lock()?;
        let state = self.read_state()?;
        let checkpoint = state
            .checkpoint
            .as_ref()
            .context("no interrupted refresh to finish")?;
        let scores = checkpoint
            .scores
            .as_ref()
            .context("checkpoint scores before finishing the refresh")?;
        scores
            .validate(now)
            .context("refusing to finish with invalid or stale scores")?;
        let completion = Completion {
            version: FORMAT_VERSION,
            job_id: checkpoint.job_id,
            completed_at_ms: now,
            checkpoint_blake3: state
                .checkpoint_blake3
                .context("checkpoint fingerprint missing")?,
        };
        let encoded = encode_bounded(&completion, MAX_COMPLETION_BYTES, "completion")?;
        let mut batch = self.db.batch().durability(Some(PersistMode::SyncAll));
        batch.remove(&self.keyspace, CURRENT_KEY);
        batch.insert(&self.keyspace, COMPLETION_KEY, encoded);
        batch.commit().context("commit refresh completion")?;
        let readback = self.read_state()?;
        ensure!(readback.checkpoint.is_none(), "checkpoint survived finish");
        ensure!(
            readback.completion.as_ref() == Some(&completion),
            "completion watermark readback mismatch"
        );
        Ok(())
    }

    fn lock(&self) -> Result<std::sync::MutexGuard<'_, ()>> {
        self.write_lock
            .lock()
            .map_err(|_| anyhow!("refresh workflow lock is poisoned"))
    }

    fn recover(&self) -> Result<()> {
        let now = Utc::now().timestamp_millis();
        let state = self.read_state()?;
        let Some(checkpoint) = state.checkpoint else {
            return Ok(());
        };
        let expired = now
            .checked_sub(checkpoint.started_at_ms)
            .is_none_or(|age| !(0..=PARTIAL_JOB_TTL_MS).contains(&age));
        let invalid_scores = checkpoint
            .scores
            .as_ref()
            .is_some_and(|scores| scores.validate(now).is_err());
        if expired || invalid_scores {
            self.clear_checkpoint(checkpoint.job_id)
                .context("expire invalid or old partial refresh")?;
        }
        Ok(())
    }

    fn read_state(&self) -> Result<State> {
        let snapshot = self.db.snapshot();
        let checkpoint_bytes =
            read_value(&snapshot, &self.keyspace, CURRENT_KEY, MAX_CHECKPOINT_BYTES)?;
        let checkpoint_blake3 = checkpoint_bytes
            .as_ref()
            .map(|bytes| blake3::hash(bytes).to_hex().to_string());
        let checkpoint = checkpoint_bytes
            .as_deref()
            .map(decode_checkpoint)
            .transpose()?;
        let completion = read_value(
            &snapshot,
            &self.keyspace,
            COMPLETION_KEY,
            MAX_COMPLETION_BYTES,
        )?
        .as_deref()
        .map(decode_completion)
        .transpose()?;
        if let (Some(checkpoint), Some(completion)) = (&checkpoint, &completion) {
            ensure!(
                checkpoint.job_id > completion.job_id,
                "partial refresh predates the completion watermark"
            );
        }
        Ok(State {
            checkpoint,
            checkpoint_blake3,
            completion,
        })
    }

    fn write_checkpoint(&self, checkpoint: &Checkpoint, now: i64) -> Result<()> {
        validate_checkpoint(checkpoint, now)?;
        let encoded = encode_bounded(checkpoint, MAX_CHECKPOINT_BYTES, "checkpoint")?;
        let mut batch = self.db.batch().durability(Some(PersistMode::SyncAll));
        batch.insert(&self.keyspace, CURRENT_KEY, encoded.clone());
        batch.commit().context("commit refresh checkpoint")?;
        let snapshot = self.db.snapshot();
        let readback = read_value(&snapshot, &self.keyspace, CURRENT_KEY, MAX_CHECKPOINT_BYTES)?;
        ensure!(
            readback.as_deref() == Some(encoded.as_slice()),
            "checkpoint readback mismatch"
        );
        Ok(())
    }

    fn clear_checkpoint(&self, job_id: u64) -> Result<()> {
        let _guard = self.lock()?;
        let state = self.read_state()?;
        ensure!(
            state
                .checkpoint
                .as_ref()
                .is_some_and(|cp| cp.job_id == job_id),
            "partial refresh changed before it could be expired"
        );
        let mut batch = self.db.batch().durability(Some(PersistMode::SyncAll));
        batch.remove(&self.keyspace, CURRENT_KEY);
        batch.commit().context("clear expired refresh checkpoint")?;
        let snapshot = self.db.snapshot();
        ensure!(
            read_value(&snapshot, &self.keyspace, CURRENT_KEY, MAX_CHECKPOINT_BYTES,)?.is_none(),
            "expired checkpoint readback still exists"
        );
        Ok(())
    }
}

fn acquire_scan_lock(dir: &Path) -> Result<fs::File> {
    acquire_scan_lock_bounded(dir, SCAN_LOCK_ATTEMPTS, SCAN_LOCK_POLL)
}

fn acquire_scan_lock_bounded(dir: &Path, attempts: usize, poll: Duration) -> Result<fs::File> {
    ensure!(attempts > 0, "scan lock requires at least one attempt");
    let path = dir.join("scan.lock");
    let mut options = fs::OpenOptions::new();
    options.create(true).write(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let lock = options
        .open(&path)
        .with_context(|| format!("open {}", path.display()))?;
    for attempt in 0..attempts {
        match lock.try_lock() {
            Ok(()) => return Ok(lock),
            Err(fs::TryLockError::WouldBlock) if attempt + 1 < attempts => {
                std::thread::sleep(poll);
            }
            Err(fs::TryLockError::WouldBlock) => break,
            Err(fs::TryLockError::Error(error)) => {
                return Err(error).with_context(|| format!("lock {}", path.display()));
            }
        }
    }
    bail!("timed out waiting for {}", path.display())
}

fn read_value(
    snapshot: &Snapshot,
    keyspace: &Keyspace,
    key: &[u8],
    limit: usize,
) -> Result<Option<Vec<u8>>> {
    let Some(size) = snapshot.size_of(keyspace, key)? else {
        return Ok(None);
    };
    let size = usize::try_from(size).map_err(|_| anyhow!("checkpoint size does not fit"))?;
    ensure!(size <= limit, "stored workflow value exceeds {limit} bytes");
    let value = snapshot
        .get(keyspace, key)?
        .context("sized workflow value disappeared during read")?;
    ensure!(value.len() <= limit, "workflow value exceeds {limit} bytes");
    Ok(Some(value.to_vec()))
}

fn decode_checkpoint(bytes: &[u8]) -> Result<Checkpoint> {
    let checkpoint: Checkpoint =
        serde_json::from_slice(bytes).context("decode refresh checkpoint")?;
    ensure!(
        checkpoint.version == FORMAT_VERSION,
        "unsupported refresh checkpoint version {}",
        checkpoint.version
    );
    ensure!(checkpoint.job_id > 0, "invalid refresh job generation");
    ensure!(checkpoint.started_at_ms >= 0, "invalid refresh start time");
    if let Some(catalog) = &checkpoint.catalog {
        validate_catalog(catalog)?;
    }
    Ok(checkpoint)
}

fn decode_completion(bytes: &[u8]) -> Result<Completion> {
    let completion: Completion =
        serde_json::from_slice(bytes).context("decode refresh completion")?;
    ensure!(
        completion.version == FORMAT_VERSION,
        "unsupported completion version {}",
        completion.version
    );
    ensure!(completion.job_id > 0, "invalid completion generation");
    ensure!(completion.completed_at_ms >= 0, "invalid completion time");
    ensure!(
        completion.checkpoint_blake3.len() == 64
            && completion
                .checkpoint_blake3
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit()),
        "invalid completion checkpoint fingerprint"
    );
    Ok(completion)
}

fn validate_checkpoint(checkpoint: &Checkpoint, now: i64) -> Result<()> {
    ensure!(
        checkpoint.version == FORMAT_VERSION && checkpoint.job_id > 0,
        "invalid refresh checkpoint identity"
    );
    ensure!(checkpoint.started_at_ms >= 0, "invalid refresh start time");
    if let Some(catalog) = &checkpoint.catalog {
        validate_catalog(catalog)?;
    }
    validate_scores(checkpoint.scores.as_ref(), now)
}

fn validate_scores(scores: Option<&Benchmarks>, now: i64) -> Result<()> {
    if let Some(scores) = scores {
        scores
            .validate(now)
            .context("checkpoint scores are invalid or stale")?;
    }
    Ok(())
}

fn validate_catalog(catalog: &BTreeSet<String>) -> Result<()> {
    ensure!(
        catalog.len() <= MAX_CATALOG_ITEMS,
        "catalog exceeds {MAX_CATALOG_ITEMS} models"
    );
    for model in catalog {
        ensure!(
            !model.is_empty()
                && model.len() <= MAX_MODEL_BYTES
                && model.bytes().all(|byte| !byte.is_ascii_control()),
            "catalog contains an invalid model identifier"
        );
    }
    Ok(())
}

fn encode_bounded(value: &impl Serialize, limit: usize, name: &str) -> Result<Vec<u8>> {
    let encoded = serde_json::to_vec(value).with_context(|| format!("encode {name}"))?;
    ensure!(encoded.len() <= limit, "{name} exceeds {limit} bytes");
    Ok(encoded)
}

fn copy_scores(scores: &Benchmarks) -> Result<Benchmarks> {
    let encoded = encode_bounded(scores, MAX_CHECKPOINT_BYTES, "scores")?;
    serde_json::from_slice(&encoded).context("copy checkpoint scores")
}

fn next_job_id(completion: Option<&Completion>) -> Result<u64> {
    completion.map_or(Ok(1), |completion| {
        completion
            .job_id
            .checked_add(1)
            .context("refresh job generation exhausted")
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};
    use std::{
        env,
        path::PathBuf,
        process::{Command, Stdio},
        sync::atomic::{AtomicU64, Ordering},
    };

    const CRASH_DIR: &str = "BTR_WORKFLOW_TEST_CRASH_DIR";
    const CRASH_STAGE: &str = "BTR_WORKFLOW_TEST_CRASH_STAGE";
    static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

    struct TestDir(PathBuf);

    impl TestDir {
        fn new() -> Self {
            let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
            let path = env::temp_dir().join(format!("btr-workflow-{}-{seq}", std::process::id()));
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn scores() -> Benchmarks {
        serde_json::from_value(json!({
            "updated": Utc::now().timestamp_millis() as f64 / 1000.0,
            "scores": {
                "qwen4-35b-a3b": {
                    "score": 50.0,
                    "effort": "Max",
                    "name": "Qwen4 35B A3B (Max)",
                    "creator": "Alibaba"
                }
            },
            "targets": []
        }))
        .unwrap()
    }

    fn catalog() -> BTreeSet<String> {
        BTreeSet::from(["model-a".to_owned(), "model-b".to_owned()])
    }

    fn crash(stage: &str, dir: &Path) {
        let status = Command::new(env::current_exe().unwrap())
            .args(["--exact", "workflow::tests::injected_crash_child"])
            .env(CRASH_DIR, dir)
            .env(CRASH_STAGE, stage)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .unwrap();
        assert!(status.success());
    }

    #[test]
    fn injected_crash_child() {
        let Ok(dir) = env::var(CRASH_DIR) else {
            return;
        };
        let stage = env::var(CRASH_STAGE).unwrap();
        let job = Job::open(Path::new(&dir)).unwrap();
        job.save_catalog(&catalog()).unwrap();
        if stage == "scores" {
            job.save_scores(&scores()).unwrap();
        }
        // Exit without unwinding Job or Fjall to inject a process crash.
        std::process::exit(0);
    }

    #[test]
    fn job_is_send_and_scan_lock_has_one_owner() -> Result<()> {
        fn assert_send<T: Send>() {}
        assert_send::<Job>();
        let dir = TestDir::new();
        let job = Job::open(&dir.0)?;
        assert!(acquire_scan_lock_bounded(&dir.0, 1, Duration::ZERO).is_err());
        drop(job);
        Job::open(&dir.0)?;
        Ok(())
    }

    #[test]
    fn scan_lock_waits_for_the_current_owner() -> Result<()> {
        let dir = TestDir::new();
        let job = Job::open(&dir.0)?;
        let waiting_dir = dir.0.clone();
        let waiter = std::thread::spawn(move || {
            acquire_scan_lock_bounded(&waiting_dir, 240, Duration::from_millis(5))
        });
        std::thread::sleep(Duration::from_millis(20));
        drop(job);
        let lock = waiter
            .join()
            .map_err(|_| anyhow!("scan lock waiter panicked"))??;
        drop(lock);
        Ok(())
    }

    #[test]
    fn crash_after_catalog_resumes_without_scores() -> Result<()> {
        let dir = TestDir::new();
        crash("catalog", &dir.0);
        let job = Job::open(&dir.0)?;
        assert_eq!(job.catalog()?, Some(catalog()));
        assert!(job.scores()?.is_none());
        Ok(())
    }

    #[test]
    fn scores_first_reopen_preserves_the_original_timestamp() -> Result<()> {
        let dir = TestDir::new();
        let expected = scores();
        let job = Job::open(&dir.0)?;
        job.save_scores(&expected)?;
        assert!(job.catalog()?.is_none());
        drop(job);

        let reopened = Job::open(&dir.0)?;
        assert!(reopened.catalog()?.is_none());
        let recovered = reopened.scores()?.context("missing recovered scores")?;
        assert_eq!(
            serde_json::to_value(recovered)?,
            serde_json::to_value(expected)?
        );
        Ok(())
    }

    #[test]
    fn crash_after_scores_preserves_age_and_finish_clears_checkpoint() -> Result<()> {
        let dir = TestDir::new();
        crash("scores", &dir.0);
        let job = Job::open(&dir.0)?;
        let recovered = job.scores()?.context("missing recovered scores")?;
        assert!(recovered.validate(Utc::now().timestamp_millis()).is_ok());
        job.finish()?;
        assert!(job.catalog()?.is_none());
        assert!(job.scores()?.is_none());
        let state = job.read_state()?;
        assert_eq!(state.completion.map(|done| done.job_id), Some(1));
        drop(job);
        let reopened = Job::open(&dir.0)?;
        assert!(reopened.catalog()?.is_none());
        assert!(reopened.scores()?.is_none());
        Ok(())
    }

    #[test]
    fn open_expires_old_partial_jobs() -> Result<()> {
        let dir = TestDir::new();
        let job = Job::open(&dir.0)?;
        job.save_catalog(&catalog())?;
        rewrite_checkpoint(&job, |value| {
            value["started_at_ms"] = json!(Utc::now().timestamp_millis() - PARTIAL_JOB_TTL_MS - 1);
        })?;
        drop(job);
        let reopened = Job::open(&dir.0)?;
        assert!(reopened.catalog()?.is_none());
        Ok(())
    }

    #[test]
    fn open_expires_scores_that_are_now_stale() -> Result<()> {
        let dir = TestDir::new();
        let job = Job::open(&dir.0)?;
        job.save_catalog(&catalog())?;
        job.save_scores(&scores())?;
        rewrite_checkpoint(&job, |value| {
            value["scores"]["updated"] = json!(0.0);
        })?;
        drop(job);
        let reopened = Job::open(&dir.0)?;
        assert!(reopened.catalog()?.is_none());
        assert!(reopened.scores()?.is_none());
        Ok(())
    }

    fn rewrite_checkpoint(job: &Job, change: impl FnOnce(&mut Value)) -> Result<()> {
        let bytes = job
            .keyspace
            .get(CURRENT_KEY)?
            .context("missing test checkpoint")?;
        let mut value: Value = serde_json::from_slice(&bytes)?;
        change(&mut value);
        let encoded = serde_json::to_vec(&value)?;
        let mut batch = job.db.batch().durability(Some(PersistMode::SyncAll));
        batch.insert(&job.keyspace, CURRENT_KEY, encoded);
        batch.commit()?;
        Ok(())
    }
}
