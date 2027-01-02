use super::{
    IO_TIMEOUT, MAX_BATCH_BYTES, MAX_BATCH_RECORDS, MAX_RECORD_BYTES, Record, Request, Response,
    receive, send, validate_limit,
};
use anyhow::{Context, Result, bail};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{net::UnixStream, sync::mpsc, time::timeout};

const QUEUE_CAPACITY: usize = 1_024;
const FLUSH_INTERVAL: Duration = Duration::from_millis(25);
const RETENTION_DAYS: u64 = 7;

pub(crate) struct Client {
    path: PathBuf,
    sender: mpsc::Sender<Record>,
    receiver: Mutex<Option<mpsc::Receiver<Record>>>,
    started: AtomicBool,
    dropped: Arc<AtomicU64>,
    write_errors: Arc<AtomicU64>,
}

impl Client {
    pub(crate) fn new(broker_socket: &Path) -> Self {
        let path = broker_socket.parent().map_or_else(
            || Path::new(".").join("observations.sock"),
            |parent| parent.join("observations.sock"),
        );
        let (sender, receiver) = mpsc::channel(QUEUE_CAPACITY);
        Self {
            path,
            sender,
            receiver: Mutex::new(Some(receiver)),
            started: AtomicBool::new(false),
            dropped: Arc::new(AtomicU64::new(0)),
            write_errors: Arc::new(AtomicU64::new(0)),
        }
    }

    pub(crate) fn submit(&self, record: Record) {
        if !self.start() {
            increment(&self.dropped, 1);
            return;
        }
        if self.sender.try_send(record).is_err() {
            increment(&self.dropped, 1);
        }
    }

    pub(crate) async fn get(&self, pid: u32, id: u64) -> Result<Option<Value>> {
        match self.request(Request::Get { pid, id }).await? {
            Response::Get(value) => Ok(value),
            Response::Error(error) => bail!(error),
            _ => bail!("observation broker returned an invalid get response"),
        }
    }

    pub(crate) async fn recent(&self, metrics: bool, limit: usize) -> Result<Vec<Value>> {
        validate_limit(limit)?;
        self.values(Request::Recent { metrics, limit }).await
    }

    pub(crate) async fn before(
        &self,
        metrics: bool,
        limit: usize,
        before_ms: u64,
    ) -> Result<Vec<Value>> {
        validate_limit(limit)?;
        self.values(Request::Before {
            metrics,
            limit,
            before_ms,
        })
        .await
    }

    pub(crate) async fn page(
        &self,
        metrics: bool,
        limit: usize,
        cursor: Option<String>,
    ) -> Result<(Vec<Value>, Option<String>)> {
        validate_limit(limit)?;
        match self
            .request(Request::Page {
                metrics,
                limit,
                cursor,
            })
            .await?
        {
            Response::Page(values, cursor) => Ok((values, cursor)),
            Response::Error(error) => bail!(error),
            _ => bail!("observation broker returned an invalid page response"),
        }
    }

    pub(crate) async fn health(&self) -> Result<Value> {
        match self.request(Request::Health).await? {
            Response::Health { bytes } => Ok(json!({
                "bytes": bytes,
                "dropped": self.dropped(),
                "write_errors": self.write_errors.load(Ordering::Relaxed),
                "retention_days": RETENTION_DAYS,
                "ready": true,
            })),
            Response::Error(error) => bail!(error),
            _ => bail!("observation broker returned an invalid health response"),
        }
    }

    pub(crate) fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    async fn values(&self, request: Request) -> Result<Vec<Value>> {
        match self.request(request).await? {
            Response::Recent(values) => Ok(values),
            Response::Error(error) => bail!(error),
            _ => bail!("observation broker returned an invalid recent response"),
        }
    }

    async fn request(&self, request: Request) -> Result<Response> {
        request_once(&self.path, request).await
    }

    fn start(&self) -> bool {
        if self.started.load(Ordering::Acquire) {
            return true;
        }
        let handle = match tokio::runtime::Handle::try_current() {
            Ok(handle) => handle,
            Err(_) => return false,
        };
        let mut slot = match self.receiver.lock() {
            Ok(slot) => slot,
            Err(poisoned) => poisoned.into_inner(),
        };
        if self.started.load(Ordering::Relaxed) {
            return true;
        }
        let receiver = match slot.take() {
            Some(receiver) => receiver,
            None => return false,
        };
        let task = run_batcher(
            receiver,
            self.path.clone(),
            Arc::clone(&self.dropped),
            Arc::clone(&self.write_errors),
        );
        drop(handle.spawn(task));
        self.started.store(true, Ordering::Release);
        true
    }
}

async fn request_once(path: &Path, request: Request) -> Result<Response> {
    timeout(IO_TIMEOUT, async {
        let mut stream = UnixStream::connect(path)
            .await
            .with_context(|| format!("connect to observation broker at {}", path.display()))?;
        send(&mut stream, &request).await?;
        receive(&mut stream).await
    })
    .await
    .context("timed out observation IPC")?
}

async fn run_batcher(
    mut receiver: mpsc::Receiver<Record>,
    path: PathBuf,
    dropped: Arc<AtomicU64>,
    write_errors: Arc<AtomicU64>,
) {
    let mut batch = Vec::with_capacity(MAX_BATCH_RECORDS);
    let mut batch_bytes = 0;
    let mut deadline = tokio::time::Instant::now();
    loop {
        if batch.is_empty() {
            let Some(record) = receiver.recv().await else {
                return;
            };
            deadline = tokio::time::Instant::now() + FLUSH_INTERVAL;
            accept_record(
                record,
                &path,
                &mut batch,
                &mut batch_bytes,
                &dropped,
                &write_errors,
            )
            .await;
            continue;
        }
        match tokio::time::timeout_at(deadline, receiver.recv()).await {
            Ok(Some(record)) => {
                accept_record(
                    record,
                    &path,
                    &mut batch,
                    &mut batch_bytes,
                    &dropped,
                    &write_errors,
                )
                .await;
            }
            Ok(None) => {
                flush(&path, &mut batch, &mut batch_bytes, &dropped, &write_errors).await;
                return;
            }
            Err(_) => {
                flush(&path, &mut batch, &mut batch_bytes, &dropped, &write_errors).await;
            }
        }
    }
}

async fn accept_record(
    record: Record,
    path: &Path,
    batch: &mut Vec<Record>,
    batch_bytes: &mut usize,
    dropped: &AtomicU64,
    write_errors: &AtomicU64,
) {
    let size = match serde_json::to_vec(&record) {
        Ok(encoded) => encoded.len(),
        Err(_) => {
            increment(dropped, 1);
            increment(write_errors, 1);
            return;
        }
    };
    if size > MAX_RECORD_BYTES {
        increment(dropped, 1);
        increment(write_errors, 1);
        return;
    }
    let total = match batch_bytes.checked_add(size) {
        Some(total) => total,
        None => {
            increment(dropped, 1);
            increment(write_errors, 1);
            return;
        }
    };
    if !batch.is_empty() && (batch.len() >= MAX_BATCH_RECORDS || total > MAX_BATCH_BYTES) {
        flush(path, batch, batch_bytes, dropped, write_errors).await;
    }
    *batch_bytes = if batch.is_empty() { size } else { total };
    batch.push(record);
    if batch.len() >= MAX_BATCH_RECORDS || *batch_bytes >= MAX_BATCH_BYTES {
        flush(path, batch, batch_bytes, dropped, write_errors).await;
    }
}

async fn flush(
    path: &Path,
    batch: &mut Vec<Record>,
    batch_bytes: &mut usize,
    dropped: &AtomicU64,
    write_errors: &AtomicU64,
) {
    if batch.is_empty() {
        return;
    }
    let len = batch.len();
    let records = std::mem::take(batch);
    *batch_bytes = 0;
    let succeeded = matches!(
        request_once(path, Request::Put(records)).await,
        Ok(Response::Done)
    );
    if !succeeded {
        increment(dropped, len);
        increment(write_errors, 1);
    }
}

fn increment(counter: &AtomicU64, amount: usize) {
    let amount = u64::try_from(amount).unwrap_or(u64::MAX);
    counter.fetch_add(amount, Ordering::Relaxed);
}

#[cfg(test)]
mod transport_tests {
    use super::*;
    use crate::observation::{MAX_FRAME, MAX_RECENT_LIMIT};
    use std::sync::atomic::{AtomicU64, Ordering};
    use tokio::{net::UnixListener, time::sleep};

    static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

    struct TestDir(PathBuf);

    impl TestDir {
        fn new() -> Result<Self> {
            let sequence = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
            let path =
                PathBuf::from("/tmp").join(format!("btr-obs-{}-{sequence}", std::process::id()));
            std::fs::create_dir(&path)?;
            Ok(Self(path))
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn trace(id: u64) -> Record {
        Record::Trace {
            pid: 7,
            id,
            at_ms: id,
            data: json!({"id": id}),
        }
    }

    fn metrics(at_ms: u64) -> Record {
        Record::Metrics {
            at_ms,
            data: json!({"at_ms": at_ms}),
        }
    }

    #[test]
    fn submit_without_runtime_sheds_without_blocking() {
        let dir = TestDir::new().unwrap();
        let client = Client::new(&dir.0.join("broker.sock"));
        client.submit(trace(1));
        assert_eq!(client.dropped(), 1);
        assert_eq!(client.path, dir.0.join("observations.sock"));
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn queue_is_bounded() {
        let dir = TestDir::new().unwrap();
        let client = Client::new(&dir.0.join("broker.sock"));
        for id in 0..=(QUEUE_CAPACITY as u64) {
            client.submit(trace(id));
        }
        assert_eq!(client.dropped(), 1);
    }

    #[tokio::test]
    async fn queries_and_health_use_versioned_ipc() -> Result<()> {
        let dir = TestDir::new()?;
        let socket = dir.0.join("observations.sock");
        let listener = UnixListener::bind(&socket)?;
        let (submitted_tx, submitted_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(mock_queries(listener, submitted_tx));
        let client = Client::new(&dir.0.join("broker.sock"));
        client.submit(trace(9));
        client.submit(metrics(10));
        timeout(Duration::from_secs(1), submitted_rx).await??;

        assert_eq!(client.get(7, 9).await?, Some(json!({"id": 9})));
        assert_eq!(client.recent(false, 2).await?, vec![json!({"id": 9})]);
        assert_eq!(
            client.before(true, 3, 100).await?,
            vec![json!({"at_ms": 99})]
        );
        let health = client.health().await?;
        assert_eq!(health["bytes"], json!(99));
        assert_eq!(health["dropped"], json!(0));
        assert_eq!(health["write_errors"], json!(0));
        assert_eq!(health["retention_days"], json!(7));
        assert_eq!(health["ready"], json!(true));
        server.await??;
        Ok(())
    }

    async fn mock_queries(
        listener: UnixListener,
        submitted: tokio::sync::oneshot::Sender<()>,
    ) -> Result<()> {
        let (mut stream, _) = listener.accept().await?;
        match receive(&mut stream).await? {
            Request::Put(records) => assert_eq!(records.len(), 2),
            _ => bail!("expected put"),
        }
        send(&mut stream, &Response::Done).await?;
        let _ = submitted.send(());

        let (mut stream, _) = listener.accept().await?;
        match receive(&mut stream).await? {
            Request::Get { pid: 7, id: 9 } => {}
            _ => bail!("expected get"),
        }
        send(&mut stream, &Response::Get(Some(json!({"id": 9})))).await?;

        let (mut stream, _) = listener.accept().await?;
        match receive(&mut stream).await? {
            Request::Recent {
                metrics: false,
                limit: 2,
            } => {}
            _ => bail!("expected recent"),
        }
        send(&mut stream, &Response::Recent(vec![json!({"id": 9})])).await?;

        let (mut stream, _) = listener.accept().await?;
        match receive(&mut stream).await? {
            Request::Before {
                metrics: true,
                limit: 3,
                before_ms: 100,
            } => {}
            _ => bail!("expected before"),
        }
        send(&mut stream, &Response::Recent(vec![json!({"at_ms": 99})])).await?;

        let (mut stream, _) = listener.accept().await?;
        let request: Request = receive(&mut stream).await?;
        assert!(matches!(request, Request::Health));
        send(&mut stream, &Response::Health { bytes: 99 }).await?;
        Ok(())
    }

    #[tokio::test]
    async fn failed_flush_counts_the_whole_batch_once() -> Result<()> {
        let dir = TestDir::new()?;
        let socket = dir.0.join("observations.sock");
        let listener = UnixListener::bind(&socket)?;
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await?;
            let _: Request = receive(&mut stream).await?;
            Ok::<(), anyhow::Error>(())
        });
        let client = Client::new(&dir.0.join("broker.sock"));
        client.submit(trace(1));
        client.submit(trace(2));
        timeout(Duration::from_secs(1), async {
            while client.dropped() != 2 {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await?;
        server.await??;
        sleep(2 * FLUSH_INTERVAL).await;
        assert_eq!(client.dropped(), 2);
        assert_eq!(client.write_errors.load(Ordering::Relaxed), 1);
        Ok(())
    }

    #[tokio::test]
    async fn oversized_limit_is_rejected_without_ipc() {
        let dir = TestDir::new().unwrap();
        let client = Client::new(&dir.0.join("broker.sock"));
        assert!(client.recent(false, MAX_RECENT_LIMIT + 1).await.is_err());
        assert!(
            client
                .before(false, MAX_RECENT_LIMIT + 1, 10)
                .await
                .is_err()
        );
    }

    #[test]
    fn frame_bound_is_enforced_before_writing() {
        let value = json!({"data": "x".repeat(MAX_FRAME)});
        assert!(super::super::encode(&value).is_err());
    }
}
