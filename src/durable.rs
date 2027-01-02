mod store;

use ai_deals_core::{
    core::{MAX_CLOUD, recovery::RecoverySnapshot},
    domain::{Gpu, Venue},
};
use anyhow::{Context, Result, bail};
use serde::{Deserialize, Deserializer, Serialize, de::DeserializeOwned};
use std::{
    collections::{HashMap, VecDeque},
    os::unix::fs::{FileTypeExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, Instant},
};
use store::Store;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
    sync::Semaphore,
    task::spawn_blocking,
    time::{sleep, timeout},
};

const PROTOCOL_VERSION: u32 = 1;
const MAX_FRAME: usize = 16 * 1024 * 1024;
const MAX_CLIENTS: usize = 1_024;
const CONTROL_TIMEOUT: Duration = Duration::from_secs(35);
const PERMIT_TIMEOUT: Duration = Duration::from_secs(24 * 60 * 60);
const START_WAIT: Duration = Duration::from_secs(30);
const STARTS_PER_SECOND: usize = 20;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Intent {
    pub request_id: u64,
    pub session: Option<String>,
    pub target: Target,
    pub max_tokens: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Target {
    Cloud {
        venue: Venue,
        model: String,
        seller: Option<String>,
    },
    Gpu(Gpu),
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum TargetWire {
    Cloud {
        venue: Venue,
        model: String,
        seller: Option<String>,
    },
    Gpu(GpuWire),
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum GpuWire {
    Rtx5090,
    Rtx3090,
}

impl Serialize for Target {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            Self::Cloud {
                venue,
                model,
                seller,
            } => TargetWire::Cloud {
                venue: *venue,
                model: model.clone(),
                seller: seller.clone(),
            },
            Self::Gpu(Gpu::Rtx5090) => TargetWire::Gpu(GpuWire::Rtx5090),
            Self::Gpu(Gpu::Rtx3090) => TargetWire::Gpu(GpuWire::Rtx3090),
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Target {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Ok(match TargetWire::deserialize(deserializer)? {
            TargetWire::Cloud {
                venue,
                model,
                seller,
            } => Self::Cloud {
                venue,
                model,
                seller,
            },
            TargetWire::Gpu(GpuWire::Rtx5090) => Self::Gpu(Gpu::Rtx5090),
            TargetWire::Gpu(GpuWire::Rtx3090) => Self::Gpu(Gpu::Rtx3090),
        })
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Completion {
    pub prompt_tokens: u32,
    pub completion_tokens: u32,
    pub cost_micro: Option<u64>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Failure {
    pub unknown: bool,
    pub usage: Option<Completion>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Summary {
    pub attempts: u64,
    pub completed: u64,
    /// All failed attempts, including outcomes whose usage is unknown.
    pub failed: u64,
    /// The subset of failed attempts whose outcome is unknown.
    pub unknown: u64,
    pub cost_micro: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Settlement {
    Completed(Completion),
    Failed(Failure),
}

#[derive(Serialize)]
struct FrameRef<'a, T: Serialize + ?Sized> {
    version: u32,
    body: &'a T,
}

#[derive(Deserialize)]
struct Frame<T> {
    version: u32,
    body: T,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Request {
    Acquire(Intent),
    Settle(Settlement),
    Summary,
    Load,
    Checkpoint(RecoverySnapshot),
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Response {
    Acquired,
    Summary(Summary),
    Snapshot(RecoverySnapshot),
    Done,
    Error(String),
}

#[derive(Clone)]
pub struct Client {
    path: PathBuf,
}

impl Client {
    pub fn new(path: PathBuf) -> Self {
        Self { path }
    }

    pub(crate) fn history_client(&self) -> crate::observation::Client {
        crate::observation::Client::new(&self.path)
    }

    pub async fn acquire(&self, intent: Intent) -> Result<Permit> {
        validate(&intent)?;
        let mut stream = UnixStream::connect(&self.path)
            .await
            .with_context(|| format!("connect to durable broker at {}", self.path.display()))?;
        send(&mut stream, &Request::Acquire(intent), CONTROL_TIMEOUT).await?;
        match receive(&mut stream, CONTROL_TIMEOUT).await? {
            Response::Acquired => Ok(Permit { stream }),
            Response::Error(error) => bail!(error),
            _ => bail!("durable broker returned an invalid acquire response"),
        }
    }

    pub async fn summary(&self) -> Result<Summary> {
        let mut stream = self.connect().await?;
        send(&mut stream, &Request::Summary, CONTROL_TIMEOUT).await?;
        match receive(&mut stream, CONTROL_TIMEOUT).await? {
            Response::Summary(summary) => Ok(summary),
            Response::Error(error) => bail!(error),
            _ => bail!("durable broker returned an invalid summary response"),
        }
    }

    pub async fn load(&self) -> Result<RecoverySnapshot> {
        let mut stream = self.connect().await?;
        send(&mut stream, &Request::Load, CONTROL_TIMEOUT).await?;
        match receive(&mut stream, CONTROL_TIMEOUT).await? {
            Response::Snapshot(snapshot) => Ok(snapshot),
            Response::Error(error) => bail!(error),
            _ => bail!("durable broker returned an invalid load response"),
        }
    }

    pub async fn checkpoint(&self, snapshot: RecoverySnapshot) -> Result<()> {
        let mut stream = self.connect().await?;
        send(&mut stream, &Request::Checkpoint(snapshot), CONTROL_TIMEOUT).await?;
        done(receive(&mut stream, CONTROL_TIMEOUT).await?)
    }

    async fn connect(&self) -> Result<UnixStream> {
        UnixStream::connect(&self.path)
            .await
            .with_context(|| format!("connect to durable broker at {}", self.path.display()))
    }
}

pub struct Permit {
    stream: UnixStream,
}

impl Permit {
    pub async fn complete(mut self, completion: Completion) -> Result<()> {
        self.settle(Settlement::Completed(completion)).await
    }

    pub async fn fail(mut self, failure: Failure) -> Result<()> {
        self.settle(Settlement::Failed(failure)).await
    }

    async fn settle(&mut self, settlement: Settlement) -> Result<()> {
        send(
            &mut self.stream,
            &Request::Settle(settlement),
            CONTROL_TIMEOUT,
        )
        .await?;
        done(receive(&mut self.stream, CONTROL_TIMEOUT).await?)
    }
}

fn done(response: Response) -> Result<()> {
    match response {
        Response::Done => Ok(()),
        Response::Error(error) => bail!(error),
        _ => bail!("durable broker returned an invalid settlement response"),
    }
}

struct State {
    store: Store,
    active: HashMap<u64, Target>,
    cloud: usize,
    gpu: [usize; Gpu::ALL.len()],
    starts: [VecDeque<Instant>; Venue::ALL.len()],
}

enum Acquisition {
    Acquired(u64),
    Wait(Duration),
}

impl State {
    fn acquire(&mut self, intent: &Intent) -> Result<Acquisition> {
        validate(intent)?;
        let now = Instant::now();
        match &intent.target {
            Target::Cloud { venue, .. } => {
                if self.cloud >= MAX_CLOUD {
                    bail!("global cloud limit of {MAX_CLOUD} active attempts reached");
                }
                let starts = &mut self.starts[venue.index()];
                while starts
                    .front()
                    .is_some_and(|at| now.duration_since(*at) >= Duration::from_secs(1))
                {
                    starts.pop_front();
                }
                if starts.len() >= STARTS_PER_SECOND {
                    let oldest = starts
                        .front()
                        .expect("a full start window has an oldest start");
                    let wait = Duration::from_secs(1)
                        .saturating_sub(now.duration_since(*oldest))
                        .max(Duration::from_millis(1));
                    return Ok(Acquisition::Wait(wait));
                }
            }
            Target::Gpu(gpu) => {
                if self.gpu[gpu.index()] >= gpu.slots() as usize {
                    bail!("GPU slot limit reached for {}", gpu.name());
                }
            }
        }

        let id = self.store.begin(intent)?;
        match &intent.target {
            Target::Cloud { venue, .. } => {
                self.cloud += 1;
                self.starts[venue.index()].push_back(now);
            }
            Target::Gpu(gpu) => self.gpu[gpu.index()] += 1,
        }
        self.active.insert(id, intent.target.clone());
        Ok(Acquisition::Acquired(id))
    }

    fn settle(&mut self, id: u64, settlement: &Settlement) -> Result<()> {
        let result = self.store.settle(id, settlement);
        self.release(id);
        result
    }

    fn release(&mut self, id: u64) {
        if let Some(target) = self.active.remove(&id) {
            match target {
                Target::Cloud { .. } => self.cloud = self.cloud.saturating_sub(1),
                Target::Gpu(gpu) => {
                    self.gpu[gpu.index()] = self.gpu[gpu.index()].saturating_sub(1);
                }
            }
        }
    }
}

type Shared = Arc<Mutex<State>>;

fn lock(shared: &Shared) -> Result<MutexGuard<'_, State>> {
    shared
        .lock()
        .map_err(|_| anyhow::anyhow!("durable store lock poisoned"))
}

pub async fn serve(path: PathBuf, dir: PathBuf) -> Result<()> {
    prepare_private_dir(&dir)?;
    let parent = path.parent().context("durable socket path has no parent")?;
    prepare_private_dir(parent)?;
    let store = spawn_blocking(move || Store::open(&dir))
        .await
        .context("durable store open task failed")??;

    match std::fs::symlink_metadata(&path) {
        Ok(metadata) => {
            if !metadata.file_type().is_socket() {
                bail!("refusing to replace non-socket path {}", path.display());
            }
            std::fs::remove_file(&path)
                .with_context(|| format!("remove stale socket {}", path.display()))?;
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error).with_context(|| format!("inspect {}", path.display())),
    }

    let listener = UnixListener::bind(&path)
        .with_context(|| format!("bind durable socket {}", path.display()))?;
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
        .with_context(|| format!("secure durable socket {}", path.display()))?;
    let shared = Arc::new(Mutex::new(State {
        store,
        active: HashMap::new(),
        cloud: 0,
        gpu: [0; Gpu::ALL.len()],
        starts: std::array::from_fn(|_| VecDeque::new()),
    }));
    let connections = Arc::new(Semaphore::new(MAX_CLIENTS));

    loop {
        let connection = connections
            .clone()
            .acquire_owned()
            .await
            .context("durable connection semaphore closed")?;
        let (stream, _) = listener.accept().await.context("accept durable client")?;
        let shared = Arc::clone(&shared);
        tokio::spawn(async move {
            let _connection = connection;
            let _ = serve_connection(stream, shared).await;
        });
    }
}

fn prepare_private_dir(path: &Path) -> Result<()> {
    let existed = path.try_exists()?;
    std::fs::create_dir_all(path)
        .with_context(|| format!("create private directory {}", path.display()))?;
    if existed {
        let mode = std::fs::metadata(path)?.permissions().mode();
        if mode & 0o077 != 0 {
            bail!("durable directory {} is not private", path.display());
        }
        Ok(())
    } else {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
            .with_context(|| format!("secure private directory {}", path.display()))
    }
}

async fn serve_connection(mut stream: UnixStream, shared: Shared) -> Result<()> {
    match receive(&mut stream, CONTROL_TIMEOUT).await? {
        Request::Acquire(intent) => {
            let id = match begin(shared.clone(), intent).await {
                Ok(id) => id,
                Err(error) => {
                    let _ = send(
                        &mut stream,
                        &Response::Error(format!("{error:#}")),
                        CONTROL_TIMEOUT,
                    )
                    .await;
                    return Err(error);
                }
            };
            if let Err(error) = send(&mut stream, &Response::Acquired, CONTROL_TIMEOUT).await {
                let _ = settle(
                    shared,
                    id,
                    Settlement::Failed(Failure {
                        unknown: true,
                        usage: None,
                    }),
                )
                .await;
                return Err(error);
            }
            let settled = match receive(&mut stream, PERMIT_TIMEOUT).await {
                Ok(Request::Settle(settlement)) => settlement,
                Ok(_) => Settlement::Failed(Failure {
                    unknown: true,
                    usage: None,
                }),
                Err(_) => Settlement::Failed(Failure {
                    unknown: true,
                    usage: None,
                }),
            };
            let result = settle(shared, id, settled).await;
            if let Err(error) = result {
                let _ = send(
                    &mut stream,
                    &Response::Error(format!("{error:#}")),
                    CONTROL_TIMEOUT,
                )
                .await;
                return Err(error);
            }
            send(&mut stream, &Response::Done, CONTROL_TIMEOUT).await?;
            Ok(())
        }
        request => {
            let response = match request {
                Request::Summary => summary(shared).await.map(Response::Summary),
                Request::Load => load(shared).await.map(Response::Snapshot),
                Request::Checkpoint(snapshot) => {
                    checkpoint(shared, snapshot).await.map(|()| Response::Done)
                }
                Request::Acquire(_) | Request::Settle(_) => {
                    bail!("durable request is only valid on a permit connection")
                }
            };
            match response {
                Ok(response) => send(&mut stream, &response, CONTROL_TIMEOUT).await,
                Err(error) => {
                    send(
                        &mut stream,
                        &Response::Error(format!("{error:#}")),
                        CONTROL_TIMEOUT,
                    )
                    .await?;
                    Err(error)
                }
            }
        }
    }
}

async fn begin(shared: Shared, intent: Intent) -> Result<u64> {
    let started = Instant::now();
    loop {
        let shared = Arc::clone(&shared);
        let intent = intent.clone();
        let acquired = spawn_blocking(move || lock(&shared)?.acquire(&intent))
            .await
            .context("durable begin task failed")??;
        match acquired {
            Acquisition::Acquired(id) => return Ok(id),
            Acquisition::Wait(wait) => {
                let elapsed = started.elapsed();
                if elapsed >= START_WAIT {
                    bail!("timed out waiting for a venue start slot");
                }
                sleep(wait.min(START_WAIT - elapsed)).await;
            }
        }
    }
}

async fn settle(shared: Shared, id: u64, settlement: Settlement) -> Result<()> {
    spawn_blocking(move || lock(&shared)?.settle(id, &settlement))
        .await
        .context("durable settle task failed")?
}

async fn summary(shared: Shared) -> Result<Summary> {
    spawn_blocking(move || lock(&shared)?.store.summary())
        .await
        .context("durable summary task failed")?
}

async fn load(shared: Shared) -> Result<RecoverySnapshot> {
    spawn_blocking(move || lock(&shared)?.store.load())
        .await
        .context("durable load task failed")?
}

async fn checkpoint(shared: Shared, snapshot: RecoverySnapshot) -> Result<()> {
    spawn_blocking(move || lock(&shared)?.store.checkpoint(snapshot))
        .await
        .context("durable checkpoint task failed")?
}

fn validate(intent: &Intent) -> Result<()> {
    if let Some(session) = &intent.session
        && (session.len() != 64 || !session.bytes().all(|byte| byte.is_ascii_hexdigit()))
    {
        bail!("session must be a full BLAKE3 digest (64 hex characters)");
    }
    Ok(())
}

async fn send(stream: &mut UnixStream, value: &impl Serialize, wait: Duration) -> Result<()> {
    let body = serde_json::to_vec(&FrameRef {
        version: PROTOCOL_VERSION,
        body: value,
    })
    .context("encode durable frame")?;
    if body.len() > MAX_FRAME {
        bail!("durable frame exceeds {MAX_FRAME} bytes");
    }
    let length = u32::try_from(body.len()).context("durable frame length overflow")?;
    timeout(wait, async {
        stream.write_all(&length.to_be_bytes()).await?;
        stream.write_all(&body).await?;
        stream.flush().await
    })
    .await
    .context("timed out writing durable frame")?
    .context("write durable frame")
}

async fn receive<T: DeserializeOwned>(stream: &mut UnixStream, wait: Duration) -> Result<T> {
    let body = timeout(wait, read_frame(stream))
        .await
        .context("timed out reading durable frame")??;
    let frame: Frame<T> = serde_json::from_slice(&body).context("decode durable frame")?;
    if frame.version != PROTOCOL_VERSION {
        bail!(
            "unsupported durable protocol version {} (expected {PROTOCOL_VERSION})",
            frame.version
        );
    }
    Ok(frame.body)
}

async fn read_frame(stream: &mut UnixStream) -> Result<Vec<u8>> {
    let mut length = [0; 4];
    stream
        .read_exact(&mut length)
        .await
        .context("read durable frame length")?;
    let length = u32::from_be_bytes(length) as usize;
    if length > MAX_FRAME {
        bail!("durable frame exceeds {MAX_FRAME} bytes");
    }
    let mut body = vec![0; length];
    stream
        .read_exact(&mut body)
        .await
        .context("read durable frame body")?;
    Ok(body)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

    struct TestBroker {
        root: PathBuf,
        client: Client,
        server: tokio::task::JoinHandle<Result<()>>,
    }

    impl TestBroker {
        async fn start() -> Result<Self> {
            let sequence = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
            let root =
                PathBuf::from("/tmp").join(format!("btr-d-{}-{sequence}", std::process::id()));
            prepare_private_dir(&root)?;
            let socket = root.join("s");
            let mut server = tokio::spawn(serve(socket.clone(), root.join("d")));
            let client = Client::new(socket);
            timeout(Duration::from_secs(5), async {
                loop {
                    if server.is_finished() {
                        return match (&mut server).await {
                            Ok(Ok(())) => bail!("durable broker stopped"),
                            Ok(Err(error)) => Err(error).context("durable broker stopped"),
                            Err(error) => Err(error).context("durable broker task failed"),
                        };
                    }
                    if client.summary().await.is_ok() {
                        return Ok(());
                    }
                    sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .context("broker did not become ready")??;
            Ok(Self {
                root,
                client,
                server,
            })
        }

        async fn stop(self) {
            self.server.abort();
            let _ = self.server.await;
            let _ = std::fs::remove_dir_all(self.root);
        }
    }

    #[tokio::test]
    async fn history_survives_router_replacement_without_retaining_inputs() -> Result<()> {
        use crate::serve::{ReqwestUpstream, app_with_broker};
        use axum::{Router, body::Body, http::Request};
        use tower::ServiceExt;

        async fn build(broker: &TestBroker) -> Result<Router> {
            let http = crate::net::client().no_proxy().build()?;
            let (router, _, _) = app_with_broker(
                broker.root.clone(),
                http.clone(),
                ReqwestUpstream(http),
                crate::plan::Tuning::default(),
                None,
                broker.client.clone(),
            )
            .await?;
            Ok(router)
        }

        let broker = TestBroker::start().await?;
        let server = tokio::spawn(crate::observation::serve(broker.root.clone()));
        let client = broker.client.history_client();
        timeout(Duration::from_secs(5), async {
            while client.health().await.is_err() {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await?;
        let response = build(&broker)
            .await?
            .oneshot(
                Request::post("/v1/chat/completions")
                    .header("content-encoding", "unsupported")
                    .body(Body::from("private-input-marker"))?,
            )
            .await?;
        assert_eq!(response.status(), 415);
        let pid = response.headers()["x-ai-deals-worker-pid"]
            .to_str()?
            .parse()?;
        let id = response.headers()["x-ai-deals-request-id"]
            .to_str()?
            .parse()?;
        let replacement = build(&broker).await?;
        timeout(Duration::from_secs(5), async {
            while client.get(pid, id).await?.is_none() || client.recent(true, 1).await?.is_empty() {
                sleep(Duration::from_millis(10)).await;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await??;
        for path in [
            format!("/diagnostics/requests/{}/{id}", pid + 1),
            format!("/diagnostics/requests/{pid}/{}", id + 1),
        ] {
            let missing = replacement
                .clone()
                .oneshot(Request::get(path).body(Body::empty())?)
                .await?;
            assert_eq!(missing.status(), 404);
            assert_eq!(missing.headers()["cache-control"], "no-store");
        }
        for path in [
            format!("/diagnostics/requests/{pid}/{id}"),
            "/diagnostics/history/requests".into(),
            "/diagnostics/history/metrics".into(),
            "/diagnostics/history/health".into(),
        ] {
            let reply = replacement
                .clone()
                .oneshot(Request::get(&path).body(Body::empty())?)
                .await?;
            assert_eq!(reply.status(), 200, "{path}");
            assert_eq!(reply.headers()["cache-control"], "no-store");
            let bytes = axum::body::to_bytes(reply.into_body(), 1024 * 1024).await?;
            let text = std::str::from_utf8(&bytes)?;
            assert!(!text.contains("private-input-marker"));
            let data: serde_json::Value = serde_json::from_str(text)?;
            match path.as_str() {
                "/diagnostics/history/requests" => assert_eq!(data[0]["response_status"], 415),
                "/diagnostics/history/metrics" => {
                    assert!(data[0]["metrics"]["ai_deals_inflight"].is_number())
                }
                "/diagnostics/history/health" => assert_eq!(data["ready"], true),
                _ => assert_eq!(data["response_status"], 415),
            }
        }
        drop(replacement);
        server.abort();
        let _ = server.await;
        broker.stop().await;
        Ok(())
    }

    fn intent(request_id: u64, target: Target) -> Intent {
        Intent {
            request_id,
            session: None,
            target,
            max_tokens: 1,
        }
    }

    fn cloud(request_id: u64) -> Intent {
        intent(
            request_id,
            Target::Cloud {
                venue: Venue::Surplus,
                model: "test-model".into(),
                seller: None,
            },
        )
    }

    async fn summary_when(client: &Client, predicate: impl Fn(Summary) -> bool) -> Summary {
        timeout(Duration::from_secs(5), async {
            loop {
                let summary = client.summary().await.unwrap();
                if predicate(summary) {
                    return summary;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("broker summary did not reach expected state")
    }

    #[tokio::test]
    async fn disconnect_settles_permit_as_unknown() {
        let broker = TestBroker::start().await.unwrap();
        let permit = broker
            .client
            .acquire(intent(1, Target::Gpu(Gpu::Rtx5090)))
            .await
            .unwrap();
        drop(permit);

        let summary = summary_when(&broker.client, |summary| summary.unknown == 1).await;
        assert_eq!(summary.attempts, 1);
        assert_eq!(summary.completed, 0);
        assert_eq!(summary.failed, 1);
        broker.stop().await;
    }

    #[tokio::test]
    async fn gpu_capacity_is_enforced() {
        let broker = TestBroker::start().await.unwrap();
        let mut permits = Vec::new();
        for request_id in 0..Gpu::Rtx3090.slots() as u64 {
            permits.push(
                broker
                    .client
                    .acquire(intent(request_id, Target::Gpu(Gpu::Rtx3090)))
                    .await
                    .unwrap(),
            );
        }
        assert!(
            broker
                .client
                .acquire(intent(99, Target::Gpu(Gpu::Rtx3090)))
                .await
                .is_err()
        );
        for permit in permits {
            permit.complete(Completion::default()).await.unwrap();
        }
        assert_eq!(broker.client.summary().await.unwrap().completed, 4);
        broker.stop().await;
    }

    #[tokio::test]
    async fn venue_start_burst_waits_for_capacity() {
        let broker = TestBroker::start().await.unwrap();
        let mut permits = Vec::new();
        for request_id in 0..STARTS_PER_SECOND as u64 {
            permits.push(broker.client.acquire(cloud(request_id)).await.unwrap());
        }
        let extra = timeout(
            Duration::from_secs(5),
            broker.client.acquire(cloud(STARTS_PER_SECOND as u64)),
        )
        .await
        .expect("venue start wait was not bounded")
        .expect("21st start should wait rather than be rejected");
        permits.push(extra);
        assert_eq!(broker.client.summary().await.unwrap().attempts, 21);
        for permit in permits {
            permit.fail(Failure::default()).await.unwrap();
        }
        broker.stop().await;
    }
}
