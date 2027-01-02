pub(crate) mod policy;
mod store;
mod transport;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::{
    os::unix::fs::{FileTypeExt, PermissionsExt},
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use store::Store;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
    task::spawn_blocking,
    time::{MissedTickBehavior, interval, timeout},
};

pub(crate) use transport::Client;

const PROTOCOL_VERSION: u32 = 1;
const MAX_FRAME: usize = 4 * 1024 * 1024;
const MAX_BATCH_RECORDS: usize = 128;
const MAX_RECORD_BYTES: usize = 32 * 1024;
const MAX_BATCH_BYTES: usize = 512 * 1024;
const MAX_RECENT_LIMIT: usize = 4_096;
const IO_TIMEOUT: Duration = Duration::from_secs(2);
const PRUNE_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) enum Record {
    Trace {
        pid: u32,
        id: u64,
        at_ms: u64,
        data: Value,
    },
    Metrics {
        at_ms: u64,
        data: Value,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Request {
    Put(Vec<Record>),
    Get {
        pid: u32,
        id: u64,
    },
    Recent {
        metrics: bool,
        limit: usize,
    },
    Before {
        metrics: bool,
        limit: usize,
        before_ms: u64,
    },
    Page {
        metrics: bool,
        limit: usize,
        cursor: Option<String>,
    },
    Health,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Response {
    Done,
    Get(Option<Value>),
    Recent(Vec<Value>),
    Page(Vec<Value>, Option<String>),
    Health { bytes: u64 },
    Error(String),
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

pub(crate) async fn serve(dir: PathBuf) -> Result<()> {
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let worker = spawn_blocking(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_io()
            .enable_time()
            .build()
            .context("build observation runtime")?;
        runtime.block_on(run(dir, shutdown_rx))
    });
    let _shutdown = shutdown_tx;
    worker.await.context("observation worker task failed")?
}

async fn run(dir: PathBuf, mut shutdown: tokio::sync::oneshot::Receiver<()>) -> Result<()> {
    prepare_private_dir(&dir)?;
    let mut store = Store::open(&dir)?;
    let path = dir.join("observations.sock");
    remove_stale_socket(&path)?;
    let listener = UnixListener::bind(&path)
        .with_context(|| format!("bind observation socket {}", path.display()))?;
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
        .with_context(|| format!("secure observation socket {}", path.display()))?;
    let _socket = SocketGuard(path);
    let mut prune = interval(PRUNE_INTERVAL);
    prune.set_missed_tick_behavior(MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            _ = &mut shutdown => return Ok(()),
            _ = prune.tick() => {
                store.prune(now()?).context("prune observation store")?;
            }
            accepted = listener.accept() => {
                let (stream, _) = accepted.context("accept observation client")?;
                let _ = serve_connection(stream, &mut store).await;
            }
        }
    }
}

async fn serve_connection(mut stream: UnixStream, store: &mut Store) -> Result<()> {
    let response = match timeout(IO_TIMEOUT, receive(&mut stream)).await {
        Ok(Ok(request)) => process(store, request),
        Ok(Err(error)) => Response::Error(format!("{error:#}")),
        Err(_) => Response::Error("timed out reading observation request".into()),
    };
    timeout(IO_TIMEOUT, send(&mut stream, &response))
        .await
        .context("timed out writing observation response")??;
    Ok(())
}

fn process(store: &mut Store, request: Request) -> Response {
    match request {
        Request::Put(records) => validate_batch(&records)
            .and_then(|()| now())
            .and_then(|at_ms| store.put(records, at_ms))
            .map(|()| Response::Done)
            .unwrap_or_else(error_response),
        Request::Get { pid, id } => now()
            .and_then(|at_ms| store.get(pid, id, at_ms))
            .map(Response::Get)
            .unwrap_or_else(error_response),
        Request::Recent { metrics, limit } => validate_limit(limit)
            .and_then(|()| now())
            .and_then(|at_ms| store.recent(metrics, limit, at_ms))
            .map(Response::Recent)
            .unwrap_or_else(error_response),
        Request::Before {
            metrics,
            limit,
            before_ms,
        } => validate_limit(limit)
            .and_then(|()| now())
            .and_then(|at_ms| store.before(metrics, limit, at_ms, before_ms))
            .map(Response::Recent)
            .unwrap_or_else(error_response),
        Request::Page {
            metrics,
            limit,
            cursor,
        } => validate_limit(limit)
            .and_then(|()| now())
            .and_then(|at_ms| store.page(metrics, limit, at_ms, cursor.as_deref()))
            .map(|(values, cursor)| Response::Page(values, cursor))
            .unwrap_or_else(error_response),
        Request::Health => Response::Health {
            bytes: store.bytes(),
        },
    }
}

fn validate_batch(records: &[Record]) -> Result<()> {
    if records.is_empty() || records.len() > MAX_BATCH_RECORDS {
        bail!("observation batch size must be between 1 and {MAX_BATCH_RECORDS}");
    }
    Ok(())
}

fn validate_limit(limit: usize) -> Result<()> {
    if limit > MAX_RECENT_LIMIT {
        bail!("observation query limit exceeds {MAX_RECENT_LIMIT}");
    }
    Ok(())
}

fn error_response(error: anyhow::Error) -> Response {
    Response::Error(format!("{error:#}"))
}

fn now() -> Result<u64> {
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .context("system clock is before the Unix epoch")?;
    u64::try_from(duration.as_millis()).context("system clock milliseconds overflow")
}

fn prepare_private_dir(path: &Path) -> Result<()> {
    let existed = path.try_exists()?;
    std::fs::create_dir_all(path)
        .with_context(|| format!("create observation directory {}", path.display()))?;
    if existed {
        let mode = std::fs::metadata(path)?.permissions().mode();
        if mode & 0o077 != 0 {
            bail!("observation directory {} is not private", path.display());
        }
        Ok(())
    } else {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
            .with_context(|| format!("secure observation directory {}", path.display()))
    }
}

fn remove_stale_socket(path: &Path) -> Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) => {
            if !metadata.file_type().is_socket() {
                bail!("refusing to replace non-socket path {}", path.display());
            }
            std::fs::remove_file(path)
                .with_context(|| format!("remove stale observation socket {}", path.display()))?;
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(error).with_context(|| format!("inspect {}", path.display()));
        }
    }
    Ok(())
}

struct SocketGuard(PathBuf);

impl Drop for SocketGuard {
    fn drop(&mut self) {
        if std::fs::symlink_metadata(&self.0).is_ok_and(|metadata| metadata.file_type().is_socket())
        {
            let _ = std::fs::remove_file(&self.0);
        }
    }
}

fn encode(value: &impl Serialize) -> Result<Vec<u8>> {
    let body = serde_json::to_vec(&FrameRef {
        version: PROTOCOL_VERSION,
        body: value,
    })
    .context("encode observation frame")?;
    if body.len() > MAX_FRAME {
        bail!("observation frame exceeds {MAX_FRAME} bytes");
    }
    Ok(body)
}

fn decode<T: DeserializeOwned>(body: &[u8]) -> Result<T> {
    let frame: Frame<T> = serde_json::from_slice(body).context("decode observation frame")?;
    if frame.version != PROTOCOL_VERSION {
        bail!(
            "unsupported observation protocol version {} (expected {PROTOCOL_VERSION})",
            frame.version
        );
    }
    Ok(frame.body)
}

async fn send(stream: &mut UnixStream, value: &impl Serialize) -> Result<()> {
    let body = encode(value)?;
    let length = u32::try_from(body.len()).context("observation frame length overflow")?;
    stream.write_all(&length.to_be_bytes()).await?;
    stream.write_all(&body).await?;
    stream.flush().await.context("write observation frame")
}

async fn receive<T: DeserializeOwned>(stream: &mut UnixStream) -> Result<T> {
    let mut length = [0; 4];
    stream
        .read_exact(&mut length)
        .await
        .context("read observation frame length")?;
    let length = u32::from_be_bytes(length) as usize;
    if length > MAX_FRAME {
        bail!("observation frame exceeds {MAX_FRAME} bytes");
    }
    let mut body = vec![0; length];
    stream
        .read_exact(&mut body)
        .await
        .context("read observation frame body")?;
    decode(&body)
}

#[cfg(test)]
mod tests;
