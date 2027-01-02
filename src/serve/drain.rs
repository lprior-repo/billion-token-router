use ai_deals_core::core::{MAX_INFLIGHT, MAX_WAITING};
use axum::{
    Router,
    http::{StatusCode, header},
    response::Response,
    serve::Listener,
};
use std::{fmt::Debug, future::IntoFuture, io, sync::Arc};
#[cfg(unix)]
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;

const CAPACITY: usize = MAX_INFLIGHT + MAX_WAITING + super::ingress::MAX_UPLOADS;

#[derive(Debug, thiserror::Error)]
pub(super) enum Admission {
    #[error("router draining")]
    Draining,
    #[error("request capacity exhausted")]
    Full,
}

#[derive(Clone)]
pub struct Drain {
    stopping: CancellationToken,
    active: Arc<Semaphore>,
}

impl Drain {
    pub(super) fn new() -> Self {
        Self {
            stopping: CancellationToken::new(),
            active: Arc::new(Semaphore::new(CAPACITY)),
        }
    }

    pub(super) fn enter(&self) -> Result<OwnedSemaphorePermit, Admission> {
        let guard = Arc::clone(&self.active).try_acquire_owned();
        if self.is_draining() {
            return Err(Admission::Draining);
        }
        guard.map_err(|_| Admission::Full)
    }

    pub(super) fn is_draining(&self) -> bool {
        self.stopping.is_cancelled()
    }

    pub fn begin(&self) {
        self.stopping.cancel();
    }

    pub async fn drained(&self) {
        self.stopping.cancelled().await;
        let _all = self.active.acquire_many(CAPACITY as u32).await;
    }

    pub(super) fn unavailable() -> Response {
        let mut response = super::error(
            StatusCode::SERVICE_UNAVAILABLE,
            "server_error",
            "billion-token-router: router restarting",
        );
        response
            .headers_mut()
            .insert(header::RETRY_AFTER, header::HeaderValue::from_static("1"));
        response
    }

    fn interrupt(&self) -> bool {
        if self.is_draining() {
            crate::elog!("billion-token-router: second stop signal, terminating active requests");
            return true;
        }
        self.begin();
        crate::elog!(
            "billion-token-router: draining active requests; new chats receive 503 Retry-After"
        );
        false
    }

    pub(super) async fn serve<L>(self, listener: L, router: Router) -> io::Result<()>
    where
        L: Listener,
        L::Addr: Debug,
    {
        #[cfg(unix)]
        let mut term = signal(SignalKind::terminate())?;
        #[cfg(unix)]
        let mut interrupt = signal(SignalKind::interrupt())?;
        let signals = async {
            loop {
                #[cfg(unix)]
                tokio::select! {
                    _ = term.recv() => (),
                    _ = interrupt.recv() => (),
                }
                #[cfg(not(unix))]
                tokio::signal::ctrl_c().await?;
                if self.interrupt() {
                    return Ok(());
                }
            }
        };
        let drain = self.clone();
        let flushed = CancellationToken::new();
        let signal_flush = flushed.clone();
        let shutdown = async move {
            drain.drained().await;
            signal_flush.cancel();
        };
        let server = axum::serve(listener, router)
            .with_graceful_shutdown(shutdown)
            .into_future();
        tokio::pin!(server);
        tokio::select! {
            result = &mut server => result,
            result = signals => result,
            _ = async {
                flushed.cancelled().await;
                tokio::time::sleep(std::time::Duration::from_secs(10)).await;
            } => Err(io::Error::new(io::ErrorKind::TimedOut, "connection flush exceeded shutdown grace")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn first_interrupt_drains_and_only_second_interrupt_forces_exit() -> anyhow::Result<()> {
        let drain = Drain::new();
        let _active = drain.enter()?;
        assert!(!drain.interrupt());
        assert!(matches!(drain.enter(), Err(Admission::Draining)));
        let drained = std::pin::pin!(drain.drained());
        assert!(futures_util::poll!(drained).is_pending());
        assert!(drain.interrupt());
        Ok(())
    }

    #[tokio::test]
    async fn active_chat_keeps_listener_available_for_retry_responses() -> anyhow::Result<()> {
        let client = crate::net::client().build()?;
        let (router, _, drain) = super::super::app(
            std::path::PathBuf::new(),
            client.clone(),
            super::super::ReqwestUpstream(client.clone()),
            crate::plan::Tuning::default(),
            None,
        )?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let guard = drain.enter()?;
        let signal = drain.clone();
        let task = tokio::spawn(drain.serve(listener, router));
        signal.begin();
        let status: serde_json::Value = serde_json::from_slice(
            &client
                .get(format!("http://{addr}/status.json"))
                .send()
                .await?
                .bytes()
                .await?,
        )?;
        assert_eq!(status["draining"], true);
        assert!(
            client
                .get(format!("http://{addr}/status"))
                .send()
                .await?
                .text()
                .await?
                .contains("Draining:")
        );
        let mut ids = Vec::new();
        for path in ["v1", "gpu/5090/v1", "gpu/3090/v1"] {
            let reply = client
                .post(format!("http://{addr}/{path}/chat/completions"))
                .body("{}")
                .send()
                .await?;
            assert_eq!(reply.status(), StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(reply.headers()[header::RETRY_AFTER], "1");
            ids.push(
                reply.headers()["x-ai-deals-request-id"]
                    .to_str()?
                    .parse::<u64>()?,
            );
        }
        let logs = client
            .get(format!("http://{addr}/logs"))
            .send()
            .await?
            .error_for_status()?;
        assert_eq!(logs.headers()[header::CACHE_CONTROL], "no-store");
        let entries: Vec<serde_json::Value> = serde_json::from_slice(&logs.bytes().await?)?;
        assert_eq!(entries.len(), ids.len());
        for (entry, id) in entries.iter().zip(ids) {
            assert_eq!(entry["event"], "response");
            assert_eq!(entry["request_id"], id);
            assert_eq!(entry["status"], 503);
        }
        let metrics = client
            .get(format!("http://{addr}/metrics"))
            .send()
            .await?
            .error_for_status()?;
        assert!(
            metrics.headers()[header::CONTENT_TYPE]
                .to_str()?
                .starts_with("application/openmetrics-text")
        );
        let text = metrics.text().await?;
        for line in [
            "ai_deals_draining 1",
            "ai_deals_response_errors_total 3",
            "ai_deals_cloud_attempts_total 0",
            "# EOF",
        ] {
            assert!(text.lines().any(|s| s == line), "missing {line}");
        }
        drop(guard);
        tokio::time::timeout(std::time::Duration::from_secs(2), task).await???;
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn unix_listener_serves_readiness_and_shuts_down() -> anyhow::Result<()> {
        use axum::routing::get;
        use std::os::unix::fs::DirBuilderExt;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos();
        let directory = std::path::PathBuf::from(format!(
            "/tmp/billion-token-router-{}-{unique}",
            std::process::id()
        ));
        std::fs::DirBuilder::new().mode(0o700).create(&directory)?;
        let path = directory.join("ready.sock");
        let listener = tokio::net::UnixListener::bind(&path)?;
        let drain = Drain::new();
        let router = Router::new().route("/ready", get(|| async { "ready" }));
        let task = tokio::spawn(drain.clone().serve(listener, router));

        let mut stream = tokio::net::UnixStream::connect(&path).await?;
        stream
            .write_all(b"GET /ready HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await?;
        let mut response = Vec::new();
        stream.read_to_end(&mut response).await?;
        let response = std::str::from_utf8(&response)?;
        assert!(response.starts_with("HTTP/1.1 200 OK"));
        assert!(response.ends_with("ready"));

        drain.begin();
        tokio::time::timeout(std::time::Duration::from_secs(2), task).await???;
        std::fs::remove_file(path)?;
        std::fs::remove_dir(directory)?;
        Ok(())
    }
}
