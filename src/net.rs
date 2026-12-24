use anyhow::{Context, Result, ensure};
use axum::body::{Body, to_bytes};
use bytes::Bytes;
use futures_util::Stream;
use serde::{Serialize, de::DeserializeOwned};
use std::{fs, path::Path, time::Duration};

pub const SCAN_CONCURRENCY: usize = 5;
pub const PAGE_TIMEOUT: Duration = Duration::from_secs(10);
pub(crate) const MAX_PAGE: usize = 12_000_000;

/// Flush small SSE frames without waiting for a delayed ACK on reused connections.
pub fn low_latency(
    listener: tokio::net::TcpListener,
) -> impl axum::serve::Listener<Io = tokio::net::TcpStream, Addr = std::net::SocketAddr> {
    use axum::serve::ListenerExt;
    listener.tap_io(|socket| {
        if let Err(error) = socket.set_nodelay(true) {
            crate::elog!("billion-token-router: setting TCP_NODELAY: {error}");
        }
    })
}

pub fn client() -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .tcp_nodelay(true)
        .connect_timeout(Duration::from_secs(5))
        .pool_idle_timeout(Duration::from_secs(330))
        .pool_max_idle_per_host(64)
}

pub(crate) async fn capped<E>(
    stream: impl Stream<Item = Result<Bytes, E>> + Send + 'static,
    limit: usize,
) -> Result<Bytes, axum::Error>
where
    E: Into<axum::BoxError>,
{
    // Axum's to_bytes applies http_body_util::Limited before collecting frames.
    to_bytes(Body::from_stream(stream), limit).await
}

pub async fn get(http: &reqwest::Client, url: &str) -> Result<Bytes> {
    let send = http
        .get(url)
        .header("User-Agent", "billion-token-router/2.0")
        .send();
    let response = tokio::time::timeout(PAGE_TIMEOUT, send)
        .await??
        .error_for_status()?;
    Ok(tokio::time::timeout(PAGE_TIMEOUT, capped(response.bytes_stream(), MAX_PAGE)).await??)
}

pub fn load<T: DeserializeOwned + Default>(dir: &Path, name: &str) -> Result<T> {
    let path = dir.join(name);
    if !path.try_exists()? {
        return Ok(T::default());
    }
    ensure!(
        path.metadata()?.len() <= MAX_PAGE as u64,
        "oversized {name}"
    );
    serde_json::from_slice(&fs::read(path)?).with_context(|| format!("reading {name}"))
}

pub fn save(dir: &Path, name: &str, value: &impl Serialize) -> Result<()> {
    let tmp = dir.join(format!("{name}.new"));
    fs::write(&tmp, serde_json::to_vec_pretty(value)?)?;
    Ok(fs::rename(tmp, dir.join(name))?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn body_limit_counts_all_frames_and_never_returns_a_truncated_page() {
        let chunks = || {
            futures_util::stream::iter([
                Ok::<_, std::io::Error>(Bytes::from_static(b"ab")),
                Ok(Bytes::from_static(b"cd")),
            ])
        };
        assert_eq!(capped(chunks(), 4).await.unwrap(), "abcd");
        let error = capped(chunks(), 3).await.unwrap_err();
        assert!(error.into_inner().is::<http_body_util::LengthLimitError>());
    }
}
