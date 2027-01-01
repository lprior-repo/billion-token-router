use anyhow::{Context, Result, ensure};
use axum::body::{Body, to_bytes};
use bytes::Bytes;
use futures_util::Stream;
use serde::{Serialize, de::DeserializeOwned};
use std::{
    fs,
    io::Write,
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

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

fn valid_state_name(name: &str) -> bool {
    !name.is_empty()
        && name != "."
        && name != ".."
        && !name.contains('/')
        && !name.contains('\\')
        && !name.contains('\0')
}

pub fn load<T: DeserializeOwned + Default>(dir: &Path, name: &str) -> Result<T> {
    ensure!(valid_state_name(name), "invalid state file name {name:?}");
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
    ensure!(valid_state_name(name), "invalid state file name {name:?}");
    let bytes = serde_json::to_vec_pretty(value)?;
    ensure!(bytes.len() <= MAX_PAGE, "oversized {name}");
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = dir.join(format!(".{name}.{}.{seq}.tmp", std::process::id()));
    let write_and_sync = || -> Result<()> {
        let mut open = fs::OpenOptions::new();
        open.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            open.mode(0o600);
        }
        let mut file = open.open(&tmp)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        Ok(())
    };
    if let Err(err) = write_and_sync() {
        let _ = fs::remove_file(&tmp);
        return Err(err);
    }
    if let Err(err) = fs::rename(&tmp, dir.join(name)) {
        let _ = fs::remove_file(&tmp);
        return Err(err.into());
    }
    #[cfg(unix)]
    if let Ok(parent) = fs::File::open(dir) {
        let _ = parent.sync_all();
    }
    Ok(())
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

    #[test]
    fn save_is_atomic_and_rejects_oversized_payload_without_clobbering_existing() {
        let dir = std::env::temp_dir().join(format!(
            "btr-net-save-{}-{}",
            std::process::id(),
            TMP_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&dir).unwrap();
        save(&dir, "state.json", &serde_json::json!({"ok": true})).unwrap();
        let before = fs::read_to_string(dir.join("state.json")).unwrap();
        let huge = "x".repeat(MAX_PAGE + 1);
        assert!(save(&dir, "state.json", &huge).is_err());
        assert_eq!(fs::read_to_string(dir.join("state.json")).unwrap(), before);
        let leftovers: Vec<_> = fs::read_dir(&dir)
            .unwrap()
            .filter_map(Result::ok)
            .map(|e| e.file_name())
            .collect();
        assert_eq!(leftovers, vec![std::ffi::OsString::from("state.json")]);
        for bad in ["", ".", "..", "../escape.json", "a/b.json", "a\\b.json"] {
            assert!(save(&dir, bad, &serde_json::json!({})).is_err());
            assert!(load::<serde_json::Value>(&dir, bad).is_err());
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(dir.join("state.json"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }
        let _ = fs::remove_dir_all(&dir);
    }
}
