use super::{Client, Record, serve};
use anyhow::{Context, Result, bail};
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    task::JoinHandle,
    time::{sleep, timeout},
};

const WAIT: Duration = Duration::from_secs(5);
static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TestDir(PathBuf);

impl TestDir {
    fn new() -> Result<Self> {
        let sequence = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let nonce = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let path = PathBuf::from("/tmp").join(format!(
            "btr-observation-{}-{nonce}-{sequence}",
            std::process::id()
        ));
        std::fs::create_dir(&path)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700))?;
        }
        Ok(Self(path))
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Broker {
    dir: TestDir,
    server: JoinHandle<Result<()>>,
}

impl Broker {
    async fn start() -> Result<Self> {
        let dir = TestDir::new()?;
        let server = tokio::spawn(serve(dir.0.clone()));
        let broker = Self { dir, server };
        timeout(WAIT, async {
            loop {
                if broker.server.is_finished() {
                    bail!("observation broker stopped during startup");
                }
                if broker.client().health().await.is_ok() {
                    return Ok(());
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .context("observation broker did not become ready")??;
        Ok(broker)
    }

    fn client(&self) -> Client {
        Client::new(&self.dir.0.join("broker.sock"))
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        self.server.abort();
    }
}

async fn get_eventually(client: &Client, pid: u32, id: u64) -> Result<Value> {
    timeout(WAIT, async {
        loop {
            if let Some(value) = client.get(pid, id).await? {
                return Ok::<_, anyhow::Error>(value);
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .with_context(|| format!("trace {pid}/{id} did not become visible"))?
}

async fn recent_eventually(
    client: &Client,
    metrics: bool,
    limit: usize,
    expected: usize,
) -> Result<Vec<Value>> {
    timeout(WAIT, async {
        loop {
            let values: Vec<Value> = client.recent(metrics, limit).await?;
            if values.len() == expected {
                return Ok::<_, anyhow::Error>(values);
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .with_context(|| format!("recent values did not reach length {expected}"))?
}

fn now_ms() -> Result<u64> {
    Ok(u64::try_from(
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis(),
    )?)
}

fn trace(pid: u32, id: u64, at_ms: u64) -> Record {
    Record::Trace {
        pid,
        id,
        at_ms,
        data: json!({"pid":pid,"id":id,"at_ms":at_ms,"value":format!("trace-{id}")}),
    }
}

fn metrics(at_ms: u64, revision: u64) -> Record {
    Record::Metrics {
        at_ms,
        data: json!({
            "at_ms":at_ms,
            "worker_pid":41,
            "policy_revision":revision,
            "metrics":{"requests":revision}
        }),
    }
}

#[tokio::test]
async fn records_survive_client_replacement() -> Result<()> {
    let broker = Broker::start().await?;
    let first = broker.client();
    let at_ms = now_ms()?.saturating_sub(1_000);
    let expected_trace = json!({"pid":7,"id":9,"at_ms":at_ms,"value":"trace-9"});
    let expected_metrics = json!({
        "at_ms":at_ms + 1,
        "worker_pid":41,
        "policy_revision":3,
        "metrics":{"requests":3}
    });
    first.submit(trace(7, 9, at_ms));
    first.submit(metrics(at_ms + 1, 3));
    drop(first);

    let replacement = broker.client();
    assert_eq!(get_eventually(&replacement, 7, 9).await?, expected_trace);
    assert_eq!(
        recent_eventually(&replacement, false, 10, 1).await?,
        vec![expected_trace]
    );
    assert_eq!(
        recent_eventually(&replacement, true, 10, 1).await?,
        vec![expected_metrics]
    );

    let health = timeout(WAIT, async {
        loop {
            let health: Value = replacement.health().await?;
            if health["bytes"].as_u64().is_some_and(|bytes| bytes > 0) {
                return Ok::<_, anyhow::Error>(health);
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .context("observation health did not reflect persisted bytes")??;
    assert_eq!(health["ready"], json!(true));
    assert_eq!(health["retention_days"], json!(7));
    assert_eq!(health["dropped"], json!(0));
    assert_eq!(health["write_errors"], json!(0));
    Ok(())
}

#[tokio::test]
async fn recent_is_bounded_and_ordered_by_timestamp() -> Result<()> {
    let broker = Broker::start().await?;
    let client = broker.client();
    let at_ms = now_ms()?.saturating_sub(1_000);
    for record in [
        trace(7, 3, at_ms + 30),
        trace(7, 1, at_ms + 10),
        trace(7, 2, at_ms + 20),
        metrics(at_ms + 300, 3),
        metrics(at_ms + 100, 1),
        metrics(at_ms + 200, 2),
    ] {
        client.submit(record);
    }
    recent_eventually(&client, false, 10, 3).await?;
    recent_eventually(&client, true, 10, 3).await?;

    let traces = recent_eventually(&client, false, 2, 2).await?;
    assert_eq!(
        traces,
        vec![
            json!({"pid":7,"id":3,"at_ms":at_ms + 30,"value":"trace-3"}),
            json!({"pid":7,"id":2,"at_ms":at_ms + 20,"value":"trace-2"})
        ]
    );
    let metrics = recent_eventually(&client, true, 2, 2).await?;
    assert_eq!(
        metrics,
        vec![
            json!({
                "at_ms":at_ms + 300,
                "worker_pid":41,
                "policy_revision":3,
                "metrics":{"requests":3}
            }),
            json!({
                "at_ms":at_ms + 200,
                "worker_pid":41,
                "policy_revision":2,
                "metrics":{"requests":2}
            })
        ]
    );
    assert!(client.recent(false, 0).await?.is_empty());
    assert!(client.recent(true, 0).await?.is_empty());
    assert_eq!(client.recent(false, 10).await?.len(), 3);
    assert_eq!(client.recent(true, 10).await?.len(), 3);
    Ok(())
}

#[tokio::test]
async fn idle_broker_is_ready_and_empty() -> Result<()> {
    let broker = Broker::start().await?;
    let client = broker.client();
    let health = client.health().await?;
    assert_eq!(health["ready"], json!(true));
    assert_eq!(health["retention_days"], json!(7));
    assert_eq!(health["dropped"], json!(0));
    assert_eq!(health["write_errors"], json!(0));
    assert!(client.recent(false, 10).await?.is_empty());
    assert!(client.recent(true, 10).await?.is_empty());
    assert_eq!(client.get(7, 9).await?, None);
    Ok(())
}

#[tokio::test]
async fn unavailable_broker_returns_errors_within_bounds() -> Result<()> {
    let dir = TestDir::new()?;
    let client = Client::new(&dir.0.join("broker.sock"));
    let get = timeout(Duration::from_secs(1), client.get(7, 9)).await?;
    assert!(get.is_err());
    let recent = timeout(Duration::from_secs(1), client.recent(false, 10)).await?;
    assert!(recent.is_err());
    let health = timeout(Duration::from_secs(1), client.health()).await?;
    assert!(health.is_err());
    Ok(())
}
