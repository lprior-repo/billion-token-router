use ai_deals_core::domain::Gpu;
use billion_token_router::durable::{self, Client, Completion, Failure, Intent, Summary, Target};
use fjall::{Database, KeyspaceCreateOptions};
use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::Barrier,
    task::JoinHandle,
    time::{sleep, timeout},
};

const SETTLED: u64 = 4_300;
const HISTORY_BOUND: usize = 4_096;
const TEST_TIMEOUT: Duration = Duration::from_secs(120);
static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct Broker {
    client: Client,
    server: JoinHandle<anyhow::Result<()>>,
}

impl Broker {
    async fn start(root: &Path) -> Self {
        let socket = root.join("broker.sock");
        let store = root.join("store");
        let server = tokio::spawn(durable::serve(socket.clone(), store));
        let client = Client::new(socket.clone());
        let mut broker = Self { client, server };
        timeout(Duration::from_secs(10), async {
            loop {
                if broker.server.is_finished() {
                    let result = (&mut broker.server).await.unwrap();
                    panic!("durable broker stopped during startup: {result:?}");
                }
                if broker.client.summary().await.is_ok() {
                    return;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("durable broker did not become ready");
        broker
    }

    async fn stop(&mut self) {
        self.server.abort();
        let _ = (&mut self.server).await;
        sleep(Duration::from_millis(50)).await;
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        self.server.abort();
    }
}

struct TestDir(PathBuf);

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn temp_root() -> TestDir {
    let sequence = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let root = PathBuf::from("/tmp").join(format!(
        "btr-durable-stress-{}-{nonce}-{sequence}",
        std::process::id()
    ));
    std::fs::create_dir_all(&root).unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    TestDir(root)
}

fn intent(request_id: u64, gpu: Gpu) -> Intent {
    Intent {
        request_id,
        session: None,
        target: Target::Gpu(gpu),
        max_tokens: 1,
    }
}

fn completion(cost_micro: Option<u64>) -> Completion {
    Completion {
        prompt_tokens: 3,
        completion_tokens: 5,
        cost_micro,
    }
}

fn known_cost(request_id: u64) -> Option<u64> {
    match request_id % 5 {
        0 => Some(1 + request_id % 7),
        2 => Some(100 + request_id % 11),
        _ => None,
    }
}

fn expected_summary(disconnected: u64) -> Summary {
    let per_outcome = SETTLED / 5;
    Summary {
        attempts: SETTLED + disconnected,
        completed: per_outcome * 2,
        failed: per_outcome * 3 + disconnected,
        unknown: per_outcome + disconnected,
        cost_micro: (0..SETTLED).filter_map(known_cost).sum(),
    }
}

async fn settle_clients(client: Client) {
    let workers = Gpu::TOTAL_SLOTS;
    let mut tasks = Vec::with_capacity(workers);
    for worker in 0..workers {
        let client = client.clone();
        let gpu = if worker < Gpu::Rtx5090.slots() as usize {
            Gpu::Rtx5090
        } else {
            Gpu::Rtx3090
        };
        tasks.push(tokio::spawn(async move {
            let mut request_id = worker as u64;
            while request_id < SETTLED {
                let permit = client
                    .acquire(intent(request_id, gpu))
                    .await
                    .unwrap_or_else(|error| {
                        panic!("acquire failed for request {request_id}: {error:#}")
                    });
                match request_id % 5 {
                    0 | 1 => permit.complete(completion(known_cost(request_id))).await,
                    2 | 3 => {
                        permit
                            .fail(Failure {
                                unknown: false,
                                usage: Some(completion(known_cost(request_id))),
                            })
                            .await
                    }
                    4 => {
                        permit
                            .fail(Failure {
                                unknown: true,
                                usage: None,
                            })
                            .await
                    }
                    _ => unreachable!(),
                }
                .unwrap_or_else(|error| {
                    panic!("settlement failed for request {request_id}: {error:#}")
                });
                request_id += workers as u64;
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
}

async fn disconnect_clients(client: Client, first_request_id: u64) {
    let barrier = Arc::new(Barrier::new(Gpu::TOTAL_SLOTS));
    let mut tasks = Vec::with_capacity(Gpu::TOTAL_SLOTS);
    for worker in 0..Gpu::TOTAL_SLOTS {
        let client = client.clone();
        let barrier = barrier.clone();
        let gpu = if worker < Gpu::Rtx5090.slots() as usize {
            Gpu::Rtx5090
        } else {
            Gpu::Rtx3090
        };
        tasks.push(tokio::spawn(async move {
            let permit = client
                .acquire(intent(first_request_id + worker as u64, gpu))
                .await
                .unwrap();
            barrier.wait().await;
            drop(permit);
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
}

async fn wait_for_summary(client: &Client, expected: Summary) {
    timeout(Duration::from_secs(15), async {
        loop {
            let summary = client.summary().await.unwrap();
            if summary.attempts == expected.attempts
                && summary.completed + summary.failed == expected.attempts
            {
                return;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("durable settlements did not drain");
    assert_eq!(client.summary().await.unwrap(), expected);
}

fn assert_store_drained_and_bounded(root: &Path) {
    let db = Database::builder(root.join("store/orchestration-v1"))
        .open()
        .unwrap();
    let pending = db
        .keyspace("pending", KeyspaceCreateOptions::default)
        .unwrap();
    let history = db
        .keyspace("history", KeyspaceCreateOptions::default)
        .unwrap();
    assert_eq!(pending.iter().count(), 0, "settled permits leaked");
    assert_eq!(history.iter().count(), HISTORY_BOUND);
}

async fn stress() -> anyhow::Result<()> {
    let root = temp_root();
    let mut broker = Broker::start(&root.0).await;

    settle_clients(broker.client.clone()).await;
    wait_for_summary(&broker.client, expected_summary(0)).await;

    disconnect_clients(broker.client.clone(), SETTLED).await;
    let disconnected = Gpu::TOTAL_SLOTS as u64;
    wait_for_summary(&broker.client, expected_summary(disconnected)).await;

    broker.stop().await;
    assert_store_drained_and_bounded(&root.0);

    broker = Broker::start(&root.0).await;
    assert_eq!(
        broker.client.summary().await?,
        expected_summary(disconnected),
        "summary changed after reopening the durable store"
    );
    broker.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "offline durable broker stress test; opt in explicitly"]
async fn durable_broker_handles_bounded_concurrent_settlements() {
    timeout(TEST_TIMEOUT, stress())
        .await
        .expect("durable stress test exceeded 120 seconds")
        .unwrap();
}
