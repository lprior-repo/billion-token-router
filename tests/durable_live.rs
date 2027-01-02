#![cfg(unix)]

//! Opt-in live smoke test for the real release durable supervisor.
//!
//! Spawns an isolated supervisor (loopback ephemeral port, private 0700 state
//! directory, real `billion-token-router` worker with `--no-local`) in its own
//! Unix process group and drives one non-streaming and one streaming inference
//! request through it, checking worker replacement on SIGUSR2 and durable
//! ledger survival across a graceful restart. No live service is touched;
//! child output is discarded.
//!
//! Run with:
//!   UNUSED_MARKET_API_KEY=... BTR_DURABLE_LIVE=1 \
//!     cargo test --release --test durable_live -- --ignored --nocapture
//! Optional bounded concurrent stress (8 unique synthetic prompts, all must
//! succeed) on the restarted worker:
//!   BTR_DURABLE_LIVE_STRESS=1 ...

use anyhow::{Context, Result, anyhow, ensure};
use futures_util::{StreamExt, stream::FuturesUnordered};
use nix::{
    sys::signal::{Signal, kill, killpg},
    unistd::{Pid, getpgid},
};
use reqwest::{Client, header};
use serde_json::Value;
use std::{
    path::{Path, PathBuf},
    process::Stdio,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    process::{Child, Command},
    time::{Instant, sleep, timeout},
};

const OPT_IN: &str = "BTR_DURABLE_LIVE";
const STRESS: &str = "BTR_DURABLE_LIVE_STRESS";
const STARTUP: Duration = Duration::from_secs(150);
const REQUEST: Duration = Duration::from_secs(240);
const STATUS: Duration = Duration::from_secs(5);
const SHUTDOWN: Duration = Duration::from_secs(60);
const SETTLE: Duration = Duration::from_secs(120);
const MAX_BODY: usize = 512 * 1024;
static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

fn worker_program() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_billion-token-router"))
}

/// Ignored child entry point: runs the real supervisor with the real worker
/// binary, mirroring `tests/supervisor.rs`.
#[test]
#[ignore = "process entry point spawned by the durable live integration test"]
fn durable_live_supervisor_entry() {
    let Ok(addr) = std::env::var("BTR_DURABLE_LIVE_ADDR") else {
        return;
    };
    let dir = PathBuf::from(std::env::var_os("BTR_DURABLE_LIVE_DIR").unwrap());
    let program = worker_program();
    if !program.is_file() {
        std::process::exit(1);
    }
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let result = runtime.block_on(billion_token_router::supervisor::run_with_program(
        &addr, dir, program, true, false,
    ));
    if result.is_err() {
        std::process::exit(1);
    }
}

struct Scratch {
    path: PathBuf,
}

impl Scratch {
    /// Short private scratch directory; Unix socket paths stay below SUN_LEN.
    fn new() -> Result<Self> {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| anyhow!("system clock"))?
            .as_nanos();
        let sequence = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let path =
            Path::new("/tmp").join(format!("btr-dl-{}-{nonce}-{sequence}", std::process::id()));
        let mut builder = std::fs::DirBuilder::new();
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder
            .create(&path)
            .map_err(|_| anyhow!("create isolated scratch directory"))?;
        Ok(Self { path })
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

struct Supervisor {
    child: Child,
    addr: std::net::SocketAddr,
    clean: bool,
}

impl Supervisor {
    fn spawn(root: &Path, state: &Path, addr: std::net::SocketAddr) -> Result<Self> {
        let program = std::env::current_exe().map_err(|_| anyhow!("resolve test binary"))?;
        let mut command = Command::new(program);
        command
            .args(["--exact", "durable_live_supervisor_entry", "--ignored"])
            .env("BTR_DURABLE_LIVE_ADDR", addr.to_string())
            .env("BTR_DURABLE_LIVE_DIR", state)
            .env("XDG_STATE_HOME", root)
            .current_dir(root)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        // Dedicated process group: the supervisor and its workers can be
        // signalled together on failure, and never after a clean shutdown.
        command.process_group(0);
        let child = command
            .spawn()
            .map_err(|_| anyhow!("spawn isolated supervisor"))?;
        Ok(Self {
            child,
            addr,
            clean: false,
        })
    }

    fn pid(&self) -> Result<Pid> {
        let id = self
            .child
            .id()
            .context("supervisor exited before its pid was read")?;
        Ok(Pid::from_raw(i32::try_from(id)?))
    }

    fn exited(&mut self) -> bool {
        matches!(self.child.try_wait(), Ok(Some(_)))
    }

    /// Confirm the reported worker belongs to this supervisor's process group
    /// before any live credential is sent through it.
    fn verify_worker_group(&self, worker: u32) -> Result<()> {
        let group =
            getpgid(Some(self.pid()?)).map_err(|_| anyhow!("read supervisor process group"))?;
        let worker = Pid::from_raw(i32::try_from(worker)?);
        let worker_group =
            getpgid(Some(worker)).map_err(|_| anyhow!("read worker process group"))?;
        ensure!(
            worker_group == group,
            "worker outside supervisor process group"
        );
        Ok(())
    }

    async fn wait_ready(&mut self, client: &Client) -> Result<Value> {
        timeout(STARTUP, async {
            loop {
                if self.exited() {
                    return Err(anyhow!("supervisor exited before readiness"));
                }
                if let Some(snapshot) = status(client, self.addr).await {
                    return Ok(snapshot);
                }
                sleep(Duration::from_millis(250)).await;
            }
        })
        .await
        .map_err(|_| anyhow!("supervisor readiness timed out"))?
    }

    async fn shutdown(&mut self) -> Result<()> {
        kill(self.pid()?, Signal::SIGTERM)?;
        let status = timeout(SHUTDOWN, self.child.wait())
            .await
            .map_err(|_| anyhow!("graceful supervisor shutdown timed out"))?
            .map_err(|_| anyhow!("wait for supervisor"))?;
        ensure!(status.success(), "supervisor did not exit cleanly");
        self.clean = true;
        Ok(())
    }
}

impl Drop for Supervisor {
    fn drop(&mut self) {
        if self.clean || self.exited() {
            return;
        }
        if let Ok(pid) = self.pid() {
            let _ = killpg(pid, Signal::SIGKILL);
        }
    }
}

fn ephemeral_addr() -> Result<std::net::SocketAddr> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0")
        .map_err(|_| anyhow!("reserve loopback ephemeral port"))?;
    listener
        .local_addr()
        .map_err(|_| anyhow!("read loopback ephemeral port"))
}

/// Prepare a short private isolated state home, copying only benchmarks.json.
fn isolated_state(scratch: &Scratch) -> Result<PathBuf> {
    let state = scratch.path().join("billion-token-router");
    std::fs::create_dir(&state).map_err(|_| anyhow!("create isolated state directory"))?;
    let user_state = dirs::state_dir()
        .context("resolve user state directory")?
        .join("billion-token-router");
    let benchmarks = user_state.join("benchmarks.json");
    if benchmarks.is_file() {
        std::fs::copy(&benchmarks, state.join("benchmarks.json"))
            .map_err(|_| anyhow!("copy benchmarks.json into isolated state"))?;
    }
    Ok(state)
}

fn http() -> Result<Client> {
    Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        // Never replay a billable inference request.
        .retry(reqwest::retry::never())
        .build()
        .map_err(|_| anyhow!("build isolated HTTP client"))
}

/// Status snapshot; `None` means the supervisor is not serving yet.
async fn status(client: &Client, addr: std::net::SocketAddr) -> Option<Value> {
    let response = client
        .get(format!("http://{addr}/status.json"))
        .timeout(STATUS)
        .send()
        .await
        .ok()?;
    if !response.status().is_success() {
        return None;
    }
    let body = response.bytes().await.ok()?;
    serde_json::from_slice(&body).ok()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Counters {
    attempts: u64,
    completed: u64,
    failed: u64,
    unknown: u64,
    cost_micro: u64,
}

fn counters(status: &Value) -> Result<Counters> {
    ensure!(
        status["durable"]["state"] == "ready",
        "durable ledger not ready"
    );
    let c = &status["durable"]["counters"];
    let field = |name: &str| -> Result<u64> {
        c[name]
            .as_u64()
            .with_context(|| format!("missing durable counter {name}"))
    };
    Ok(Counters {
        attempts: field("attempts")?,
        completed: field("completed")?,
        failed: field("failed")?,
        unknown: field("unknown")?,
        cost_micro: field("cost_micro")?,
    })
}

fn worker_pid(status: &Value) -> Result<u32> {
    status["worker_pid"]
        .as_u64()
        .and_then(|pid| u32::try_from(pid).ok())
        .context("missing worker pid")
}

async fn wait_new_worker(
    client: &Client,
    supervisor: &mut Supervisor,
    previous: u32,
) -> Result<Value> {
    timeout(STARTUP, async {
        loop {
            if supervisor.exited() {
                return Err(anyhow!("supervisor exited during worker replacement"));
            }
            if let Some(snapshot) = status(client, supervisor.addr).await
                && worker_pid(&snapshot).is_ok_and(|pid| pid != previous)
            {
                return Ok(snapshot);
            }
            sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .map_err(|_| anyhow!("worker replacement timed out"))?
}

/// Wait until no request is in flight and every recorded attempt has reached a
/// terminal outcome (`attempts == completed + failed`).
async fn wait_settled(client: &Client, supervisor: &mut Supervisor) -> Result<Value> {
    timeout(SETTLE, async {
        loop {
            if supervisor.exited() {
                return Err(anyhow!("supervisor exited while ledger settled"));
            }
            if let Some(snapshot) = status(client, supervisor.addr).await {
                let idle = snapshot.get("inflight").and_then(Value::as_u64) == Some(0);
                let waiting = snapshot.get("waiting").and_then(Value::as_u64) == Some(0);
                let reconciled =
                    counters(&snapshot).is_ok_and(|c| c.attempts == c.completed + c.failed);
                if idle && waiting && reconciled {
                    return Ok(snapshot);
                }
            }
            sleep(Duration::from_millis(500)).await;
        }
    })
    .await
    .map_err(|_| anyhow!("ledger did not settle"))?
}

fn chat_body(prompt: &str, stream: bool) -> Value {
    serde_json::json!({
        "model": "auto",
        "messages": [
            {"role": "system", "content": "Answer with only the integer result."},
            {"role": "user", "content": prompt},
        ],
        "stream": stream,
        "max_tokens": 128,
    })
}

async fn chat_once(
    client: &Client,
    addr: std::net::SocketAddr,
    key: &str,
    prompt: &str,
    expected: &str,
    stream: bool,
) -> Result<Duration> {
    let start = Instant::now();
    let response = client
        .post(format!("http://{addr}/v1/chat/completions"))
        .bearer_auth(key)
        .header(header::CONTENT_TYPE, "application/json")
        .timeout(REQUEST)
        .body(
            serde_json::to_vec(&chat_body(prompt, stream))
                .map_err(|_| anyhow!("encode completion request"))?,
        )
        .send()
        .await
        .map_err(|_| anyhow!("inference request failed"))?;
    let code = response.status();
    if !code.is_success() {
        // Status codes only: never response bodies or headers.
        println!("inference HTTP status {}", code.as_u16());
    }
    ensure!(code.is_success(), "inference HTTP status {}", code.as_u16());
    let mut bytes = Vec::new();
    if stream {
        let mut body = response.bytes_stream();
        while let Some(chunk) = body.next().await {
            let chunk = chunk.map_err(|_| anyhow!("inference stream failed"))?;
            ensure!(bytes.len() + chunk.len() <= MAX_BODY, "oversize stream");
            bytes.extend_from_slice(&chunk);
        }
    } else {
        bytes = response
            .bytes()
            .await
            .map_err(|_| anyhow!("inference body failed"))?
            .to_vec();
        ensure!(bytes.len() <= MAX_BODY, "oversize response");
    }
    let content = if stream {
        parse_sse(&bytes)?
    } else {
        let event: Value =
            serde_json::from_slice(&bytes).map_err(|_| anyhow!("invalid completion response"))?;
        ensure!(event["error"].is_null(), "completion error");
        event
            .pointer("/choices/0/message/content")
            .and_then(Value::as_str)
            .context("missing completion content")?
            .to_owned()
    };
    ensure!(content.trim() == expected, "incorrect answer");
    Ok(start.elapsed())
}

fn parse_sse(bytes: &[u8]) -> Result<String> {
    let text = std::str::from_utf8(bytes).map_err(|_| anyhow!("invalid stream encoding"))?;
    let mut content = String::new();
    let mut done = false;
    let mut finished = false;
    for line in text.lines().filter_map(|s| s.strip_prefix("data:")) {
        let line = line.trim();
        if line == "[DONE]" {
            done = true;
            continue;
        }
        let event: Value =
            serde_json::from_str(line).map_err(|_| anyhow!("invalid stream event"))?;
        ensure!(event["error"].is_null(), "upstream stream error");
        if let Some(delta) = event
            .pointer("/choices/0/delta/content")
            .and_then(Value::as_str)
        {
            content.push_str(delta);
        }
        finished |= event
            .pointer("/choices/0/finish_reason")
            .is_some_and(Value::is_string);
    }
    ensure!(done && finished, "incomplete stream");
    Ok(content)
}

fn print_counters(label: &str, c: Counters) {
    println!(
        "{label}: attempts={} completed={} failed={} unknown={} cost_micro={}",
        c.attempts, c.completed, c.failed, c.unknown, c.cost_micro
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "billable live inference; explicit opt-in only"]
async fn durable_live_supervisor() -> Result<()> {
    if std::env::var(OPT_IN).as_deref() != Ok("1") {
        return Ok(());
    }
    let key = std::env::var("UNUSED_MARKET_API_KEY")
        .map_err(|_| anyhow!("UNUSED_MARKET_API_KEY is required"))?;
    ensure!(!key.trim().is_empty(), "missing unused-market credential");
    let stress = std::env::var(STRESS).as_deref() == Ok("1");
    ensure!(worker_program().is_file(), "worker binary missing");

    let scratch = Scratch::new()?;
    let state = isolated_state(&scratch)?;
    let client = http()?;
    let mut supervisor = Supervisor::spawn(scratch.path(), &state, ephemeral_addr()?)?;

    let before = supervisor.wait_ready(&client).await?;
    let first_pid = worker_pid(&before)?;
    supervisor.verify_worker_group(first_pid)?;
    let start_counters = counters(&before)?;
    print_counters("startup ready", start_counters);
    println!("startup worker_pid={first_pid} process group verified");

    // ONE non-streaming request; it must complete exactly one durable attempt.
    let plain = chat_once(&client, supervisor.addr, &key, "6*7", "42", false).await?;
    println!("non-stream ok: answer correct in {}ms", plain.as_millis());
    let after_plain = wait_settled(&client, &mut supervisor).await?;
    let plain_counters = counters(&after_plain)?;
    ensure!(
        plain_counters.completed == start_counters.completed + 1,
        "non-stream request did not increment durable completed by one"
    );
    print_counters("after non-stream", plain_counters);

    // Replace the worker between the two requests.
    kill(supervisor.pid()?, Signal::SIGUSR2)?;
    let after_upgrade = wait_new_worker(&client, &mut supervisor, first_pid).await?;
    let second_pid = worker_pid(&after_upgrade)?;
    supervisor.verify_worker_group(second_pid)?;
    let upgrade_counters = counters(&after_upgrade)?;
    ensure!(
        upgrade_counters.attempts >= plain_counters.attempts
            && upgrade_counters.completed >= plain_counters.completed
            && upgrade_counters.cost_micro >= plain_counters.cost_micro,
        "ledger lost entries across worker replacement"
    );
    println!("worker replaced: worker_pid={second_pid} process group verified");
    print_counters("after upgrade", upgrade_counters);

    // ONE streaming request; verify the answer, the DONE frame and the ledger.
    let streamed = chat_once(&client, supervisor.addr, &key, "9*9", "81", true).await?;
    println!(
        "stream ok: answer correct and DONE in {}ms",
        streamed.as_millis()
    );
    let after_stream = wait_settled(&client, &mut supervisor).await?;
    let stream_counters = counters(&after_stream)?;
    ensure!(
        stream_counters.completed == plain_counters.completed + 1,
        "stream request did not increment durable completed by one"
    );
    print_counters("after stream", stream_counters);
    println!(
        "durable delta: attempts=+{} completed=+{} failed=+{} unknown=+{} cost_micro=+{}",
        stream_counters.attempts - start_counters.attempts,
        stream_counters.completed - start_counters.completed,
        stream_counters.failed - start_counters.failed,
        stream_counters.unknown - start_counters.unknown,
        stream_counters.cost_micro - start_counters.cost_micro
    );

    // Graceful TERM and restart on the same isolated state; the full ledger,
    // including unknown outcomes and observed cost, must survive unchanged.
    supervisor.shutdown().await?;
    println!("supervisor stopped cleanly");

    let mut restarted = Supervisor::spawn(scratch.path(), &state, ephemeral_addr()?)?;
    let recovered = restarted.wait_ready(&client).await?;
    let recovered_pid = worker_pid(&recovered)?;
    restarted.verify_worker_group(recovered_pid)?;
    let recovered_counters = counters(&recovered)?;
    ensure!(
        recovered_counters == stream_counters,
        "durable ledger did not survive restart"
    );
    println!("restart worker_pid={recovered_pid} process group verified");
    print_counters("restart recovered", recovered_counters);

    if stress {
        // Bounded concurrent burst on the restarted worker; every request must
        // answer correctly, with no automatic paid retries.
        let start = Instant::now();
        let mut pending = FuturesUnordered::new();
        for i in 0..8u32 {
            let (a, b) = (3 + i, 5 + 2 * i);
            let expected = (a + b).to_string();
            let client = client.clone();
            let addr = restarted.addr;
            let key = key.clone();
            pending.push(async move {
                chat_once(&client, addr, &key, &format!("{a}+{b}"), &expected, false).await
            });
        }
        let mut correct = 0usize;
        let mut failed = 0usize;
        let mut latencies = Vec::new();
        while let Some(result) = pending.next().await {
            match result {
                Ok(elapsed) => {
                    correct += 1;
                    latencies.push(elapsed);
                }
                Err(_) => failed += 1,
            }
        }
        ensure!(
            correct == 8 && failed == 0,
            "stress requests did not all succeed"
        );
        latencies.sort_unstable();
        let p50 = latencies
            .get(latencies.len() / 2)
            .map(|d| d.as_millis())
            .unwrap_or(0);
        let max = latencies.last().map(|d| d.as_millis()).unwrap_or(0);
        let settled = wait_settled(&client, &mut restarted).await?;
        let stress_counters = counters(&settled)?;
        ensure!(
            stress_counters.completed == recovered_counters.completed + 8,
            "stress completions missing from durable ledger"
        );
        println!(
            "stress: correct={correct}/8 failed={failed} wall={}ms p50={p50}ms max={max}ms",
            start.elapsed().as_millis()
        );
        println!(
            "stress durable delta: attempts=+{} completed=+{} failed=+{} unknown=+{} cost_micro=+{}",
            stress_counters.attempts - recovered_counters.attempts,
            stress_counters.completed - recovered_counters.completed,
            stress_counters.failed - recovered_counters.failed,
            stress_counters.unknown - recovered_counters.unknown,
            stress_counters.cost_micro - recovered_counters.cost_micro
        );
    }

    restarted.shutdown().await?;
    println!("durable live smoke succeeded");
    Ok(())
}
