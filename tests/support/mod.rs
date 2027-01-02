#![allow(dead_code)]

use anyhow::{Context, Result, bail, ensure};
use nix::{
    errno::Errno,
    sys::signal::{Signal, kill},
    unistd::Pid,
};
use std::{
    collections::HashMap,
    fs,
    path::{Path, PathBuf},
    process::Stdio,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    process::{Child, Command},
    time::{sleep, timeout},
};

static NEXT_ID: AtomicU64 = AtomicU64::new(0);
const WAIT: Duration = Duration::from_secs(15);

pub struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Result<Self> {
        let nonce = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let sequence = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        // Keep Unix socket paths below SUN_LEN even when the scratch TMPDIR is long.
        let path = Path::new("/tmp").join(format!(
            "btr-supervisor-{label}-{}-{nonce}-{sequence}",
            std::process::id()
        ));
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(&path)?;
        Ok(Self { path })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

pub struct Fixture {
    pub dir: TempDir,
    pub addr: std::net::SocketAddr,
    pub control: PathBuf,
    pub log: PathBuf,
    child: Child,
    clean_shutdown: bool,
}

impl Fixture {
    pub fn start(label: &str) -> Result<Self> {
        Self::start_inner(label, false)
    }

    pub fn start_delayed(label: &str) -> Result<Self> {
        Self::start_inner(label, true)
    }

    fn start_inner(label: &str, delay_initial_ready: bool) -> Result<Self> {
        let dir = TempDir::new(label)?;
        let control = dir.path().join("control");
        let log = dir.path().join("worker.log");
        let worker = dir.path().join("worker");
        fs::create_dir(&control)?;
        if delay_initial_ready {
            fs::write(control.join("hold-ready-1"), b"hold")?;
        }
        compile_worker(&worker)?;
        let reservation = std::net::TcpListener::bind("127.0.0.1:0")?;
        let addr = reservation.local_addr()?;
        drop(reservation);
        let state = dir.path().join("state");
        let stdout = fs::File::create(dir.path().join("supervisor.stdout"))?;
        let stderr = fs::File::create(dir.path().join("supervisor.stderr"))?;
        let mut command = Command::new(std::env::current_exe()?);
        command
            .args([
                "--exact",
                "supervisor_process_entry",
                "--ignored",
                "--nocapture",
            ])
            .env("BTR_TEST_SUPERVISOR_ADDR", addr.to_string())
            .env("BTR_TEST_SUPERVISOR_DIR", &state)
            .env("BTR_TEST_WORKER_PROGRAM", &worker)
            .env("BTR_TEST_CONTROL", &control)
            .env("BTR_TEST_WORKER_LOG", &log)
            .current_dir(dir.path())
            .stdin(Stdio::null())
            .stdout(stdout)
            .stderr(stderr)
            .kill_on_drop(true);
        let child = command
            .spawn()
            .context("spawning supervisor test process")?;
        Ok(Self {
            dir,
            addr,
            control,
            log,
            child,
            clean_shutdown: false,
        })
    }

    pub fn pid(&self) -> Result<Pid> {
        let pid = self
            .child
            .id()
            .context("supervisor exited before its pid was read")?;
        Ok(Pid::from_raw(i32::try_from(pid)?))
    }

    pub fn signal(&self, signal: Signal) -> Result<()> {
        kill(self.pid()?, signal)?;
        Ok(())
    }

    pub fn generation_pid(&self, generation: u64) -> Result<Pid> {
        let started = fs::read_to_string(
            self.control
                .join(format!("generation-{generation}.started")),
        )?;
        Ok(Pid::from_raw(started.trim().parse()?))
    }

    pub fn fail_generation(&self, generation: u64) -> Result<()> {
        fs::write(self.control.join(format!("fail-{generation}")), b"exit")?;
        Ok(())
    }

    pub fn release(&self, token: &str) -> Result<()> {
        fs::write(self.control.join(format!("release-{token}")), b"release")?;
        Ok(())
    }

    pub fn expect_cancellation(&self, token: &str) -> Result<()> {
        fs::write(
            self.control.join(format!("expect-cancel-{token}")),
            b"cancel",
        )?;
        Ok(())
    }

    pub fn events(&self) -> String {
        fs::read_to_string(&self.log).unwrap_or_default()
    }

    pub fn event_count(&self, event: &str) -> usize {
        self.events().lines().filter(|line| *line == event).count()
    }

    pub fn supervisor_stderr(&self) -> String {
        fs::read_to_string(self.dir.path().join("supervisor.stderr")).unwrap_or_default()
    }

    pub async fn wait_log(&self, message: &str) -> Result<()> {
        wait_until("supervisor lifecycle log", || async {
            self.supervisor_stderr().contains(message).then_some(())
        })
        .await
        .with_context(|| {
            format!(
                "missing log {message:?}; stderr:\n{}",
                log_tail(&self.supervisor_stderr(), 8)
            )
        })
    }

    pub async fn wait_generation(&self, generation: u64) -> Result<Pid> {
        wait_until("worker generation startup", || async {
            self.generation_pid(generation).ok()
        })
        .await
    }

    pub async fn wait_event(&self, event: &str) -> Result<()> {
        wait_until("worker event", || async {
            self.events()
                .lines()
                .any(|line| line == event)
                .then_some(())
        })
        .await
        .with_context(|| format!("missing {event:?}; log:\n{}", log_tail(&self.events(), 8)))
    }

    pub async fn wait_pid_gone(&self, pid: Pid) -> Result<()> {
        wait_until("worker exit", || async { pid_gone(pid).then_some(()) }).await
    }

    pub fn try_wait(&mut self) -> Result<Option<std::process::ExitStatus>> {
        let status = self.child.try_wait()?;
        if status.as_ref().is_some_and(|status| status.success()) {
            self.clean_shutdown = true;
        }
        Ok(status)
    }

    pub async fn wait(&mut self) -> Result<std::process::ExitStatus> {
        let status = timeout(WAIT, self.child.wait())
            .await
            .context("supervisor shutdown timed out")??;
        self.clean_shutdown = status.success();
        Ok(status)
    }

    pub async fn shutdown(&mut self) -> Result<std::process::ExitStatus> {
        self.signal(Signal::SIGTERM)?;
        self.wait().await
    }

    fn owns_worker(&self, pid: Pid) -> bool {
        #[cfg(target_os = "linux")]
        {
            fs::read_link(format!("/proc/{pid}/exe"))
                .is_ok_and(|exe| exe == self.dir.path().join("worker"))
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = pid;
            true
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if self.clean_shutdown {
            return;
        }
        let _ = self.child.start_kill();
        if let Ok(entries) = fs::read_dir(&self.control) {
            for entry in entries.flatten() {
                let name = entry.file_name();
                let name = name.to_string_lossy();
                if name.starts_with("generation-")
                    && name.ends_with(".started")
                    && let Ok(text) = fs::read_to_string(entry.path())
                    && let Ok(pid) = text.trim().parse::<i32>()
                    && self.owns_worker(Pid::from_raw(pid))
                {
                    let _ = kill(Pid::from_raw(pid), Signal::SIGKILL);
                }
            }
        }
    }
}

fn compile_worker(output: &Path) -> Result<()> {
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/support/supervisor_worker.rs");
    let result = std::process::Command::new("rustc")
        .arg("--edition=2024")
        .arg("-D")
        .arg("warnings")
        .arg(&source)
        .arg("-o")
        .arg(output)
        .output()
        .context("running rustc for supervisor worker")?;
    let stderr = String::from_utf8_lossy(&result.stderr);
    ensure!(
        result.status.success(),
        "worker compilation failed:\n{}",
        log_tail(&stderr, 8)
    );
    Ok(())
}

fn pid_gone(pid: Pid) -> bool {
    matches!(kill(pid, None), Err(Errno::ESRCH))
}

fn log_tail(log: &str, limit: usize) -> String {
    let lines: Vec<&str> = log.lines().collect();
    lines[lines.len().saturating_sub(limit)..].join("\n")
}

async fn wait_until<T>(what: &str, mut check: impl AsyncFnMut() -> Option<T>) -> Result<T> {
    timeout(WAIT, async {
        loop {
            if let Some(value) = check().await {
                return value;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .with_context(|| format!("timed out waiting for {what}"))
}

pub async fn wait_for_generation(
    fixture: &Fixture,
    generation: u64,
    label: &str,
) -> Result<String> {
    fixture.wait_generation(generation).await?;
    wait_until("request generation switch", || async {
        let sequence = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let token = format!("{label}-{generation}-{sequence}");
        let response = once(fixture.addr, &token).await.ok()?;
        let body = response.body().await.ok()?;
        let text = String::from_utf8(body).ok()?;
        text.starts_with(&format!("{generation}:")).then_some(text)
    })
    .await
    .with_context(|| {
        format!(
            "generation {generation} did not serve requests; log:\n{}\nstderr:\n{}",
            log_tail(&fixture.events(), 4),
            log_tail(&fixture.supervisor_stderr(), 4)
        )
    })
}

pub async fn once(addr: std::net::SocketAddr, token: &str) -> Result<Response> {
    request(addr, &format!("/once/{token}")).await
}

pub async fn open_stream(addr: std::net::SocketAddr, token: &str) -> Result<(Response, String)> {
    let mut response = request(addr, &format!("/stream/{token}")).await?;
    ensure!(response.status == 200, "stream status {}", response.status);
    let first = response
        .chunk()
        .await?
        .context("missing first stream chunk")?;
    Ok((response, String::from_utf8(first)?))
}

async fn request(addr: std::net::SocketAddr, path: &str) -> Result<Response> {
    let mut stream = timeout(Duration::from_secs(2), TcpStream::connect(addr)).await??;
    stream
        .write_all(
            format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await?;
    Response::head(stream).await
}

pub struct Response {
    pub status: u16,
    headers: HashMap<String, String>,
    reader: BufReader<TcpStream>,
}

impl Response {
    async fn head(stream: TcpStream) -> Result<Self> {
        let mut reader = BufReader::new(stream);
        let mut status_line = String::new();
        reader.read_line(&mut status_line).await?;
        let status = status_line
            .split_whitespace()
            .nth(1)
            .context("missing HTTP status")?
            .parse()?;
        let mut headers = HashMap::new();
        for _ in 0..100 {
            let mut line = String::new();
            reader.read_line(&mut line).await?;
            if line == "\r\n" || line == "\n" || line.is_empty() {
                return Ok(Self {
                    status,
                    headers,
                    reader,
                });
            }
            if let Some((name, value)) = line.split_once(':') {
                headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
            }
        }
        bail!("too many HTTP response headers")
    }

    pub async fn chunk(&mut self) -> Result<Option<Vec<u8>>> {
        let mut size_line = String::new();
        self.reader.read_line(&mut size_line).await?;
        ensure!(!size_line.is_empty(), "unexpected EOF before chunk size");
        let size = usize::from_str_radix(size_line.trim().split(';').next().unwrap_or(""), 16)?;
        if size == 0 {
            loop {
                let mut trailer = String::new();
                self.reader.read_line(&mut trailer).await?;
                if trailer == "\r\n" || trailer == "\n" || trailer.is_empty() {
                    break;
                }
            }
            return Ok(None);
        }
        let mut data = vec![0; size];
        self.reader.read_exact(&mut data).await?;
        let mut crlf = [0; 2];
        self.reader.read_exact(&mut crlf).await?;
        ensure!(&crlf == b"\r\n", "invalid chunk terminator");
        Ok(Some(data))
    }

    pub async fn body(mut self) -> Result<Vec<u8>> {
        if self
            .headers
            .get("transfer-encoding")
            .is_some_and(|value| value.eq_ignore_ascii_case("chunked"))
        {
            let mut body = Vec::new();
            while let Some(chunk) = self.chunk().await? {
                body.extend_from_slice(&chunk);
            }
            return Ok(body);
        }
        if let Some(length) = self.headers.get("content-length") {
            let mut body = vec![0; length.parse()?];
            self.reader.read_exact(&mut body).await?;
            return Ok(body);
        }
        let mut body = Vec::new();
        self.reader.read_to_end(&mut body).await?;
        Ok(body)
    }
}
