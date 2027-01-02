mod generation;
mod proxy;

use anyhow::{Context, anyhow, bail};
use generation::{CommandSpec, Generation};
use nix::sys::signal::Signal;
use proxy::Proxy;
use std::{
    collections::HashMap,
    ffi::OsString,
    io,
    path::{Path, PathBuf},
    process::ExitStatus,
    sync::Arc,
    time::Duration,
};
use tokio::{
    net::{TcpListener, UnixStream},
    process::Child,
    signal::unix::{Signal as UnixSignal, SignalKind, signal},
    sync::{Notify, mpsc},
    task::JoinHandle,
    time::{Instant, MissedTickBehavior},
};
use tokio_util::sync::CancellationToken;

const MAX_GENERATIONS: usize = 2;
const BROKER_START_TIMEOUT: Duration = Duration::from_secs(5);
const READY_TIMEOUT: Duration = Duration::from_secs(45);
const PROBE_INTERVAL: Duration = Duration::from_millis(50);
const PROBE_TIMEOUT: Duration = Duration::from_millis(250);
const ROLLBACK_WINDOW: Duration = Duration::from_secs(2);
const TERMINATION_GRACE: Duration = Duration::from_secs(2);
const SHUTDOWN_GRACE: Duration = Duration::from_secs(29 * 60);
const INITIAL_BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(5);

/// Run the public proxy, private durable broker, and replaceable router workers.
pub async fn run(addr: &str, dir: PathBuf, no_local: bool, redact_pii: bool) -> anyhow::Result<()> {
    let program = std::env::current_exe().context("resolve installed executable")?;
    run_with_program(addr, dir, program, no_local, redact_pii).await
}

/// Run a supervisor with an explicit worker executable.
#[doc(hidden)]
pub async fn run_with_program(
    addr: &str,
    dir: PathBuf,
    program: PathBuf,
    no_local: bool,
    redact_pii: bool,
) -> anyhow::Result<()> {
    run_with_program_and_ready_timeout(addr, dir, program, no_local, redact_pii, READY_TIMEOUT)
        .await
}

/// Run a supervisor with an explicit worker executable and readiness timeout.
#[doc(hidden)]
pub async fn run_with_program_and_ready_timeout(
    addr: &str,
    dir: PathBuf,
    program: PathBuf,
    no_local: bool,
    redact_pii: bool,
    ready_timeout: Duration,
) -> anyhow::Result<()> {
    let signals = Signals::new()?;
    Supervisor::start(addr, dir, program, no_local, redact_pii, ready_timeout)
        .await?
        .event_loop(signals)
        .await
}

struct Signals {
    terminate: UnixSignal,
    upgrade: UnixSignal,
    reload: UnixSignal,
}

impl Signals {
    fn new() -> io::Result<Self> {
        Ok(Self {
            terminate: signal(SignalKind::terminate())?,
            upgrade: signal(SignalKind::user_defined2())?,
            reload: signal(SignalKind::hangup())?,
        })
    }
}

struct Starting {
    id: u64,
    deadline: Instant,
}

struct Worker {
    generation: Arc<Generation>,
    monitor: Option<JoinHandle<()>>,
    retire_at: Option<Instant>,
    force_at: Option<Instant>,
}

struct ExitEvent {
    id: u64,
    result: io::Result<ExitStatus>,
}

struct Supervisor {
    dir: PathBuf,
    program: PathBuf,
    args: Arc<[OsString]>,
    broker_socket: PathBuf,
    proxy: Proxy,
    workers: HashMap<u64, Worker>,
    current: Option<u64>,
    starting: Option<Starting>,
    retry_at: Option<Instant>,
    backoff: Duration,
    next_id: u64,
    changed: Arc<Notify>,
    events_tx: mpsc::Sender<ExitEvent>,
    events_rx: mpsc::Receiver<ExitEvent>,
    broker: Option<JoinHandle<anyhow::Result<()>>>,
    history: TaskGuard<()>,
    listener: Option<TcpListener>,
    server: Option<JoinHandle<io::Result<()>>>,
    ready_timeout: Duration,
    shutdown: CancellationToken,
    terminating: bool,
}

impl Supervisor {
    async fn start(
        addr: &str,
        dir: PathBuf,
        program: PathBuf,
        no_local: bool,
        redact_pii: bool,
        ready_timeout: Duration,
    ) -> anyhow::Result<Self> {
        prepare_private_dir(&dir)?;
        let listener = TcpListener::bind(addr)
            .await
            .with_context(|| format!("bind public listener on {addr}"))?;
        let broker_socket = dir.join("broker.sock");
        let mut broker = TaskGuard(Some(tokio::spawn(crate::durable::serve(
            broker_socket.clone(),
            dir.clone(),
        ))));
        if let Err(error) = wait_for_broker(&broker_socket, &mut broker.0).await {
            stop_task(broker.0.take()).await;
            return Err(error);
        }

        let mut args = vec![OsString::from("--serve")];
        if no_local {
            args.push(OsString::from("--no-local"));
        }
        if redact_pii {
            args.push(OsString::from("--redact-pii"));
        }
        let (events_tx, events_rx) = mpsc::channel(MAX_GENERATIONS);
        let shutdown = CancellationToken::new();
        let history_dir = dir.clone();
        let history = TaskGuard(Some(tokio::spawn(async move {
            if crate::observation::serve(history_dir).await.is_err() {
                crate::elog!("billion-token-router: diagnostic history unavailable");
            }
        })));
        let mut supervisor = Self {
            history,
            dir,
            program,
            args: args.into(),
            broker_socket,
            proxy: Proxy::new(),
            workers: HashMap::with_capacity(MAX_GENERATIONS),
            current: None,
            starting: None,
            retry_at: None,
            backoff: INITIAL_BACKOFF,
            next_id: 1,
            changed: Arc::new(Notify::new()),
            events_tx,
            events_rx,
            broker: broker.0.take(),
            listener: Some(listener),
            server: None,
            ready_timeout,
            shutdown,
            terminating: false,
        };
        let id = supervisor.spawn_worker()?;
        supervisor.starting = Some(Starting {
            id,
            deadline: Instant::now() + ready_timeout,
        });
        Ok(supervisor)
    }

    fn start_server(&mut self, listener: TcpListener) {
        let router = self.proxy.router();
        let shutdown = self.shutdown.clone();
        self.server = Some(tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async move { shutdown.cancelled().await })
                .await
        }));
    }

    fn spawn_worker(&mut self) -> anyhow::Result<u64> {
        if self.workers.len() >= MAX_GENERATIONS {
            bail!("worker generation limit reached");
        }
        let id = self.next_id;
        self.next_id = self
            .next_id
            .checked_add(1)
            .ok_or_else(|| anyhow!("worker generation id exhausted"))?;
        let socket = self.dir.join(format!("generation-{id}.sock"));
        let spec = CommandSpec {
            program: self.program.clone(),
            args: Arc::clone(&self.args),
            broker_socket: self.broker_socket.clone(),
        };
        let (generation, child) = Generation::spawn(id, socket, &spec, Arc::clone(&self.changed))?;
        let monitor = tokio::spawn(monitor_child(id, child, self.events_tx.clone()));
        self.workers.insert(
            id,
            Worker {
                generation,
                monitor: Some(monitor),
                retire_at: None,
                force_at: None,
            },
        );
        Ok(id)
    }

    fn upgrade(&mut self) {
        if self.terminating
            || self.starting.is_some()
            || self.retry_at.is_some()
            || self.workers.len() >= MAX_GENERATIONS
        {
            return;
        }
        match self.spawn_worker() {
            Ok(id) => {
                self.starting = Some(Starting {
                    id,
                    deadline: Instant::now() + self.ready_timeout,
                });
            }
            Err(error) => crate::elog!("billion-token-router: upgrade spawn failed: {error:#}"),
        }
    }

    fn reload(&self) {
        for worker in self.workers.values() {
            if !worker.generation.is_exited()
                && let Err(error) = worker.generation.signal(Signal::SIGHUP)
            {
                crate::elog!(
                    "billion-token-router: reload generation {} failed: {error}",
                    worker.generation.id()
                );
            }
        }
    }

    async fn maintenance(&mut self) {
        self.probe_ready().await;
        self.reap_retired();
        self.retry_if_due();
    }

    async fn probe_ready(&mut self) {
        let Some(starting) = &self.starting else {
            return;
        };
        let id = starting.id;
        let deadline = starting.deadline;
        let Some(worker) = self.workers.get(&id) else {
            self.starting = None;
            return;
        };
        if worker.generation.is_exited() {
            return;
        }
        let socket = worker.generation.socket().to_path_buf();
        let result = tokio::time::timeout(PROBE_TIMEOUT, proxy::ready(&socket)).await;
        if matches!(result, Ok(Ok(true))) {
            self.activate(id);
        } else if Instant::now() >= deadline {
            self.fail_starting(id);
        }
    }

    fn activate(&mut self, id: u64) {
        let Some(worker) = self.workers.get(&id) else {
            self.starting = None;
            return;
        };
        if worker.generation.is_exited() || worker.generation.is_failed() {
            return;
        }
        let generation = Arc::clone(&worker.generation);
        generation.mark_ready();
        let previous = self.proxy.swap(generation);
        if self.server.is_none()
            && let Some(listener) = self.listener.take()
        {
            self.start_server(listener);
        }
        self.current = Some(id);
        self.starting = None;
        self.retry_at = None;
        self.backoff = INITIAL_BACKOFF;
        crate::elog!("billion-token-router: ready generation {id}");
        if let Some(previous) = previous {
            let previous_id = previous.id();
            crate::elog!("billion-token-router: swap generation {previous_id} -> {id}");
            crate::elog!("billion-token-router: drain generation {previous_id}");
            if let Some(worker) = self.workers.get_mut(&previous_id) {
                worker.retire_at = Some(Instant::now() + ROLLBACK_WINDOW);
            }
        }
    }

    fn fail_starting(&mut self, id: u64) {
        self.starting = None;
        let Some(worker) = self.workers.get_mut(&id) else {
            return;
        };
        worker.generation.mark_failed();
        if let Err(error) = worker.generation.stop_now() {
            crate::elog!("billion-token-router: stop failed candidate: {error}");
        }
        worker.force_at = Some(Instant::now() + TERMINATION_GRACE);
        if self.current.is_none() {
            self.schedule_retry();
        }
    }

    fn reap_retired(&mut self) {
        let now = Instant::now();
        let ids: Vec<u64> = self.workers.keys().copied().collect();
        for id in ids {
            let Some(worker) = self.workers.get_mut(&id) else {
                continue;
            };
            if worker.force_at.is_some_and(|deadline| deadline <= now) {
                worker.force_at = None;
                if let Err(error) = worker.generation.force_stop() {
                    crate::elog!("billion-token-router: kill generation {id} failed: {error}");
                }
            } else if worker.retire_at.is_some_and(|deadline| deadline <= now) {
                worker.retire_at = None;
                match worker.generation.stop_if_drained() {
                    Ok(true) => worker.force_at = Some(now + TERMINATION_GRACE),
                    Ok(false) if worker.generation.is_draining() => {
                        worker.retire_at = Some(now + PROBE_INTERVAL);
                    }
                    Ok(false) => {}
                    Err(error) => {
                        crate::elog!("billion-token-router: drain generation {id} failed: {error}")
                    }
                }
            }
        }
    }

    fn retry_if_due(&mut self) {
        if self.terminating || self.starting.is_some() || self.current.is_some() {
            return;
        }
        if !self
            .retry_at
            .is_some_and(|deadline| deadline <= Instant::now())
        {
            return;
        }
        self.retry_at = None;
        if self.workers.len() >= MAX_GENERATIONS {
            self.schedule_retry();
            return;
        }
        match self.spawn_worker() {
            Ok(id) => {
                self.starting = Some(Starting {
                    id,
                    deadline: Instant::now() + self.ready_timeout,
                });
            }
            Err(error) => {
                crate::elog!("billion-token-router: respawn failed: {error:#}");
                self.schedule_retry();
            }
        }
    }

    fn schedule_retry(&mut self) {
        if self.terminating || self.current.is_some() || self.starting.is_some() {
            return;
        }
        if self.retry_at.is_none() {
            self.retry_at = Some(Instant::now() + self.backoff);
            self.backoff = (self.backoff * 2).min(MAX_BACKOFF);
        }
    }

    async fn on_exit(&mut self, event: ExitEvent) {
        let id = event.id;
        let Some(mut worker) = self.workers.remove(&id) else {
            return;
        };
        worker.generation.mark_exited();
        if let Some(monitor) = worker.monitor.take()
            && let Err(error) = monitor.await
        {
            crate::elog!("billion-token-router: worker monitor {id} failed: {error}");
        }
        match event.result {
            Ok(status) if status.success() => {}
            Ok(status) => {
                crate::elog!("billion-token-router: worker generation {id} exited with {status}")
            }
            Err(error) => {
                crate::elog!("billion-token-router: wait for worker {id} failed: {error}")
            }
        }
        if self
            .starting
            .as_ref()
            .is_some_and(|starting| starting.id == id)
        {
            self.starting = None;
        }
        if self.current == Some(id) {
            self.current = None;
            self.proxy.clear_if_current(id);
        }
        if !self.terminating {
            self.recover(id);
        }
    }

    fn recover(&mut self, exited: u64) {
        if self.current.is_none() && self.starting.is_none() {
            let candidates: Vec<Arc<Generation>> = self
                .workers
                .values()
                .filter(|worker| worker.generation.id() != exited)
                .map(|worker| Arc::clone(&worker.generation))
                .collect();
            for generation in candidates {
                if self.proxy.rollback(&generation) {
                    let id = generation.id();
                    crate::elog!("billion-token-router: rollback generation {exited} -> {id}");
                    self.current = Some(id);
                    self.retry_at = None;
                    if let Some(worker) = self.workers.get_mut(&generation.id()) {
                        worker.retire_at = None;
                        worker.force_at = None;
                    }
                    return;
                }
            }
            self.schedule_retry();
        }
    }

    async fn event_loop(mut self, mut signals: Signals) -> anyhow::Result<()> {
        let mut ticker = tokio::time::interval(PROBE_INTERVAL);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let outcome = loop {
            tokio::select! {
                biased;
                result = wait_for_task(&mut self.broker) => {
                    self.broker.take();
                    break Err(broker_error(result));
                }
                result = wait_for_server(&mut self.server) => {
                    self.server.take();
                    break Err(server_error(result));
                }
                Some(event) = self.events_rx.recv() => self.on_exit(event).await,
                Some(()) = signals.terminate.recv() => break Ok(()),
                Some(()) = signals.upgrade.recv() => self.upgrade(),
                Some(()) = signals.reload.recv() => self.reload(),
                _ = ticker.tick() => self.maintenance().await,
            }
        };
        let graceful = outcome.is_ok();
        let cleanup = self.terminate(graceful).await;
        outcome.and(cleanup)
    }

    async fn terminate(&mut self, graceful: bool) -> anyhow::Result<()> {
        self.terminating = true;
        self.starting = None;
        self.retry_at = None;
        self.current = None;
        let generations: Vec<Arc<Generation>> = self
            .workers
            .values()
            .map(|worker| Arc::clone(&worker.generation))
            .collect();
        self.proxy.drain_all(&generations);
        for generation in &generations {
            crate::elog!("billion-token-router: drain generation {}", generation.id());
        }
        self.shutdown.cancel();
        if graceful {
            self.signal_drained();
        } else {
            self.force_all();
        }
        let deadline = Instant::now()
            + if graceful {
                SHUTDOWN_GRACE
            } else {
                TERMINATION_GRACE
            };
        let mut server_done = self.server.is_none();
        while !self.workers.is_empty() || !server_done {
            if Instant::now() >= deadline {
                self.force_all();
                stop_task(self.server.take()).await;
                break;
            }
            tokio::select! {
                biased;
                result = wait_for_server(&mut self.server), if !server_done => {
                    self.server.take();
                    server_done = true;
                    match result {
                        Ok(Ok(())) => {}
                        Ok(Err(error)) => crate::elog!("billion-token-router: public server failed: {error}"),
                        Err(error) => crate::elog!("billion-token-router: public server task failed: {error}"),
                    }
                }
                Some(event) = self.events_rx.recv() => self.on_exit(event).await,
                _ = self.changed.notified() => self.signal_drained(),
                _ = tokio::time::sleep(PROBE_INTERVAL) => self.signal_drained(),
            }
        }
        self.force_all();
        self.reap_killed().await;
        stop_task(self.server.take()).await;
        stop_task(self.broker.take()).await;
        stop_task(self.history.0.take()).await;
        Ok(())
    }

    fn signal_drained(&mut self) {
        let now = Instant::now();
        for (id, worker) in &mut self.workers {
            match worker.generation.stop_if_drained() {
                Ok(true) => worker.force_at = Some(now + TERMINATION_GRACE),
                Ok(false) => {}
                Err(error) => {
                    crate::elog!("billion-token-router: stop generation {id} failed: {error}")
                }
            }
        }
    }

    fn force_all(&mut self) {
        for (id, worker) in &mut self.workers {
            if let Err(error) = worker.generation.force_stop() {
                crate::elog!("billion-token-router: kill generation {id} failed: {error}");
            }
        }
    }

    async fn reap_killed(&mut self) {
        while !self.workers.is_empty() {
            match self.events_rx.recv().await {
                Some(event) => self.on_exit(event).await,
                None => break,
            }
        }
    }
}

impl Drop for Supervisor {
    fn drop(&mut self) {
        self.shutdown.cancel();
        for worker in self.workers.values() {
            let _ = worker.generation.force_stop();
        }
        if let Some(server) = &self.server {
            server.abort();
        }
        if let Some(broker) = &self.broker {
            broker.abort();
        }
    }
}

async fn monitor_child(id: u64, mut child: Child, events: mpsc::Sender<ExitEvent>) {
    let result = child.wait().await;
    let _ = events.send(ExitEvent { id, result }).await;
}

fn prepare_private_dir(path: &Path) -> anyhow::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::create_dir_all(path)
        .with_context(|| format!("create supervisor directory {}", path.display()))?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
        .with_context(|| format!("secure supervisor directory {}", path.display()))?;
    Ok(())
}

async fn wait_for_broker(
    path: &Path,
    broker: &mut Option<JoinHandle<anyhow::Result<()>>>,
) -> anyhow::Result<()> {
    let ready = async {
        loop {
            match UnixStream::connect(path).await {
                Ok(stream) => {
                    drop(stream);
                    break Ok(());
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) if error.kind() == io::ErrorKind::ConnectionRefused => {}
                Err(error) => break Err(error),
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::select! {
        biased;
        result = wait_for_task(broker) => {
            broker.take();
            Err(broker_error(result))
        },
        result = tokio::time::timeout(BROKER_START_TIMEOUT, ready) => {
            result.context("timed out starting durable broker")?
                .context("probe durable broker")?;
            Ok(())
        }
    }
}

async fn wait_for_task<T>(task: &mut Option<JoinHandle<T>>) -> Result<T, tokio::task::JoinError> {
    match task {
        Some(task) => task.await,
        None => std::future::pending().await,
    }
}

async fn wait_for_server(
    task: &mut Option<JoinHandle<io::Result<()>>>,
) -> Result<io::Result<()>, tokio::task::JoinError> {
    wait_for_task(task).await
}

fn broker_error(result: Result<anyhow::Result<()>, tokio::task::JoinError>) -> anyhow::Error {
    match result {
        Ok(Ok(())) => anyhow!("durable broker stopped unexpectedly"),
        Ok(Err(error)) => error.context("durable broker failed"),
        Err(error) => anyhow!("durable broker task failed: {error}"),
    }
}

fn server_error(result: Result<io::Result<()>, tokio::task::JoinError>) -> anyhow::Error {
    match result {
        Ok(Ok(())) => anyhow!("public server stopped unexpectedly"),
        Ok(Err(error)) => anyhow!(error).context("public server failed"),
        Err(error) => anyhow!("public server task failed: {error}"),
    }
}

async fn stop_task<T>(task: Option<JoinHandle<T>>) {
    if let Some(task) = task {
        if task.is_finished() {
            return;
        }
        task.abort();
        let _ = task.await;
    }
}

struct TaskGuard<T>(Option<JoinHandle<T>>);

impl<T> Drop for TaskGuard<T> {
    fn drop(&mut self) {
        if let Some(task) = &self.0 {
            task.abort();
        }
    }
}
