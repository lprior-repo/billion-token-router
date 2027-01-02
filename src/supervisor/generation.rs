use nix::{sys::signal::Signal, unistd::Pid};
use parking_lot::Mutex;
use std::{
    ffi::OsString,
    io,
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
};
use tokio::{process::Child, sync::Notify};

pub(crate) struct CommandSpec {
    pub program: PathBuf,
    pub args: Arc<[OsString]>,
    pub broker_socket: PathBuf,
}

#[derive(Debug, Default)]
struct Life {
    active: usize,
    ready: bool,
    draining: bool,
    failed: bool,
    exited: bool,
    stop_signalled: bool,
}

pub(crate) struct Generation {
    id: u64,
    pid: Pid,
    socket: PathBuf,
    life: Mutex<Life>,
    changed: Arc<Notify>,
}

pub(crate) struct GenerationGuard {
    generation: Arc<Generation>,
}

impl Generation {
    pub fn spawn(
        id: u64,
        socket: PathBuf,
        spec: &CommandSpec,
        changed: Arc<Notify>,
    ) -> io::Result<(Arc<Self>, Child)> {
        match std::fs::remove_file(&socket) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let mut command = tokio::process::Command::new(&spec.program);
        command
            .args(spec.args.iter())
            .env("BTR_WORKER_SOCKET", &socket)
            .env("BTR_BROKER_SOCKET", &spec.broker_socket)
            .stdin(Stdio::null())
            .kill_on_drop(true);
        let child = command.spawn()?;
        let pid = child
            .id()
            .ok_or_else(|| io::Error::other("worker exited before its pid was recorded"))
            .and_then(|id| {
                i32::try_from(id)
                    .map(Pid::from_raw)
                    .map_err(|_| io::Error::other("worker pid exceeds the platform range"))
            })?;
        let generation = Arc::new(Self {
            id,
            pid,
            socket,
            life: Mutex::new(Life::default()),
            changed,
        });
        Ok((generation, child))
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn socket(&self) -> &Path {
        &self.socket
    }

    pub fn enter(self: &Arc<Self>) -> Option<GenerationGuard> {
        let mut life = self.life.lock();
        if !life.ready || life.draining || life.failed || life.exited {
            return None;
        }
        life.active = life.active.checked_add(1)?;
        drop(life);
        Some(GenerationGuard {
            generation: Arc::clone(self),
        })
    }

    pub fn mark_ready(&self) {
        self.life.lock().ready = true;
        self.changed.notify_one();
    }

    pub fn mark_failed(&self) {
        let mut life = self.life.lock();
        life.failed = true;
        life.draining = true;
        drop(life);
        self.changed.notify_one();
    }

    pub fn begin_drain(&self) {
        self.life.lock().draining = true;
        self.changed.notify_one();
    }

    pub fn reactivate(&self) -> bool {
        let mut life = self.life.lock();
        let can_resume = life.ready && !life.failed && !life.exited && !life.stop_signalled;
        if can_resume {
            life.draining = false;
            drop(life);
            self.changed.notify_one();
        }
        can_resume
    }

    pub fn mark_exited(&self) {
        let mut life = self.life.lock();
        life.exited = true;
        life.draining = true;
        drop(life);
        self.changed.notify_one();
    }

    pub fn is_exited(&self) -> bool {
        self.life.lock().exited
    }

    pub fn is_failed(&self) -> bool {
        self.life.lock().failed
    }

    pub fn is_draining(&self) -> bool {
        self.life.lock().draining
    }

    #[cfg(test)]
    pub fn active(&self) -> usize {
        self.life.lock().active
    }

    pub fn stop_if_drained(&self) -> io::Result<bool> {
        let should_stop = {
            let mut life = self.life.lock();
            if !life.draining || life.active != 0 || life.exited || life.stop_signalled {
                false
            } else {
                life.stop_signalled = true;
                true
            }
        };
        if should_stop {
            self.signal(Signal::SIGTERM)?;
        }
        Ok(should_stop)
    }

    pub fn stop_now(&self) -> io::Result<bool> {
        let should_stop = {
            let mut life = self.life.lock();
            life.draining = true;
            if life.exited || life.stop_signalled {
                false
            } else {
                life.stop_signalled = true;
                true
            }
        };
        if should_stop {
            self.signal(Signal::SIGTERM)?;
        }
        Ok(should_stop)
    }

    pub fn force_stop(&self) -> io::Result<bool> {
        let should_stop = {
            let mut life = self.life.lock();
            life.draining = true;
            if life.exited {
                false
            } else {
                life.stop_signalled = true;
                true
            }
        };
        if should_stop {
            self.signal(Signal::SIGKILL)?;
        }
        Ok(should_stop)
    }

    pub fn signal(&self, signal: Signal) -> io::Result<()> {
        nix::sys::signal::kill(self.pid, signal)
            .map_err(|error| io::Error::other(error.to_string()))
    }

    fn release(&self) {
        let mut life = self.life.lock();
        life.active = life.active.saturating_sub(1);
        drop(life);
        self.changed.notify_one();
    }
}

impl Drop for Generation {
    fn drop(&mut self) {
        match std::fs::remove_file(&self.socket) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(_) => {}
        }
    }
}

impl Drop for GenerationGuard {
    fn drop(&mut self) {
        self.generation.release();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn generation() -> Arc<Generation> {
        Arc::new(Generation {
            id: 1,
            pid: Pid::from_raw(1),
            socket: PathBuf::new(),
            life: Mutex::new(Life {
                ready: true,
                ..Life::default()
            }),
            changed: Arc::new(Notify::new()),
        })
    }

    #[test]
    fn draining_generation_rejects_new_streams_but_keeps_existing_guard() {
        let generation = generation();
        let guard = generation.enter().ok_or("admission failed").unwrap();
        generation.begin_drain();
        assert!(generation.enter().is_none());
        assert_eq!(generation.active(), 1);
        drop(guard);
        assert_eq!(generation.active(), 0);
    }

    #[test]
    fn only_a_running_readied_generation_can_be_reactivated() {
        let generation = generation();
        generation.begin_drain();
        assert!(generation.reactivate());
        generation.mark_failed();
        assert!(!generation.reactivate());
    }
}
