use futures_util::future::BoxFuture;
use ractor::{Actor, ActorCell, ActorProcessingErr, ActorRef, SupervisionEvent};
use std::{convert::Infallible, future::Future, sync::Arc, time::Duration};

const INITIAL_RESTART_DELAY: Duration = Duration::from_millis(50);
const MAX_RESTART_DELAY: Duration = Duration::from_secs(5);

type Factory = Arc<parking_lot::Mutex<Box<dyn FnMut() -> BoxFuture<'static, ()> + Send>>>;

struct ChildArgs {
    factory: Factory,
}

struct Subsystem;

impl Actor for Subsystem {
    type Msg = ();
    type State = ChildArgs;
    type Arguments = ChildArgs;

    async fn pre_start(
        &self,
        _myself: ActorRef<Self::Msg>,
        args: Self::Arguments,
    ) -> Result<Self::State, ActorProcessingErr> {
        Ok(args)
    }

    async fn handle(
        &self,
        myself: ActorRef<Self::Msg>,
        _message: Self::Msg,
        state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        let future = {
            let mut factory = state.factory.lock();
            (*factory)()
        };
        future.await;
        myself.stop(None);
        Ok(())
    }
}

struct Supervisor;

struct SupervisorArgs {
    name: &'static str,
    factory: Factory,
}

struct SupervisorState {
    name: &'static str,
    factory: Factory,
    child: Option<ActorRef<()>>,
    restart_delay: Duration,
}

impl SupervisorState {
    fn owns(&self, actor: &ActorCell) -> bool {
        self.child
            .as_ref()
            .is_some_and(|child| child.get_id() == actor.get_id())
    }
}

async fn spawn_child(
    myself: ActorRef<Infallible>,
    state: &mut SupervisorState,
) -> Result<(), ActorProcessingErr> {
    let args = ChildArgs {
        factory: Arc::clone(&state.factory),
    };
    let (child, _handle) = Actor::spawn_linked(None, Subsystem, args, myself.get_cell()).await?;
    child.cast(())?;
    state.child = Some(child);
    Ok(())
}

fn next_restart_delay(current: Duration) -> Duration {
    current.saturating_mul(2).min(MAX_RESTART_DELAY)
}

impl Actor for Supervisor {
    type Msg = Infallible;
    type State = SupervisorState;
    type Arguments = SupervisorArgs;

    async fn pre_start(
        &self,
        myself: ActorRef<Self::Msg>,
        args: Self::Arguments,
    ) -> Result<Self::State, ActorProcessingErr> {
        let mut state = SupervisorState {
            name: args.name,
            factory: args.factory,
            child: None,
            restart_delay: INITIAL_RESTART_DELAY,
        };
        spawn_child(myself, &mut state).await?;
        Ok(state)
    }

    async fn handle_supervisor_evt(
        &self,
        myself: ActorRef<Self::Msg>,
        message: SupervisionEvent,
        state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        let reason = match message {
            SupervisionEvent::ActorFailed(actor, error) if state.owns(&actor) => {
                format!("panicked: {error}")
            }
            SupervisionEvent::ActorTerminated(actor, _, reason) if state.owns(&actor) => {
                format!(
                    "exited unexpectedly: {}",
                    reason.unwrap_or_else(|| "no reason".into())
                )
            }
            _ => return Ok(()),
        };
        state.child = None;
        let delay = state.restart_delay;
        crate::elog!(
            "billion-token-router: {} {reason}; restarting in {} ms",
            state.name,
            delay.as_millis()
        );
        state.restart_delay = next_restart_delay(delay);
        tokio::time::sleep(delay).await;
        spawn_child(myself, state).await
    }
}

struct KillOnDrop(ActorCell);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        self.0.kill();
    }
}

/// Run a restartable async subsystem in a linked Ractor supervision tree.
///
/// Normal returns and panics are restarted with capped exponential backoff.
/// Dropping this future kills the supervisor and its active child.
pub async fn supervise<F, Fut>(name: &'static str, mut factory: F)
where
    F: FnMut() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let factory: Factory = Arc::new(parking_lot::Mutex::new(Box::new(move || {
        Box::pin(factory())
    })));
    let args = SupervisorArgs { name, factory };
    let (actor, handle) = match Actor::spawn(None, Supervisor, args).await {
        Ok(started) => started,
        Err(error) => {
            crate::elog!("billion-token-router: could not start {name} supervisor: {error}");
            return;
        }
    };
    let _kill_on_drop = KillOnDrop(actor.get_cell());
    match handle.await {
        Ok(()) => crate::elog!("billion-token-router: {name} supervisor stopped unexpectedly"),
        Err(error) if !error.is_cancelled() => {
            crate::elog!("billion-token-router: {name} supervisor failed: {error}");
        }
        Err(_) => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::{
        sync::{mpsc, oneshot},
        task::JoinHandle,
    };

    async fn next_start(rx: &mut mpsc::UnboundedReceiver<usize>) -> usize {
        tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("timed out waiting for subsystem start")
            .expect("subsystem start channel closed")
    }

    async fn stop(task: JoinHandle<()>) {
        task.abort();
        let _ = task.await;
    }

    #[tokio::test]
    async fn panic_restarts_the_subsystem() {
        let starts = Arc::new(AtomicUsize::new(0));
        let (tx, mut rx) = mpsc::unbounded_channel();
        let factory_starts = Arc::clone(&starts);
        let task = tokio::spawn(supervise("panic-test", move || {
            let attempt = factory_starts.fetch_add(1, Ordering::SeqCst) + 1;
            let tx = tx.clone();
            async move {
                tx.send(attempt).unwrap();
                if attempt == 1 {
                    panic!("intentional supervisor test panic");
                }
                std::future::pending::<()>().await;
            }
        }));

        assert_eq!(next_start(&mut rx).await, 1);
        assert_eq!(next_start(&mut rx).await, 2);
        assert_eq!(starts.load(Ordering::SeqCst), 2);
        stop(task).await;
    }

    #[tokio::test]
    async fn normal_return_is_an_unexpected_exit_and_restarts() {
        let starts = Arc::new(AtomicUsize::new(0));
        let (tx, mut rx) = mpsc::unbounded_channel();
        let factory_starts = Arc::clone(&starts);
        let task = tokio::spawn(supervise("exit-test", move || {
            let attempt = factory_starts.fetch_add(1, Ordering::SeqCst) + 1;
            let tx = tx.clone();
            async move {
                tx.send(attempt).unwrap();
            }
        }));

        assert_eq!(next_start(&mut rx).await, 1);
        assert_eq!(next_start(&mut rx).await, 2);
        stop(task).await;
    }

    #[tokio::test]
    async fn one_actors_panic_does_not_restart_another_actor() {
        let healthy_starts = Arc::new(AtomicUsize::new(0));
        let (healthy_tx, mut healthy_rx) = mpsc::unbounded_channel();
        let factory_starts = Arc::clone(&healthy_starts);
        let healthy = tokio::spawn(supervise("healthy-test", move || {
            let attempt = factory_starts.fetch_add(1, Ordering::SeqCst) + 1;
            let tx = healthy_tx.clone();
            async move {
                tx.send(attempt).unwrap();
                std::future::pending::<()>().await;
            }
        }));
        assert_eq!(next_start(&mut healthy_rx).await, 1);

        let (failing_tx, mut failing_rx) = mpsc::unbounded_channel();
        let failing = tokio::spawn(supervise("failing-test", move || {
            let tx = failing_tx.clone();
            async move {
                tx.send(1).unwrap();
                panic!("intentional isolated panic");
            }
        }));
        assert_eq!(next_start(&mut failing_rx).await, 1);
        assert_eq!(next_start(&mut failing_rx).await, 1);
        assert_eq!(healthy_starts.load(Ordering::SeqCst), 1);

        stop(failing).await;
        stop(healthy).await;
    }

    #[tokio::test]
    async fn identical_names_do_not_collide() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let first = tokio::spawn(supervise("shared-name", {
            let tx = tx.clone();
            move || {
                let tx = tx.clone();
                async move {
                    tx.send(1).unwrap();
                    std::future::pending::<()>().await;
                }
            }
        }));
        let second = tokio::spawn(supervise("shared-name", move || {
            let tx = tx.clone();
            async move {
                tx.send(2).unwrap();
                std::future::pending::<()>().await;
            }
        }));
        let mut starts = [next_start(&mut rx).await, next_start(&mut rx).await];
        starts.sort_unstable();
        assert_eq!(starts, [1, 2]);
        stop(first).await;
        stop(second).await;
    }

    struct SignalOnDrop(Option<oneshot::Sender<()>>);

    impl Drop for SignalOnDrop {
        fn drop(&mut self) {
            if let Some(signal) = self.0.take() {
                let _ = signal.send(());
            }
        }
    }

    #[tokio::test]
    async fn dropping_the_outer_future_drops_the_active_subsystem() {
        let starts = Arc::new(AtomicUsize::new(0));
        let (started_tx, mut started_rx) = mpsc::unbounded_channel();
        let (dropped_tx, dropped_rx) = oneshot::channel();
        let dropped_tx = Arc::new(std::sync::Mutex::new(Some(dropped_tx)));
        let factory_starts = Arc::clone(&starts);
        let task = tokio::spawn(supervise("cancellation-test", move || {
            let attempt = factory_starts.fetch_add(1, Ordering::SeqCst) + 1;
            let started = started_tx.clone();
            let dropped = dropped_tx.lock().unwrap().take();
            async move {
                started.send(attempt).unwrap();
                let _signal = SignalOnDrop(dropped);
                std::future::pending::<()>().await;
            }
        }));
        assert_eq!(next_start(&mut started_rx).await, 1);

        stop(task).await;
        tokio::time::timeout(Duration::from_secs(2), dropped_rx)
            .await
            .expect("active subsystem was not dropped")
            .expect("drop notification channel closed");
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(starts.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn restart_backoff_is_bounded() {
        let mut delay = INITIAL_RESTART_DELAY;
        for _ in 0..32 {
            delay = next_restart_delay(delay);
            assert!(delay <= MAX_RESTART_DELAY);
        }
        assert_eq!(delay, MAX_RESTART_DELAY);
    }
}
