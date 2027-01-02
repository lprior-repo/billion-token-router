#![cfg(unix)]

mod support;

use anyhow::{Context, Result, ensure};
use nix::sys::signal::Signal;
use std::{path::PathBuf, sync::Arc, time::Duration};
use support::{Fixture, once, open_stream, wait_for_generation};
use tokio::{
    sync::Semaphore,
    task::JoinSet,
    time::{sleep, timeout},
};

#[test]
#[ignore = "process entry point spawned by the supervisor integration tests"]
fn supervisor_process_entry() {
    let Ok(addr) = std::env::var("BTR_TEST_SUPERVISOR_ADDR") else {
        return;
    };
    let dir = PathBuf::from(std::env::var_os("BTR_TEST_SUPERVISOR_DIR").unwrap());
    let program = PathBuf::from(std::env::var_os("BTR_TEST_WORKER_PROGRAM").unwrap());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let result = runtime.block_on(
        billion_token_router::supervisor::run_with_program_and_ready_timeout(
            &addr,
            dir,
            program,
            true,
            true,
            Duration::from_secs(5),
        ),
    );
    if let Err(error) = result {
        eprintln!("supervisor test process: {error:#}");
        std::process::exit(1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn initial_listener_does_not_serve_before_ready() -> Result<()> {
    let mut fixture = Fixture::start_delayed("initial-ready")?;
    fixture.wait_generation(1).await?;

    let early = timeout(
        Duration::from_millis(200),
        support::once(fixture.addr, "early"),
    )
    .await;
    assert!(early.is_err(), "public HTTP served before readiness");

    fixture.release("ready-1")?;
    wait_for_generation(&fixture, 1, "ready").await?;
    fixture.wait_log("ready generation 1").await?;
    assert!(fixture.shutdown().await?.success());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn terminate_before_initial_readiness_does_not_wait_for_server() -> Result<()> {
    let mut fixture = Fixture::start_delayed("terminate-before-ready")?;
    let worker = fixture.wait_generation(1).await?;

    let status = timeout(Duration::from_secs(5), fixture.shutdown())
        .await
        .context("TERM before readiness did not shut down promptly")??;
    assert!(
        status.success(),
        "supervisor failed: {}",
        fixture.supervisor_stderr()
    );
    fixture.wait_pid_gone(worker).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn terminate_after_serving_shuts_down_promptly() -> Result<()> {
    let mut fixture = Fixture::start("terminate-after-ready")?;
    wait_for_generation(&fixture, 1, "terminate-after-ready").await?;
    let worker = fixture.generation_pid(1)?;

    let status = timeout(Duration::from_secs(5), fixture.shutdown())
        .await
        .context("TERM after serving did not shut down promptly")??;
    assert!(
        status.success(),
        "supervisor failed: {}",
        fixture.supervisor_stderr()
    );
    fixture.wait_pid_gone(worker).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn upgrade_preserves_active_stream_and_switches_new_requests() -> Result<()> {
    let mut fixture = Fixture::start("upgrade")?;
    wait_for_generation(&fixture, 1, "boot").await?;
    let (mut pinned, first) = open_stream(fixture.addr, "pinned").await?;
    assert_eq!(first, "1:start:pinned");
    let old_pid = fixture.generation_pid(1)?;

    fixture.signal(Signal::SIGUSR2)?;
    wait_for_generation(&fixture, 2, "switched").await?;
    fixture.wait_log("ready generation 2").await?;
    fixture.wait_log("swap generation 1 -> 2").await?;
    fixture.wait_log("drain generation 1").await?;

    sleep(Duration::from_millis(2_200)).await;
    nix::sys::signal::kill(old_pid, None)?;
    fixture.release("pinned")?;
    let second = timeout(Duration::from_secs(5), pinned.chunk())
        .await??
        .context("old generation lost its active response")?;
    assert_eq!(String::from_utf8(second)?, "1:end:pinned");
    assert_eq!(
        timeout(Duration::from_secs(5), pinned.chunk()).await??,
        None
    );
    assert_eq!(fixture.event_count("request 1 pinned"), 1);
    assert_eq!(fixture.event_count("request 2 pinned"), 0);
    drop(pinned);
    fixture.wait_pid_gone(old_pid).await?;

    fixture.signal(Signal::SIGUSR2)?;
    wait_for_generation(&fixture, 3, "after-retired-upgrade").await?;
    assert!(fixture.shutdown().await?.success());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_candidate_and_active_exit_roll_back_without_replay() -> Result<()> {
    let mut fixture = Fixture::start("recovery")?;
    wait_for_generation(&fixture, 1, "boot").await?;
    let (mut pinned, first) = open_stream(fixture.addr, "pinned").await?;
    assert_eq!(first, "1:start:pinned");

    fixture.fail_generation(2)?;
    fixture.signal(Signal::SIGUSR2)?;
    let failed = fixture.wait_generation(2).await?;
    fixture.wait_event("exit 2").await?;
    fixture.wait_pid_gone(failed).await?;
    wait_for_generation(&fixture, 1, "after-failed-candidate").await?;

    fixture.signal(Signal::SIGUSR2)?;
    wait_for_generation(&fixture, 3, "successful-candidate").await?;
    let (dying, first) = open_stream(fixture.addr, "dying").await?;
    assert_eq!(first, "3:start:dying");
    let active = fixture.generation_pid(3)?;
    nix::sys::signal::kill(active, Signal::SIGKILL)?;
    wait_for_generation(&fixture, 1, "after-active-exit").await?;
    fixture.wait_log("rollback generation 3 -> 1").await?;
    drop(dying);

    assert_eq!(fixture.event_count("request 3 dying"), 1);
    assert_eq!(fixture.event_count("request 1 dying"), 0);
    assert_eq!(fixture.event_count("request 2 dying"), 0);
    fixture.release("pinned")?;
    let second = timeout(Duration::from_secs(5), pinned.chunk())
        .await??
        .context("pinned response did not survive rollback")?;
    assert_eq!(String::from_utf8(second)?, "1:end:pinned");
    assert_eq!(
        timeout(Duration::from_secs(5), pinned.chunk()).await??,
        None
    );
    assert!(fixture.shutdown().await?.success());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn swap_stress_with_pinned_streams_and_bounded_burst() -> Result<()> {
    swap_stress::<64, 512, 64>().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "500 open streams and a 2000-request burst; make soak"]
async fn rolling_upgrade_at_cloud_capacity() -> Result<()> {
    swap_stress::<500, 2000, 64>().await
}

async fn swap_stress<const PINNED: usize, const BURST: usize, const IN_FLIGHT: usize>() -> Result<()>
{
    let mut fixture = Fixture::start("swap-stress")?;
    wait_for_generation(&fixture, 1, "boot").await?;
    let old_pid = fixture.generation_pid(1)?;
    let addr = fixture.addr;

    let mut tokens = Vec::with_capacity(PINNED);
    let mut pinned = Vec::with_capacity(PINNED);
    for index in 0..PINNED {
        let token = format!("pinned-{index}");
        let (response, first) = open_stream(addr, &token).await?;
        assert_eq!(first, format!("1:start:{token}"));
        tokens.push(token);
        pinned.push(response);
    }

    fixture.signal(Signal::SIGUSR2)?;
    wait_for_generation(&fixture, 2, "stress-burst").await?;
    fixture.wait_log("ready generation 2").await?;
    fixture.wait_log("swap generation 1 -> 2").await?;
    fixture.wait_log("drain generation 1").await?;

    // Only new requests admitted after the successor is ready and the old
    // generation is draining may run here, so every reply must be generation 2.
    let semaphore = Arc::new(Semaphore::new(IN_FLIGHT));
    let mut tasks = JoinSet::new();
    for index in 0..BURST {
        let semaphore = Arc::clone(&semaphore);
        tasks.spawn(async move {
            let _permit = semaphore.acquire_owned().await?;
            let token = format!("burst-{index}");
            let response = once(addr, &token).await?;
            let text = String::from_utf8(response.body().await?)?;
            ensure!(
                text == format!("2:{token}"),
                "burst {token} answered by {text:?}"
            );
            Ok::<String, anyhow::Error>(token)
        });
    }
    let mut completed = 0;
    while let Some(result) = tasks.join_next().await {
        result??;
        completed += 1;
    }
    assert_eq!(completed, BURST);

    for token in &tokens {
        fixture.release(token)?;
    }
    for (token, mut response) in tokens.iter().zip(pinned) {
        let second = timeout(Duration::from_secs(5), response.chunk())
            .await
            .with_context(|| format!("old generation truncated {token}"))??
            .with_context(|| format!("old generation lost {token}"))?;
        assert_eq!(String::from_utf8(second)?, format!("1:end:{token}"));
        assert_eq!(
            timeout(Duration::from_secs(5), response.chunk()).await??,
            None,
            "old generation replayed or extended {token}"
        );
    }
    fixture.wait_pid_gone(old_pid).await?;
    for token in &tokens {
        // stream-end is logged after the final chunk, so earlier events for
        // this connection are guaranteed to be present too.
        fixture.wait_event(&format!("stream-end 1 {token}")).await?;
    }

    let events = fixture.events();
    let count = |event: &str| events.lines().filter(|line| *line == event).count();
    for token in &tokens {
        assert_eq!(count(&format!("request 1 {token}")), 1, "replayed {token}");
        assert_eq!(count(&format!("request 2 {token}")), 0, "migrated {token}");
        assert_eq!(count(&format!("stream-start 1 {token}")), 1);
        assert_eq!(count(&format!("stream-end 1 {token}")), 1);
        assert_eq!(count(&format!("stream-end 2 {token}")), 0);
    }
    for index in 0..BURST {
        let token = format!("burst-{index}");
        assert_eq!(count(&format!("request 2 {token}")), 1);
        assert_eq!(count(&format!("request 1 {token}")), 0);
    }
    assert!(
        !events
            .lines()
            .any(|line| line.contains("release-timeout") || line.contains("cancel-timeout")),
        "stress worker timed out:\n{}",
        events
    );
    assert!(fixture.shutdown().await?.success());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancellation_releases_old_generation_and_shutdown_drains() -> Result<()> {
    let mut fixture = Fixture::start("shutdown")?;
    wait_for_generation(&fixture, 1, "boot").await?;
    let old_pid = fixture.generation_pid(1)?;
    fixture.expect_cancellation("cancel")?;
    let (cancelled, first) = open_stream(fixture.addr, "cancel").await?;
    assert_eq!(first, "1:start:cancel");

    fixture.signal(Signal::SIGUSR2)?;
    wait_for_generation(&fixture, 2, "after-cancel-upgrade").await?;
    drop(cancelled);
    fixture.wait_event("cancelled 1 cancel").await?;
    fixture.wait_pid_gone(old_pid).await?;
    assert_eq!(fixture.event_count("request 1 cancel"), 1);
    assert_eq!(fixture.event_count("request 2 cancel"), 0);

    let current_pid = fixture.generation_pid(2)?;
    let (mut draining, first) = open_stream(fixture.addr, "shutdown").await?;
    assert_eq!(first, "2:start:shutdown");
    fixture.signal(Signal::SIGTERM)?;
    fixture.wait_log("drain generation 2").await?;
    sleep(Duration::from_millis(100)).await;
    assert_eq!(
        fixture.try_wait()?,
        None,
        "shutdown abandoned an active stream"
    );
    fixture.release("shutdown")?;
    let second = timeout(Duration::from_secs(5), draining.chunk())
        .await??
        .context("graceful shutdown truncated an active stream")?;
    assert_eq!(String::from_utf8(second)?, "2:end:shutdown");
    assert_eq!(
        timeout(Duration::from_secs(5), draining.chunk()).await??,
        None
    );
    assert!(fixture.wait().await?.success());
    fixture.wait_pid_gone(current_pid).await?;
    Ok(())
}
