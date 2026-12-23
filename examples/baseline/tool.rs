//! Child processes of the runners: this harness again, and the Linux tools around it.

use anyhow::{Context, Result, ensure};
use std::{ffi::OsStr, future::Future, process::Output, time::Duration};
use tokio::process::Command;

/// Everything the runners spawn yields the CPU to interactive work.
pub fn niced(program: impl AsRef<OsStr>) -> Command {
    let mut command = Command::new("nice");
    command.args(["-n", "10"]).arg(program).kill_on_drop(true);
    command
}

/// Run to completion with the terminal attached, for builds that should show progress.
pub async fn status(command: &mut Command) -> Result<()> {
    let status = command
        .status()
        .await
        .with_context(|| format!("starting {:?}", command.as_std()))?;
    ensure!(status.success(), "{:?}: {status}", command.as_std());
    Ok(())
}

/// Run to completion and capture the output; a failure carries what the child said.
pub async fn output(command: &mut Command) -> Result<Output> {
    let output = command
        .output()
        .await
        .with_context(|| format!("starting {:?}", command.as_std()))?;
    ensure!(
        output.status.success(),
        "{:?}: {}: {}",
        command.as_std(),
        output.status,
        String::from_utf8_lossy(&output.stderr).trim()
    );
    Ok(output)
}

/// The trimmed standard output of a successful command.
pub async fn text(command: &mut Command) -> Result<String> {
    Ok(String::from_utf8(output(command).await?.stdout)?
        .trim()
        .to_owned())
}

/// Give up on `work` after `limit`; dropping it kills the child.
pub async fn within<T>(limit: Duration, work: impl Future<Output = Result<T>>) -> Result<T> {
    tokio::time::timeout(limit, work)
        .await
        .with_context(|| format!("timed out after {limit:?}"))?
}

/// The middle value, or the mean of the two middle values.
pub fn median(mut values: Vec<f64>) -> Result<f64> {
    values.sort_by(f64::total_cmp);
    let mid = values.len() / 2;
    let upper = *values.get(mid).context("median of nothing")?;
    if values.len() % 2 == 1 {
        return Ok(upper);
    }
    let lower = *values.get(mid - 1).context("median of nothing")?;
    Ok((lower + upper) / 2.0)
}
