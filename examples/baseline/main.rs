#![forbid(unsafe_code)]
#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::redundant_clone,
    clippy::clone_on_ref_ptr,
    clippy::indexing_slicing
)]

mod codegen;
mod http;
mod suite;
mod tool;
mod workload;

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use clap::{ArgMatches, Command, arg, value_parser};
use serde_json::{Value, json};
use std::sync::Arc;
use std::{
    fs,
    hint::black_box,
    time::{Duration, Instant},
};
use tokio::{sync::Barrier, task::JoinSet};
use workload::Engine;

#[cfg(not(feature = "dhat-heap"))]
#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[cfg(feature = "dhat-heap")]
#[global_allocator]
static ALLOC: dhat::Alloc = dhat::Alloc;

fn setting(name: &str) -> Result<u64> {
    match std::env::var(name) {
        Ok(value) => value.parse().with_context(|| format!("invalid {name}")),
        Err(std::env::VarError::NotPresent) => Ok(0),
        Err(error) => Err(error.into()),
    }
}

#[derive(Clone, Copy, PartialEq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
enum Mode {
    Copy,
    Core,
    Http,
}

struct Case {
    mode: Mode,
    size: usize,
    count: usize,
    concurrency: usize,
    workers: usize,
    delay: Duration,
    streaming: bool,
    cold: bool,
    rps: u64,
    settle: u64,
}

/// Without a subcommand the arguments describe one case, run in this process.
fn cli() -> Command {
    Command::new("baseline")
        .about("Synthetic only. Core bypasses pacing; HTTP uses two private loopback listeners and the real scheduler. Copy reports payload bytes, not DRAM traffic.")
        .args_conflicts_with_subcommands(true)
        .arg(arg!(--mode <MODE>).value_parser(["copy", "core", "http"]).default_value("core"))
        .arg(arg!(--bytes <N> "Exact input bytes").value_parser(value_parser!(usize)).default_value("65536"))
        .arg(arg!(--requests <N> "Timed operations after warmup").value_parser(value_parser!(usize)).default_value("256"))
        .arg(arg!(--concurrency <N> "Closed-loop client limit").value_parser(value_parser!(usize)).default_value("1"))
        .arg(arg!(--workers <N> "Tokio runtime threads").value_parser(value_parser!(usize)).default_value("2"))
        .arg(arg!(--"delay-ms" <N> "Synthetic upstream delay per request").value_parser(value_parser!(u64)).default_value("0"))
        .arg(arg!(--stream "Return multi-frame SSE instead of JSON"))
        .arg(arg!(--cold "Disable HTTP connection reuse"))
        .subcommand(suite::command())
        .subcommand(codegen::command())
}

impl Case {
    fn parse(args: &ArgMatches) -> Result<Self> {
        let num = |name| {
            args.get_one::<usize>(name)
                .copied()
                .context("missing numeric argument")
        };
        let case = Self {
            mode: match args.get_one::<String>("mode").map(String::as_str) {
                Some("http") => Mode::Http,
                Some("core") => Mode::Core,
                Some("copy") => Mode::Copy,
                _ => anyhow::bail!("invalid mode"),
            },
            size: num("bytes")?,
            count: num("requests")?,
            concurrency: num("concurrency")?,
            workers: num("workers")?,
            streaming: args.get_flag("stream"),
            cold: args.get_flag("cold"),
            rps: setting("BASELINE_RPS")?,
            settle: setting("BASELINE_SETTLE_SECONDS")?,
            delay: Duration::from_millis(
                *args.get_one::<u64>("delay-ms").context("missing delay")?,
            ),
        };
        case.validate()?;
        Ok(case)
    }

    fn validate(&self) -> Result<()> {
        ensure!(
            (1024..=ai_deals_core::wire::MAX_BODY).contains(&self.size),
            "bytes must be 1 KiB..64 MiB"
        );
        ensure!(
            (1..=1_000_000).contains(&self.count)
                && (1..=self.count.min(10_000)).contains(&self.concurrency),
            "invalid requests or concurrency (maximum 10000)"
        );
        ensure!(
            (1..=32).contains(&self.workers) && self.delay <= Duration::from_secs(2),
            "invalid workers or delay"
        );
        ensure!(
            self.size <= (256 * 1024 * 1024) / self.concurrency,
            "concurrent payloads exceed 256 MiB"
        );
        ensure!(
            self.size as u64 * self.count as u64 <= 64_u64 << 30,
            "case exceeds 64 GiB of work"
        );
        ensure!(self.mode == Mode::Http || !self.cold, "cold requires HTTP");
        ensure!(self.settle <= 30, "settle exceeds 30 seconds");
        ensure!(
            self.rps == 0
                || (self.mode == Mode::Http
                    && self.rps <= 1_000_000
                    && self.count as u64 <= 30 * self.rps),
            "open loop requires HTTP, at most 1M arrivals/s and a 30s schedule"
        );
        if self.mode == Mode::Copy {
            ensure!(
                self.concurrency == 1 && self.delay.is_zero() && !self.streaming,
                "copy is single-threaded"
            );
        }
        Ok(())
    }
}

struct Sample {
    first: Duration,
    total: Duration,
}

fn rss() -> Result<(u64, u64)> {
    let status = fs::read_to_string("/proc/self/status")?;
    let field = |key: &str| -> Result<u64> {
        let line = status
            .lines()
            .find_map(|line| line.strip_prefix(key))
            .context("missing memory counter")?;
        Ok(line
            .split_whitespace()
            .next()
            .context("missing KiB")?
            .parse()?)
    };
    Ok((field("VmRSS:")?, field("VmHWM:")?))
}

fn distribution(samples: &[Sample], field: fn(&Sample) -> Duration) -> Result<Value> {
    let mut hist = hdrhistogram::Histogram::<u64>::new_with_bounds(1, 120_000_000_000, 3)?;
    for sample in samples {
        hist.record(field(sample).as_nanos().try_into()?)?;
    }
    let us = |q| hist.value_at_quantile(q) as f64 / 1000.0;
    Ok(json!({"p50":us(0.50), "p95":us(0.95), "p99":us(0.99), "max":us(1.0)}))
}

fn copy(case: &Case, input: &Bytes) -> (Duration, Vec<Sample>) {
    let mut dst = vec![0; case.size];
    dst.copy_from_slice(input);
    black_box(&dst);
    let mut samples = Vec::with_capacity(case.count);
    let start = Instant::now();
    for _ in 0..case.count {
        let t = Instant::now();
        dst.copy_from_slice(black_box(input.as_ref()));
        black_box(&dst);
        let total = t.elapsed();
        samples.push(Sample {
            first: total,
            total,
        });
    }
    (start.elapsed(), samples)
}

struct Run {
    engine: Engine,
    input: Bytes,
    ready: Barrier,
    go: Barrier,
    start: std::sync::OnceLock<Instant>,
}

async fn exercise(case: &Case, input: Bytes) -> Result<(Duration, Vec<Sample>)> {
    let run = Arc::new(Run {
        engine: Engine::new(case).await?,
        input,
        ready: Barrier::new(case.concurrency + 1),
        go: Barrier::new(case.concurrency + 1),
        start: std::sync::OnceLock::new(),
    });
    run.engine
        .one(&run.input, 0, &mut workload::Scratch::default())
        .await?;
    let mut clients = JoinSet::new();
    let mut samples = Vec::with_capacity(case.count);
    let rps = std::num::NonZeroU64::new(case.rps);
    for i in 1..=case.concurrency {
        let run = Arc::clone(&run);
        let ids = (i..=case.count).step_by(case.concurrency);
        clients.spawn(async move {
            let mut scratch = workload::Scratch::default();
            let mut batch = Vec::with_capacity(ids.size_hint().0);
            run.ready.wait().await;
            run.go.wait().await;
            for id in ids {
                let lag = if let Some(rps) = rps {
                    let offset = Duration::from_nanos((id as u64 - 1) * 1_000_000_000 / rps);
                    let due = *run.start.get().context("missing schedule")? + offset;
                    if due > Instant::now() {
                        tokio::time::sleep_until(due.into()).await;
                    }
                    due.elapsed()
                } else {
                    Duration::ZERO
                };
                let mut sample = run.engine.one(&run.input, id, &mut scratch).await?;
                sample.first += lag;
                sample.total += lag;
                batch.push(sample);
            }
            Ok::<_, anyhow::Error>((Instant::now(), batch))
        });
    }
    run.ready.wait().await;
    let start = Instant::now();
    run.start
        .set(start)
        .map_err(|_| anyhow::anyhow!("schedule already started"))?;
    run.go.wait().await;
    let mut end = start;
    while let Some(result) = clients.join_next().await {
        let (finished, batch) = result??;
        end = end.max(finished);
        samples.extend(batch);
    }
    run.engine.check(case.count + 1).await?;
    Ok((end.duration_since(start), samples))
}

fn main() -> Result<()> {
    let args = cli().get_matches();
    let runner = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
    };
    match args.subcommand() {
        Some(("suite", args)) => runner()?.block_on(suite::run(args)),
        Some(("codegen", args)) => runner()?.block_on(codegen::run(args)),
        _ => run_case(Case::parse(&args)?),
    }
}

fn run_case(case: Case) -> Result<()> {
    #[cfg(feature = "dhat-heap")]
    let _profiler = dhat::Profiler::new_heap();
    let input = if case.mode == Mode::Copy {
        Bytes::from(vec![42; case.size])
    } else {
        workload::payload(&case)?
    };
    let (before, _) = rss()?;
    let (elapsed, samples) = if case.mode == Mode::Copy {
        copy(&case, &input)
    } else {
        let mut builder = tokio::runtime::Builder::new_multi_thread();
        if case.mode == Mode::Http {
            http::pin_loadgen(&mut builder)?;
        }
        let rt = builder.worker_threads(case.workers).enable_all().build()?;
        rt.block_on(async {
            tokio::time::timeout(Duration::from_secs(65), exercise(&case, input)).await?
        })?
    };
    let (after, peak) = rss()?;
    let settled = if case.settle > 0 {
        std::thread::sleep(Duration::from_secs(case.settle));
        let rollup = fs::read_to_string("/proc/self/smaps_rollup")?;
        Some(
            rollup
                .lines()
                .find_map(|line| line.strip_prefix("Rss:"))
                .and_then(|line| line.split_whitespace().next())
                .context("missing settled RSS")?
                .parse::<u64>()?,
        )
    } else {
        None
    };
    #[cfg(feature = "dhat-heap")]
    let heap = {
        let stats = dhat::HeapStats::get();
        json!({"blocks":stats.total_blocks, "bytes":stats.total_bytes, "peak_bytes":stats.max_bytes})
    };
    #[cfg(not(feature = "dhat-heap"))]
    let heap = Value::Null;
    ensure!(!elapsed.is_zero(), "clock resolution too low");
    ensure!(samples.len() == case.count, "incomplete workload");
    let seconds = elapsed.as_secs_f64();
    let rate = case.count as f64 / seconds;
    let first = (case.mode == Mode::Http)
        .then(|| distribution(&samples, |s| s.first))
        .transpose()?;
    println!(
        "{}",
        json!({
            "mode":case.mode, "stream":case.streaming, "cold":case.cold, "delay_ms":case.delay.as_millis(),
            "requests":case.count, "bytes":case.size, "concurrency":case.concurrency,
            "workers":if case.mode == Mode::Copy {1} else {case.workers}, "seconds":seconds,
            "ops_per_sec":rate, "input_mib_per_sec":rate * case.size as f64 / 1048576.0,
            "total_us":distribution(&samples, |s| s.total)?, "first_body_us":first,
            "scheduled_rps":case.rps, "settle_seconds":case.settle, "settled_rss_kib":settled,
            "process_heap":heap,
            "rss_before_kib":before, "rss_after_kib":after, "peak_rss_kib":peak
        })
    );
    Ok(())
}
