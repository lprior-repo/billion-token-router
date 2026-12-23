//! `suite`: runs the harness once per case in a fresh process, so every case gets its own
//! scheduler, allocator and peak RSS, then records the results and optionally fails on a
//! regression against an earlier record. Linux only.

use crate::tool;
use anyhow::{Context, Result, ensure};
use clap::{ArgMatches, Command, arg, value_parser};
use nix::sys::{
    resource::{UsageWho, getrusage},
    time::TimeValLike,
};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use std::{
    collections::BTreeMap,
    env,
    ffi::c_long,
    fmt::Debug,
    fs,
    io::Write,
    path::{Path, PathBuf},
    time::Duration,
};

const KIB: usize = 1024;
const MIB: usize = 1024 * KIB;
const PLAIN_AND_STREAM: [&[&str]; 2] = [&[], &["--stream"]];
const COUNTERS: [&str; 6] = [
    "cycles:u",
    "instructions:u",
    "cache-references:u",
    "cache-misses:u",
    "branches:u",
    "branch-misses:u",
];
const SETTINGS: [&str; 6] = [
    "BASELINE_SHAPE",
    "BASELINE_ROUTER_CPUS",
    "BASELINE_LOADGEN_CPUS",
    "BASELINE_ROUTER_WORKERS",
    "BASELINE_IDLE_POOL",
    "BASELINE_TRANSPORT",
];
const SCOPE: &str = "One warmup. Scheduled HTTP latency includes backlog. Process counters include \
    startup, warmup, validation, teardown, clients and synthetic server. Core bypasses network and \
    pacing. Copy counts payload once.";

pub fn command() -> Command {
    Command::new("suite")
        .about("Run every case in its own process, record the results and compare them")
        .arg(arg!(--matrix "Include large payloads, 500 core clients, cold HTTP and delayed SSE"))
        .arg(arg!(--sweep "HTTP sweep through 10000 clients, 1 KiB bodies; replaces the matrix"))
        .arg(
            arg!(--repeat <N> "Runs per case")
                .value_parser(value_parser!(u64).range(1..=10))
                .default_value("3"),
        )
        .arg(
            arg!(--workers <N> "Tokio runtime threads")
                .value_parser(value_parser!(u64).range(1..=32))
                .default_value("2"),
        )
        .arg(arg!(--perf "Require perf stat user counters (whole process, not the timed region)"))
        .arg(
            arg!(--output <FILE> "New JSON record; stdout if omitted")
                .value_parser(value_parser!(PathBuf)),
        )
        .arg(
            arg!(--rps <N> "HTTP scheduled arrivals per second; 0 is closed loop")
                .value_parser(value_parser!(u64))
                .default_value("0"),
        )
        .arg(
            arg!(--settle <SECONDS> "HTTP post-drain wait")
                .value_parser(value_parser!(u64).range(0..=30))
                .default_value("0"),
        )
        .arg(
            arg!(--compare <FILE> "Fail on a throughput or p99 regression against this record")
                .value_parser(value_parser!(PathBuf)),
        )
        .arg(
            arg!(--tolerance <FRACTION> "Allowed regression, in [0, 1)")
                .value_parser(value_parser!(f64))
                .default_value("0.05"),
        )
}

pub async fn run(args: &ArgMatches) -> Result<()> {
    let probe = Probe::parse(args)?;
    let tolerance = *args
        .get_one::<f64>("tolerance")
        .context("missing tolerance")?;
    ensure!(
        (0.0..1.0).contains(&tolerance),
        "tolerance must be in [0, 1)"
    );
    let output = args.get_one::<PathBuf>("output").map(PathBuf::as_path);
    ensure!(
        !output.is_some_and(Path::exists),
        "choose a new output path"
    );
    // Read the old record first, so a bad one fails before the run instead of after it.
    let previous = args
        .get_one::<PathBuf>("compare")
        .map(|path| read(path))
        .transpose()?;
    let loads = if args.get_flag("sweep") {
        sweep()
    } else {
        matrix(args.get_flag("matrix"))
    };
    let mut record = provenance(&probe.exe).await?;
    let cases = probe.measure_all(&loads).await?;
    record
        .as_object_mut()
        .context("record is not an object")?
        .insert("cases".into(), cases.into());
    write(output, &record)?;
    match previous {
        Some(previous) => compare(&previous, &Record::deserialize(&record)?, tolerance),
        None => Ok(()),
    }
}

/// One benchmark case: the harness arguments that vary between cases.
#[derive(Clone, Copy, Debug)]
struct Load {
    mode: &'static str,
    bytes: usize,
    requests: usize,
    clients: usize,
    flags: &'static [&'static str],
    /// `None` takes `BASELINE_SHAPE` from the environment.
    shape: Option<&'static str>,
}

impl Load {
    const fn new(
        mode: &'static str,
        bytes: usize,
        requests: usize,
        clients: usize,
        flags: &'static [&'static str],
    ) -> Self {
        Self {
            mode,
            bytes,
            requests,
            clients,
            flags,
            shape: None,
        }
    }
}

fn matrix(full: bool) -> Vec<Load> {
    let (sizes, clients): (&[usize], &[usize]) = if full {
        (
            &[
                KIB,
                16 * KIB,
                64 * KIB,
                256 * KIB,
                MIB,
                4 * MIB,
                16 * MIB,
                64 * MIB,
            ],
            &[16, 32, 64, 128, 256, 500],
        )
    } else {
        (&[KIB, 64 * KIB, MIB], &[16])
    };
    let mut loads = vec![Load::new("copy", 64 * MIB, 16, 1, &[])];
    for &size in sizes {
        let requests = (128 * MIB / size).min(8192);
        loads.extend(PLAIN_AND_STREAM.map(|flags| Load::new("core", size, requests, 1, flags)));
    }
    loads.extend(
        clients
            .iter()
            .map(|&n| Load::new("core", 64 * KIB, 4096, n, &["--stream"])),
    );
    loads.push(Load::new("http", 64 * KIB, 256, 1, &[]));
    loads.push(Load::new("http", 64 * KIB, 256, 4, &["--stream"]));
    if full {
        loads.push(Load::new("http", 64 * KIB, 16, 4, &["--cold", "--stream"]));
        let delayed = &["--stream", "--delay-ms", "250"];
        loads.push(Load::new("http", 256 * KIB, 24, 8, delayed));
    }
    loads
}

fn sweep() -> Vec<Load> {
    const FLAGS: [&[&str]; 4] = [&[], &["--stream"], &["--cold"], &["--cold", "--stream"]];
    [1, 8, 32, 128, 500, 1000, 2500, 5000, 10_000]
        .into_iter()
        .flat_map(|clients: usize| {
            ["clean", "tools", "surrogate"]
                .into_iter()
                .flat_map(move |shape| {
                    FLAGS.into_iter().map(move |flags| Load {
                        shape: Some(shape),
                        ..Load::new("http", KIB, clients.max(128), clients, flags)
                    })
                })
        })
        .collect()
}

/// How every case of one suite run is measured.
struct Probe {
    exe: PathBuf,
    repeat: u64,
    workers: u64,
    rps: u64,
    settle: u64,
    perf: bool,
}

impl Probe {
    fn parse(args: &ArgMatches) -> Result<Self> {
        let number = |name| {
            args.get_one::<u64>(name)
                .copied()
                .context("missing numeric argument")
        };
        Ok(Self {
            exe: env::current_exe()?,
            repeat: number("repeat")?,
            workers: number("workers")?,
            rps: number("rps")?,
            settle: number("settle")?,
            perf: args.get_flag("perf"),
        })
    }

    async fn measure_all(&self, loads: &[Load]) -> Result<Vec<Value>> {
        let mut cases = Vec::with_capacity(loads.len());
        for load in loads {
            let mut runs = Vec::new();
            for _ in 0..self.repeat {
                runs.push(
                    self.measure(load)
                        .await
                        .with_context(|| format!("{load:?}"))?,
                );
            }
            let rates = runs
                .iter()
                .map(|run| run.get("ops_per_sec").and_then(Value::as_f64))
                .collect::<Option<Vec<_>>>()
                .context("run without ops_per_sec")?;
            let median = tool::median(rates)?;
            eprintln!("{load:?}: {median:.1} ops/s");
            cases.push(json!({"median_ops_per_sec": median, "runs": runs}));
        }
        Ok(cases)
    }

    fn harness(&self, load: &Load) -> tokio::process::Command {
        let mut command = if self.perf {
            let mut perf = tool::niced("perf");
            perf.args(["stat", "-x", ";", "--no-big-num", "-e"])
                .arg(COUNTERS.join(","))
                .arg("--")
                .arg(&self.exe);
            perf
        } else {
            tool::niced(&self.exe)
        };
        command
            .args(["--mode", load.mode])
            .args(["--bytes", &load.bytes.to_string()])
            .args(["--requests", &load.requests.to_string()])
            .args(["--concurrency", &load.clients.to_string()])
            .args(["--workers", &self.workers.to_string()])
            .args(load.flags);
        command
    }

    async fn measure(&self, load: &Load) -> Result<Map<String, Value>> {
        let shape = match load.shape {
            Some(shape) => shape.to_owned(),
            None => match env::var("BASELINE_SHAPE") {
                Ok(shape) => shape,
                Err(env::VarError::NotPresent) => "clean".to_owned(),
                Err(error) => return Err(error.into()),
            },
        };
        let http = load.mode == "http";
        let rps = if http { self.rps } else { 0 };
        let settle = if http { self.settle } else { 0 };
        let mut command = self.harness(load);
        command
            .envs([("LC_ALL", "C"), ("BASELINE_SHAPE", shape.as_str())])
            .env("BASELINE_RPS", rps.to_string())
            .env("BASELINE_SETTLE_SECONDS", settle.to_string());
        let before = Charged::to_children()?;
        let limit = Duration::from_secs(80 + self.settle);
        let output = tool::within(limit, tool::output(&mut command)).await?;
        let after = Charged::to_children()?;
        let mut run: Map<String, Value> = serde_json::from_slice(&output.stdout)?;
        run.insert("shape".into(), shape.into());
        let cpu_ms = (after.cpu_us - before.cpu_us) as f64 / 1000.0;
        run.insert("process_cpu_ms".into(), cpu_ms.into());
        let faults = after.major_faults - before.major_faults;
        run.insert("major_faults".into(), faults.into());
        let switches = after.switches - before.switches;
        run.insert("context_switches".into(), switches.into());
        if self.perf {
            counters(&output.stderr, load.requests, &mut run)?;
        }
        Ok(run)
    }
}

/// What the kernel has charged to this process's reaped children so far.
struct Charged {
    cpu_us: i64,
    major_faults: c_long,
    switches: c_long,
}

impl Charged {
    fn to_children() -> Result<Self> {
        let usage = getrusage(UsageWho::RUSAGE_CHILDREN)?;
        Ok(Self {
            cpu_us: usage.user_time().num_microseconds() + usage.system_time().num_microseconds(),
            major_faults: usage.major_page_faults(),
            switches: usage.voluntary_context_switches() + usage.involuntary_context_switches(),
        })
    }
}

/// Add the `value;unit;event;...` rows that `perf stat -x ';'` prints on stderr.
fn counters(stderr: &[u8], requests: usize, run: &mut Map<String, Value>) -> Result<()> {
    let text = String::from_utf8_lossy(stderr);
    let counter = |event: &str| -> Result<u64> {
        text.lines()
            .find_map(|line| {
                let mut fields = line.split(';');
                let value = fields.next()?;
                (fields.nth(1)? == event).then_some(value)
            })
            .and_then(|value| value.parse().ok())
            .with_context(|| format!("no {event} counter in perf output: {text}"))
    };
    let all = COUNTERS
        .iter()
        .map(|&event| Ok((event.to_owned(), counter(event)?.into())))
        .collect::<Result<Map<_, _>>>()?;
    let cycles = counter("cycles:u")? as f64;
    let ipc = counter("instructions:u")? as f64 / cycles;
    run.insert("process_counters".into(), all.into());
    let per_op = cycles / requests as f64;
    run.insert("process_cycles_per_op".into(), per_op.into());
    run.insert("process_ipc".into(), ipc.into());
    Ok(())
}

/// Machine and build provenance, captured before the first case runs.
async fn provenance(exe: &Path) -> Result<Value> {
    let digest = tool::text(tool::niced("sha256sum").arg(exe)).await?;
    let settings: Map<String, Value> = SETTINGS
        .iter()
        .filter_map(|&name| Some((name.to_owned(), env::var(name).ok()?.into())))
        .collect();
    let commit = tool::text(tool::niced("git").args([
        "-C",
        env!("CARGO_MANIFEST_DIR"),
        "rev-parse",
        "HEAD",
    ]))
    .await?;
    Ok(json!({
        "schema": 2,
        "started_utc": chrono::Utc::now().to_rfc3339(),
        "settings": settings,
        "hardware": hardware()?,
        "binary_sha256": digest.split_whitespace().next().context("empty sha256sum")?,
        "rustc": tool::text(tool::niced("rustc").arg("-V")).await?,
        "base_commit": commit,
        "scope": SCOPE,
    }))
}

fn hardware() -> Result<Value> {
    let cpuinfo = fs::read_to_string("/proc/cpuinfo")?;
    let cpu = cpuinfo
        .lines()
        .find_map(|line| line.strip_prefix("model name")?.split_once(':'))
        .context("missing CPU model")?
        .1;
    let affinity: Vec<usize> = core_affinity::get_core_ids()
        .context("CPU affinity is unavailable")?
        .into_iter()
        .map(|core| core.id)
        .collect();
    let meminfo = fs::read_to_string("/proc/meminfo")?;
    let ram_kib: u64 = meminfo
        .split_whitespace()
        .nth(1)
        .context("missing MemTotal")?
        .parse()?;
    let load = fs::read_to_string("/proc/loadavg")?
        .split_whitespace()
        .take(3)
        .map(str::parse)
        .collect::<Result<Vec<f64>, _>>()?;
    Ok(json!({
        "cpu": cpu.trim(),
        "l3_by_cpu_set": l3_caches(&affinity)?,
        "affinity": affinity,
        "ram_kib": ram_kib,
        "kernel": fs::read_to_string("/proc/sys/kernel/osrelease")?.trim(),
        "load_average": load,
    }))
}

/// L3 sizes keyed by the CPUs that share each cache.
fn l3_caches(cpus: &[usize]) -> Result<BTreeMap<String, String>> {
    let mut caches = BTreeMap::new();
    for cpu in cpus {
        // Cache indexes are contiguous; x86 has four or five.
        for index in 0..8 {
            let dir = format!("/sys/devices/system/cpu/cpu{cpu}/cache/index{index}");
            let Ok(level) = fs::read_to_string(format!("{dir}/level")) else {
                break;
            };
            if level.trim() == "3" {
                let shared = fs::read_to_string(format!("{dir}/shared_cpu_list"))?;
                let size = fs::read_to_string(format!("{dir}/size"))?;
                caches.insert(shared.trim().to_owned(), size.trim().to_owned());
            }
        }
    }
    Ok(caches)
}

fn write(path: Option<&Path>, record: &Value) -> Result<()> {
    let mut data = serde_json::to_string_pretty(record)?;
    data.push('\n');
    match path {
        Some(path) => fs::File::create_new(path)?.write_all(data.as_bytes())?,
        None => std::io::stdout().write_all(data.as_bytes())?,
    }
    Ok(())
}

/// The part of a record that a comparison reads.
#[derive(Deserialize)]
struct Record {
    schema: u32,
    settings: BTreeMap<String, String>,
    cases: Vec<Recorded>,
}

#[derive(Deserialize)]
struct Recorded {
    median_ops_per_sec: f64,
    runs: Vec<Run>,
}

#[derive(Deserialize)]
struct Run {
    mode: String,
    shape: String,
    bytes: u64,
    requests: u64,
    concurrency: u64,
    workers: u64,
    stream: bool,
    cold: bool,
    delay_ms: u64,
    scheduled_rps: u64,
    settle_seconds: u64,
    total_us: Latency,
}

#[derive(Deserialize)]
struct Latency {
    p99: f64,
}

impl Recorded {
    /// Everything that must match for two cases to be comparable.
    fn workload(&self) -> Result<impl PartialEq + Debug> {
        let run = self.runs.first().context("case without runs")?;
        Ok((
            &run.mode,
            &run.shape,
            run.bytes,
            run.requests,
            run.concurrency,
            run.workers,
            run.stream,
            run.cold,
            run.delay_ms,
            run.scheduled_rps,
            run.settle_seconds,
        ))
    }

    fn p99(&self) -> Result<f64> {
        tool::median(self.runs.iter().map(|run| run.total_us.p99).collect())
    }
}

fn read(path: &Path) -> Result<Record> {
    let data = fs::read(path).with_context(|| format!("reading {}", path.display()))?;
    serde_json::from_slice(&data).with_context(|| format!("parsing {}", path.display()))
}

fn compare(previous: &Record, current: &Record, tolerance: f64) -> Result<()> {
    ensure!(
        previous.schema == current.schema && previous.settings == current.settings,
        "incompatible benchmark settings"
    );
    ensure!(
        previous.cases.len() == current.cases.len(),
        "incompatible benchmark matrix"
    );
    let mut regressions = Vec::new();
    for (old, new) in previous.cases.iter().zip(&current.cases) {
        let workload = new.workload()?;
        ensure!(
            old.workload()? == workload,
            "incompatible benchmark workloads"
        );
        if new.median_ops_per_sec < old.median_ops_per_sec * (1.0 - tolerance)
            || new.p99()? > old.p99()? * (1.0 + tolerance)
        {
            regressions.push(format!("{workload:?}"));
        }
    }
    ensure!(
        regressions.is_empty(),
        "regressions: {}",
        regressions.join(", ")
    );
    Ok(())
}
