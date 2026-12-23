//! `codegen`: builds Zen 5 native, PGO and BOLT variants of this harness under `target/baseline`
//! and compares their throughput with the running binary. The service binary is never touched.

use crate::tool;
use anyhow::{Context, Result, ensure};
use clap::{ArgMatches, Command, arg, value_parser};
use serde::Deserialize;
use serde_json::{Map, json};
use std::{
    env,
    ffi::OsString,
    fs,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};

const ROOT: &str = env!("CARGO_MANIFEST_DIR");
const LIMIT: Duration = Duration::from_secs(80);

pub fn command() -> Command {
    Command::new("codegen")
        .about("Build and compare isolated Zen 5 variants of this harness")
        .arg(arg!(--smoke "Short training and one comparison per variant"))
        .arg(arg!(--"stock-only" "Exercise the comparison driver without recompiling"))
        .arg(
            arg!(--"resume-bolt" <DIR> "Reuse the native and PGO builds of an earlier run")
                .value_parser(value_parser!(PathBuf)),
        )
}

pub async fn run(args: &ArgMatches) -> Result<()> {
    let smoke = args.get_flag("smoke");
    let cases = cases(smoke);
    let mut variants = vec![("stock", env::current_exe()?)];
    if !args.get_flag("stock-only") {
        let resume = args.get_one::<PathBuf>("resume-bolt").map(PathBuf::as_path);
        variants.extend(optimised(resume, &cases, smoke).await?);
    }
    let rounds = if smoke { 1 } else { 6 };
    for case in &cases {
        report(case, &variants, rounds).await?;
    }
    Ok(())
}

/// Harness arguments used both to train the profile and to compare the variants.
fn cases(smoke: bool) -> Vec<Vec<&'static str>> {
    let core = if smoke { "64" } else { "4096" };
    let http = if smoke { "8" } else { "256" };
    [("core", core), ("http", http)]
        .into_iter()
        .flat_map(|(mode, requests)| {
            let plain = vec!["--mode", mode, "--requests", requests, "--concurrency", "4"];
            let stream = [plain.as_slice(), &["--stream"]].concat();
            [plain, stream]
        })
        .collect()
}

/// The native, PGO and BOLT builds; `resume` reuses the first two from an earlier run.
async fn optimised(
    resume: Option<&Path>,
    cases: &[Vec<&str>],
    smoke: bool,
) -> Result<[(&'static str, PathBuf); 3]> {
    let version = tool::text(tool::niced("rustc").arg("-vV")).await?;
    let host = version
        .lines()
        .find_map(|line| line.strip_prefix("host: "))
        .context("rustc -vV names no host")?;
    let target = Path::new(ROOT).join("target/baseline");
    let work = match resume {
        Some(dir) => {
            let work = fs::canonicalize(dir)?;
            let named = work
                .file_name()
                .is_some_and(|name| name.to_string_lossy().starts_with("codegen-"));
            ensure!(
                named && work.parent() == Some(fs::canonicalize(&target)?.as_path()),
                "expected a codegen-* directory under target/baseline"
            );
            work
        }
        None => target.join(format!(
            "codegen-{}-{}",
            chrono::Utc::now().format("%Y%m%dT%H%M%S"),
            std::process::id()
        )),
    };
    if resume.is_none() {
        train(&work, host, cases).await?;
    }
    let native = binary(&work.join("native"), host);
    let pgo = binary(&work.join("pgo"), host);
    let bolted = bolt(&work, &pgo, smoke).await?;
    Ok([("native", native), ("pgo", pgo), ("bolt", bolted)])
}

fn binary(dir: &Path, host: &str) -> PathBuf {
    dir.join(host).join("release/examples/baseline")
}

async fn build(dir: &Path, host: &str, flags: &[String]) -> Result<()> {
    let rustflags = std::iter::once("-Ctarget-cpu=znver5")
        .chain(flags.iter().map(String::as_str))
        .collect::<Vec<_>>()
        .join("\x1f");
    let mut command = tool::niced("cargo");
    command
        .current_dir(ROOT)
        .args(["build", "--release", "--example", "baseline"])
        .args(["--features", "avx512", "--locked", "--offline", "-j2"])
        .args(["--target", host, "--target-dir"])
        .arg(dir)
        .env("CARGO_ENCODED_RUSTFLAGS", rustflags);
    tool::status(&mut command).await
}

/// Build the native variant, then a PGO variant trained on `cases`.
async fn train(work: &Path, host: &str, cases: &[Vec<&str>]) -> Result<()> {
    let sysroot = tool::text(tool::niced("rustc").args(["--print", "sysroot"])).await?;
    let profdata = Path::new(&sysroot)
        .join("lib/rustlib")
        .join(host)
        .join("bin/llvm-profdata");
    let raw = work.join("raw");
    fs::create_dir_all(&raw)?;
    build(&work.join("native"), host, &[]).await?;
    let generate = format!("-Cprofile-generate={}", raw.display());
    build(&work.join("train"), host, &[generate]).await?;
    let training = binary(&work.join("train"), host);
    for case in cases {
        let mut command = tool::niced(&training);
        command
            .args(case)
            .env("LLVM_PROFILE_FILE", raw.join("%m-%p.profraw"));
        tool::within(LIMIT, tool::output(&mut command)).await?;
    }
    let merged = work.join("merged.profdata");
    let mut merge = tool::niced(profdata);
    merge.arg("merge").arg("-o").arg(&merged).arg(&raw);
    tool::status(&mut merge).await?;
    let flags = [
        format!("-Cprofile-use={}", merged.display()),
        "-Clink-arg=-Wl,--emit-relocs".to_owned(),
    ];
    build(&work.join("pgo"), host, &flags).await
}

/// BOLT needs branch samples from this exact linked PGO binary, not from stock.
async fn bolt(work: &Path, pgo: &Path, smoke: bool) -> Result<PathBuf> {
    let trace = work.join("branch.perf");
    let data = work.join("bolt.fdata");
    let bolted = work.join("baseline.bolt");
    let requests = if smoke { "256" } else { "4096" };
    let mut record = tool::niced("perf");
    record
        .args([
            "record", "-e", "cycles:u", "-j", "any,u", "-F", "4000", "-o",
        ])
        .arg(&trace)
        .arg("--")
        .arg(pgo)
        .args(["--mode", "http", "--stream", "--requests", requests])
        .args(["--concurrency", "16"])
        .stdout(Stdio::null());
    tool::within(LIMIT, tool::status(&mut record)).await?;
    let mut convert = tool::niced("perf2bolt");
    convert.arg(pgo).arg("-p").arg(&trace).arg("-o").arg(&data);
    tool::status(convert.stdout(Stdio::null())).await?;
    ensure!(fs::metadata(&data)?.len() > 0, "empty BOLT profile");
    let mut profile = OsString::from("--data=");
    profile.push(&data);
    let mut optimise = tool::niced("llvm-bolt");
    optimise
        .arg(pgo)
        .arg(profile)
        .args(["--reorder-blocks=ext-tsp", "--reorder-functions=hfsort+"])
        .args(["--split-functions", "--split-all-cold", "-o"])
        .arg(&bolted)
        .stdout(Stdio::null());
    tool::status(&mut optimise).await?;
    Ok(bolted)
}

async fn rate(binary: &Path, case: &[&str]) -> Result<f64> {
    #[derive(Deserialize)]
    struct Measured {
        ops_per_sec: f64,
    }
    let mut command = tool::niced(binary);
    command.args(case);
    let output = tool::within(LIMIT, tool::output(&mut command)).await?;
    Ok(serde_json::from_slice::<Measured>(&output.stdout)?.ops_per_sec)
}

async fn report(case: &[&str], variants: &[(&str, PathBuf)], rounds: usize) -> Result<()> {
    let mut rates: Vec<Vec<f64>> = variants.iter().map(|_| Vec::new()).collect();
    for round in 0..rounds {
        let mut order: Vec<_> = variants.iter().zip(&mut rates).collect();
        // Alternate the order so that drift does not favour one variant.
        if round % 2 == 1 {
            order.reverse();
        }
        for ((_, binary), rates) in order {
            rates.push(rate(binary, case).await?);
        }
    }
    let medians = variants
        .iter()
        .zip(rates)
        .map(|((name, _), rates)| Ok(((*name).to_owned(), tool::median(rates)?.into())))
        .collect::<Result<Map<_, _>>>()?;
    println!("{}", json!({"case": case, "median_ops_per_sec": medians}));
    Ok(())
}
