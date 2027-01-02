#![forbid(unsafe_code)]
#![deny(clippy::print_stderr)]
mod diagnose;
mod markets;
mod workflow;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use ai_deals_core::domain::BASELINE_MODEL;
use anyhow::{Context, Result, bail, ensure};
use benchmark::slug;
use billion_token_router::benchmark;
use billion_token_router::elog;
use billion_token_router::net::{PAGE_TIMEOUT, SCAN_CONCURRENCY, client, get, load, save};
use billion_token_router::plan::SCORE_CREDIT;
use billion_token_router::policy;
use billion_token_router::scrub;
use billion_token_router::serve;
use billion_token_router::{FLOOR, LUNA, SOURCES, TARGETS, beats_local};
use chrono::{Local, Utc};
use clap::{ArgGroup, arg};
use futures_util::{FutureExt, StreamExt, future::BoxFuture, stream};
use markets::{FEEDS, Price, Quote, SI};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    env, fs,
    io::{self, IsTerminal},
    panic::AssertUnwindSafe,
    path::{Path, PathBuf},
    process::{Command, ExitCode},
    sync::Arc,
    time::Duration,
};

#[cfg(unix)]
use std::os::unix::{fs::DirBuilderExt, process::CommandExt};

const LOCK_ATTEMPTS: usize = 240;
const LOCK_POLL_MS: u64 = 250;

const HOT: [&str; 7] = [
    "deepseek-v4.1-flash-1214",
    "glm-5.4",
    "kimi-k3.1-pro",
    "gpt-6.2-sol",
    "gpt-6.1-sol",
    "gpt-6-sol",
    "minimax-m4",
];
type Active = BTreeMap<String, Price>;
type Updates = tokio::sync::watch::Sender<Arc<benchmark::Benchmarks>>;

#[derive(Serialize, Deserialize)]
struct Deal {
    #[serde(flatten)]
    quote: Quote,
    score: f64,
    effort: String,
}
#[derive(Default, Serialize, Deserialize)]
struct Snapshot {
    checked: String,
    deals: BTreeMap<String, Deal>,
    above_limit: BTreeMap<String, Price>,
    errors: Vec<String>,
    #[serde(default)]
    capacity: BTreeMap<String, u64>,
}
#[derive(Default)]
struct Scan {
    snapshot: Snapshot,
    failed: BTreeSet<String>,
    books: BTreeSet<String>,
    text: BTreeSet<String>,
    quotes: BTreeMap<String, Quote>,
}

fn retain_candidates_on_failure(
    source: &str,
    text: &mut BTreeSet<String>,
    cache: &benchmark::Benchmarks,
) {
    // Targets have no venue attribution. Requalify the union against current scores.
    if matches!(source, "surplus" | "unused") {
        text.extend(cache.targets().iter().cloned());
    }
}

fn fetch_feed(
    http: Client,
    src: String,
    url: String,
) -> BoxFuture<'static, (String, Result<markets::Listings>)> {
    Box::pin(async move {
        let result = markets::fetch(&http, &src, &url).await;
        (src, result)
    })
}

impl Scan {
    async fn collect(&mut self, http: &Client, previous: &Active, cache: &benchmark::Benchmarks) {
        self.books.extend(HOT.map(String::from));
        self.books.extend(
            previous
                .keys()
                .filter_map(|s| s.strip_prefix("surplus/"))
                .map(String::from),
        );
        let http = http.clone();
        let mut feeds = stream::iter(FEEDS)
            .map(move |(src, url)| fetch_feed(http.clone(), src.to_owned(), url.to_owned()))
            .buffered(SCAN_CONCURRENCY);
        while let Some((source, result)) = feeds.next().await {
            match result {
                Ok(list) => {
                    self.books.extend(list.books);
                    self.text.extend(list.text);
                    self.quotes.extend(
                        list.offers
                            .into_iter()
                            .map(|(id, q)| (format!("{source}/{id}"), q)),
                    );
                }
                Err(e) => {
                    self.snapshot
                        .errors
                        .push(scrub::line(&format!("{source}: {e:#}")));
                    retain_candidates_on_failure(&source, &mut self.text, cache);
                    let prefix = format!("{source}/");
                    self.failed
                        .extend(previous.keys().filter(|s| s.starts_with(&prefix)).cloned());
                }
            }
        }
    }
    async fn check_books(&mut self, http: &Client, bench: &benchmark::Benchmarks) {
        let eligible: Vec<String> = self
            .books
            .iter()
            .filter(|id| bench.qualify(id).is_some())
            .cloned()
            .collect();
        let mut results = stream::iter(eligible)
            .map(|id| async move {
                let result = get(http, &format!("{SI}/{id}")).await.and_then(|page| {
                    markets::book(&id, str::from_utf8(&page)?, Utc::now().timestamp_millis())
                });
                (id, result)
            })
            .buffered(SCAN_CONCURRENCY);
        while let Some((id, result)) = results.next().await {
            let key = format!("surplus/{id}");
            match result {
                Ok(quote) => {
                    self.failed.remove(&key);
                    if let Some(q) = quote {
                        self.quotes.insert(key, q);
                    }
                }
                Err(e) => {
                    self.snapshot
                        .errors
                        .push(scrub::line(&format!("{id}: {e:#}")));
                    self.failed.insert(key);
                }
            }
        }
    }
    async fn run(
        http: &Client,
        previous: &Active,
        cache: benchmark::Benchmarks,
        updates: Option<&Updates>,
    ) -> Result<(Self, Option<Arc<benchmark::Benchmarks>>)> {
        let mut scan = Scan::default();
        scan.collect(http, previous, &cache).await;
        let keys = scan
            .books
            .iter()
            .map(|m| slug(m))
            .chain(scan.quotes.values().map(|q| slug(&q.identity)))
            .chain([slug(BASELINE_MODEL), slug(LUNA)])
            .chain(TARGETS.iter().map(|m| slug(m)))
            .chain(scan.text.iter().map(|m| slug(m)))
            .collect();
        let (bench, changed) = benchmark::lookup(
            http,
            cache,
            keys,
            &scan.text,
            false,
            &mut scan.snapshot.errors,
        )
        .await?;
        let local = bench.local_score()?;
        bench.validate(Utc::now().timestamp_millis())?;
        let bench = Arc::new(bench);
        if let Some(tx) = updates {
            tx.send_replace(Arc::clone(&bench));
        }
        scan.check_books(http, &bench).await;
        for (id, quote) in std::mem::take(&mut scan.quotes) {
            if let Some((provider, model)) = id.split_once('/')
                && let Some(source) = billion_token_router::source(model)
                && provider == source.provider
                && let Some(price) = quote.price.micros()
            {
                scan.snapshot.capacity.insert(model.to_owned(), price);
            }
            match classify_quote(&quote, &bench, local) {
                QuoteClass::Deal { score, effort } => {
                    scan.snapshot.deals.insert(
                        id,
                        Deal {
                            quote,
                            score,
                            effort,
                        },
                    );
                }
                QuoteClass::AboveLimit => {
                    scan.snapshot
                        .above_limit
                        .insert(quote.identity, quote.price);
                }
                QuoteClass::Skip => {}
            }
        }
        scan.snapshot.checked = Local::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, false);
        Ok((scan, changed.then_some(bench)))
    }
    fn notify(&self, dir: &Path, previous: Active) -> Result<()> {
        save(dir, "offers.json", &self.snapshot)?;
        let (active, notified) = notify_split(&self.snapshot.deals, &previous, &self.failed);
        let mut lines: Vec<String> = notified
            .iter()
            .map(|(id, deal)| {
                format!(
                    "{id} · AA {:.2} · {}/M · {}",
                    deal.score, deal.quote.price, deal.quote.route
                )
            })
            .collect();
        if !lines.is_empty() {
            lines.push("Run billion-token-router --status for access details.".into());
            desktop_notify(
                &format!("Artificial Analysis ≥ {FLOOR} · up to 5¢/M output"),
                &lines.join("\n"),
            )?;
        }
        save(dir, "notified.json", &active)
    }
}
fn key_for(source: &str) -> Option<&'static str> {
    match source {
        "deals-pool" => Some("AISURPLUS_API_KEY"),
        "deals-harbor" => Some("TOKEN_HARBOR_API_KEY"),
        _ => SOURCES.iter().find(|s| s.provider == source).map(|s| s.key),
    }
}
fn missing_key(id: &str) -> Option<&'static str> {
    key_for(id.split_once('/')?.0).filter(|k| env::var_os(k).is_none_or(|v| v.is_empty()))
}
enum QuoteClass {
    Deal { score: f64, effort: String },
    AboveLimit,
    Skip,
}
fn classify_quote(quote: &Quote, bench: &benchmark::Benchmarks, local: f64) -> QuoteClass {
    let Some(entry) = bench
        .qualify(&quote.identity)
        .filter(|s| beats_local(s.score, local))
    else {
        return QuoteClass::Skip;
    };
    if quote.price.affordable() {
        QuoteClass::Deal {
            score: entry.score,
            effort: entry.effort.clone(),
        }
    } else if HOT.contains(&quote.identity.as_str()) {
        QuoteClass::AboveLimit
    } else {
        QuoteClass::Skip
    }
}
fn notify_split<'a>(
    deals: &'a BTreeMap<String, Deal>,
    previous: &Active,
    failed: &BTreeSet<String>,
) -> (Active, Vec<(&'a String, &'a Deal)>) {
    let mut active = Active::new();
    let mut notified = Vec::new();
    for (id, deal) in deals {
        let price = &deal.quote.price;
        if let Some(old) = previous.get(id).filter(|old| !price.dropped(old)) {
            active.insert(id.clone(), old.clone());
        } else {
            notified.push((id, deal));
            active.insert(id.clone(), price.clone());
        }
    }
    for (id, price) in previous {
        if failed.contains(id) {
            active.entry(id.clone()).or_insert(price.clone());
        }
    }
    (active, notified)
}
fn catalog_entry<'a>(catalog: &'a Value, id: &str) -> Result<&'a Value> {
    catalog["models"]
        .as_array()
        .context("invalid OMP catalog")?
        .iter()
        .find(|m| m["selector"] == id)
        .context("exact selector not available in OMP; check provider login and registration")
}
fn launch_args(id: &str, effort_raw: &str, entry: &Value) -> Result<Vec<String>> {
    let effort = effort_raw
        .split(',')
        .next()
        .context("missing effort")?
        .trim()
        .to_ascii_lowercase();
    let mut args = vec!["--model".to_string(), id.to_string()];
    if effort != "default" {
        ensure!(
            entry["thinking"]
                .as_array()
                .is_some_and(|a| a.iter().any(|e| e == &effort)),
            "OMP does not list the measured effort {effort} for {id}"
        );
        args.extend(["--thinking".to_string(), effort]);
    }
    Ok(args)
}
impl Snapshot {
    fn display(&self) {
        println!(
            "{} | ≤ $0.05 / 1M output | Artificial Analysis ≥ {FLOOR} (best measured effort)",
            self.checked
        );
        let mut deals: Vec<_> = self.deals.iter().collect();
        deals.sort_by(|(_, a), (_, b)| {
            b.score
                .total_cmp(&a.score)
                .then_with(|| a.quote.price.cmp(&b.quote.price))
        });
        for (id, d) in deals {
            let access = missing_key(id).map_or_else(String::new, |k| format!(" · needs {k}"));
            println!(
                "{}  {id}  AA {:.2} ({})  {}{access}\n  {}",
                d.quote.price, d.score, d.effort, d.quote.route, d.quote.url
            );
        }
        if self.deals.is_empty() {
            println!("No qualifying quotes found.");
        } else {
            println!(
                "Launch: billion-token-router --use PROVIDER/MODEL  |  Quotes are not billing guarantees."
            );
        }
        for (id, price) in &self.above_limit {
            println!("Over budget: surplus/{id} {price}");
        }
        println!("{SCORE_CREDIT}");
        for error in &self.errors {
            elog!("Warning: {error}");
        }
    }
    fn launch(&self, id: &str, start: bool) -> Result<()> {
        let deal = self
            .deals
            .get(id)
            .context("no qualifying live offer for this exact selector; no model launched")?;
        if let Some(key) = missing_key(id) {
            bail!("set {key} for this provider; no request sent");
        }
        let (source, _) = id.split_once('/').context("expected provider/model")?;
        let mut catalog = Command::new("omp");
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            const CREATE_NO_WINDOW: u32 = 0x08000000;
            catalog.creation_flags(CREATE_NO_WINDOW);
        }
        let output = catalog.args(["models", source, "--json"]).output()?;
        ensure!(output.status.success(), "OMP catalog unavailable");
        let catalog: Value = serde_json::from_slice(&output.stdout)?;
        let entry = catalog_entry(&catalog, id)?;
        let args = launch_args(id, &deal.effort, entry)?;
        println!("omp {}", args.join(" "));
        if start {
            ensure!(
                io::stdin().is_terminal() && io::stdout().is_terminal(),
                "--use requires a terminal; try --check"
            );
            return Err(exec_omp(&args).into());
        }
        Ok(())
    }
}
fn desktop_notify(title: &str, body: &str) -> Result<()> {
    notify_rust::Notification::new()
        .appname("Billion Token Router")
        .summary(title)
        .body(body)
        .timeout(Duration::from_secs(20))
        .show()
        .map_err(|error| anyhow::anyhow!("desktop notification: {error}"))?;
    Ok(())
}

async fn acquire_lock(dir: &Path) -> Result<fs::File> {
    let lock = tokio::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .open(dir.join("scan.lock"))
        .await?
        .into_std()
        .await;
    for _ in 0..LOCK_ATTEMPTS {
        match lock.try_lock() {
            Ok(()) => return Ok(lock),
            Err(fs::TryLockError::WouldBlock) => {
                tokio::time::sleep(Duration::from_millis(LOCK_POLL_MS)).await
            }
            Err(fs::TryLockError::Error(e)) => return Err(e.into()),
        }
    }
    bail!(
        "timed out waiting for scan.lock after {}s",
        (LOCK_ATTEMPTS as u64 * LOCK_POLL_MS) / 1000
    )
}

async fn reload_policy(dir: &Path) -> Result<()> {
    let dir = dir.to_owned();
    tokio::task::spawn_blocking(move || policy::reload(&dir)).await?
}

async fn reload_benchmarks(dir: &Path, updates: &Updates) -> Result<(usize, usize)> {
    let dir = dir.to_owned();
    let scores = tokio::task::spawn_blocking(move || -> Result<benchmark::Benchmarks> {
        let scores: benchmark::Benchmarks = load(&dir, "benchmarks.json")?;
        scores.validate(Utc::now().timestamp_millis())?;
        Ok(scores)
    })
    .await??;
    let targets = scores.targets().len();
    let scored = scores.scored_count();
    updates.send_replace(Arc::new(scores));
    Ok((targets, scored))
}

struct OpenedRefresh {
    job: workflow::Job,
    dir: PathBuf,
    cache: benchmark::Benchmarks,
    catalog: Option<BTreeSet<String>>,
    scores: Option<benchmark::Benchmarks>,
}

async fn open_refresh(dir: &Path) -> Result<OpenedRefresh> {
    let dir = dir.to_owned();
    tokio::task::spawn_blocking(move || -> Result<OpenedRefresh> {
        let job = workflow::Job::open(&dir)?;
        let catalog = job.catalog()?;
        let scores = job.scores()?;
        let cache = load(&dir, "benchmarks.json")?;
        Ok(OpenedRefresh {
            job,
            dir,
            cache,
            catalog,
            scores,
        })
    })
    .await?
}

async fn refresh_catalog(
    http: &Client,
    job: workflow::Job,
    cache: &benchmark::Benchmarks,
    checkpoint: Option<BTreeSet<String>>,
    scores_ready: bool,
) -> Result<(workflow::Job, BTreeSet<String>)> {
    if scores_ready {
        return Ok((job, checkpoint.unwrap_or_default()));
    }
    if let Some(text) = checkpoint {
        return Ok((job, text));
    }
    let (surplus, unused) = tokio::join!(
        markets::fetch(http, "surplus", SI),
        markets::fetch(http, "unused", markets::UNUSED),
    );
    let mut text = BTreeSet::new();
    for (venue, result) in [("surplus", surplus), ("unused", unused)] {
        match result {
            Ok(list) => text.extend(list.text),
            Err(e) => {
                retain_candidates_on_failure(venue, &mut text, cache);
                elog!("Warning: {venue} catalog refresh failed: {e:#}");
            }
        }
    }
    tokio::task::spawn_blocking(move || -> Result<_> {
        job.save_catalog(&text)?;
        Ok((job, text))
    })
    .await?
}

async fn refresh_scores(
    http: &Client,
    job: workflow::Job,
    cache: benchmark::Benchmarks,
    text: &BTreeSet<String>,
    checkpoint: Option<benchmark::Benchmarks>,
) -> Result<(workflow::Job, benchmark::Benchmarks, bool, Vec<String>)> {
    if let Some(bench) = checkpoint {
        bench.validate(Utc::now().timestamp_millis())?;
        return Ok((job, bench, true, Vec::new()));
    }
    let keys: BTreeSet<String> = [slug(BASELINE_MODEL), slug(LUNA)]
        .into_iter()
        .chain(TARGETS.iter().map(|m| slug(m)))
        .chain(cache.targets().iter().map(|m| slug(m)))
        .chain(text.iter().map(|m| slug(m)))
        .collect();
    let mut errors = Vec::new();
    let (bench, changed) = benchmark::lookup(http, cache, keys, text, true, &mut errors).await?;
    bench.validate(Utc::now().timestamp_millis())?;
    tokio::task::spawn_blocking(move || -> Result<_> {
        job.save_scores(&bench)?;
        Ok((job, bench, changed, errors))
    })
    .await?
}

async fn commit_refresh(
    job: workflow::Job,
    dir: &Path,
    bench: benchmark::Benchmarks,
    changed: bool,
) -> Result<()> {
    let dir = dir.to_owned();
    tokio::task::spawn_blocking(move || -> Result<()> {
        if changed {
            save(&dir, "benchmarks.json", &bench)?;
        }
        let persisted: benchmark::Benchmarks = load(&dir, "benchmarks.json")?;
        persisted.validate(Utc::now().timestamp_millis())?;
        ensure!(
            serde_json::to_value(&persisted)? == serde_json::to_value(&bench)?,
            "benchmarks.json readback differs from the refreshed scores"
        );
        job.finish()
    })
    .await?
}

async fn refresh_once(http: &Client, dir: &Path) -> Result<()> {
    let OpenedRefresh {
        job,
        dir,
        cache,
        catalog,
        scores,
    } = open_refresh(dir).await?;
    let scores_ready = scores.is_some();
    let (job, text) = refresh_catalog(http, job, &cache, catalog, scores_ready).await?;
    let (job, bench, changed, errors) = refresh_scores(http, job, cache, &text, scores).await?;
    let local = bench.local_score()?;
    let scored = bench.scored_count();
    let targets = bench.targets().len();
    commit_refresh(job, &dir, bench, changed).await?;
    for warning in errors {
        elog!("Warning: {warning}");
    }
    println!(
        "Refreshed benchmarks: {scored} scored models, {targets} tracked text targets (local baseline AA {local:.2})\n{SCORE_CREDIT}"
    );
    Ok(())
}

async fn scan_once(
    http: &Client,
    dir: &Path,
    notify: bool,
    updates: Option<&Updates>,
) -> Result<Snapshot> {
    let lock = acquire_lock(dir).await?;
    let dir = dir.to_owned();
    let (dir, previous, cache) = tokio::task::spawn_blocking(move || -> Result<_> {
        let previous = load(&dir, "notified.json")?;
        let cache = load(&dir, "benchmarks.json")?;
        Ok((dir, previous, cache))
    })
    .await??;
    let (scan, changed) = Scan::run(http, &previous, cache, updates).await?;
    if updates.is_none() {
        scan.snapshot.display();
    }
    tokio::task::spawn_blocking(move || {
        let _lock = lock;
        if let Some(scores) = changed {
            save(&dir, "benchmarks.json", scores.as_ref())?;
        }
        if notify {
            scan.notify(&dir, previous)?;
        }
        Ok(scan.snapshot)
    })
    .await?
}

#[cfg(unix)]
async fn next_hup(hup: &mut Option<tokio::signal::unix::Signal>) -> Option<()> {
    match hup.as_mut() {
        Some(signal) => signal.recv().await,
        None => std::future::pending().await,
    }
}

async fn supervised_scan(http: Client, dir: PathBuf, updates: Updates) {
    let (restarts, mut restart_rx) =
        tokio::sync::mpsc::channel::<tokio::sync::oneshot::Sender<()>>(1);
    let supervisor = billion_token_router::actors::supervise("scan", move || {
        let restarts = restarts.clone();
        async move {
            let (done, completion) = tokio::sync::oneshot::channel();
            if restarts.send(done).await.is_err() {
                return;
            }
            let _ = completion.await;
        }
    });
    let driver = async move {
        while let Some(mut done) = restart_rx.recv().await {
            #[cfg(unix)]
            let hup = match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()) {
                Ok(hup) => hup,
                Err(e) => {
                    elog!("billion-token-router: could not register scan HUP handler: {e}");
                    let _ = done.send(());
                    continue;
                }
            };
            let scan = AssertUnwindSafe(scan_loop(
                http.clone(),
                dir.clone(),
                updates.clone(),
                #[cfg(unix)]
                hup,
            ))
            .catch_unwind();
            tokio::pin!(scan);
            let completed = tokio::select! {
                result = &mut scan => {
                    if result.is_err() {
                        elog!("billion-token-router: scan panicked; restarting");
                    }
                    true
                }
                _ = done.closed() => false,
            };
            if completed {
                let _ = done.send(());
            }
        }
    };
    tokio::select! {
        _ = supervisor => {}
        _ = driver => {}
    }
}

async fn scan_loop(
    http: Client,
    dir: PathBuf,
    updates: Updates,
    #[cfg(unix)] hup: tokio::signal::unix::Signal,
) {
    #[cfg(unix)]
    let mut hup = Some(hup);
    let mut ticks = tokio::time::interval(Duration::from_secs(300));
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        #[cfg(unix)]
        tokio::select! {
            _ = ticks.tick() => {
                match scan_once(&http, &dir, true, Some(&updates)).await {
                    Ok(snapshot) => {
                        for warning in snapshot.errors {
                            elog!("billion-token-router: scan: {warning}");
                        }
                    }
                    Err(e) => elog!("billion-token-router: scan failed: {e:#}"),
                }
            }
            sig = next_hup(&mut hup) => {
                if sig.is_none() {
                    hup = None;
                    continue;
                }
                if let Err(e) = reload_policy(&dir).await {
                    elog!("billion-token-router: policy reload rejected (keeping current policy): {e:#}");
                }
                match reload_benchmarks(&dir, &updates).await {
                    Ok((targets, scored)) => {
                        elog!("billion-token-router: live-reloaded {targets} tracked targets ({scored} scored models)");
                    }
                    Err(e) => {
                        elog!("billion-token-router: live reload rejected (keeping current routing table): {e:#}");
                    }
                }
            }
        }
        #[cfg(not(unix))]
        {
            ticks.tick().await;
            match scan_once(&http, &dir, true, Some(&updates)).await {
                Ok(snapshot) => {
                    for warning in snapshot.errors {
                        elog!("billion-token-router: scan: {warning}");
                    }
                }
                Err(e) => elog!("billion-token-router: scan failed: {e:#}"),
            }
        }
    }
}
fn exec_omp(args: &[String]) -> io::Error {
    #[cfg(unix)]
    return Command::new("omp").args(args).exec();
    #[cfg(not(unix))]
    match Command::new("omp").args(args).status() {
        Ok(status) => io::Error::other(format!("omp exited with {status}")),
        Err(error) => error,
    }
}
fn state_dir() -> Result<PathBuf> {
    #[cfg(any(windows, target_os = "macos"))]
    let base = dirs::data_dir();
    #[cfg(all(unix, not(target_os = "macos")))]
    let base = dirs::state_dir();
    let dir = base
        .context("missing state directory")?
        .join("billion-token-router");
    #[cfg(unix)]
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&dir)?;
    #[cfg(not(unix))]
    fs::DirBuilder::new().recursive(true).create(&dir)?;
    Ok(dir)
}
fn cli() -> clap::Command {
    let client_actions = [
        "route",
        "metrics",
        "status",
        "notify",
        "refresh",
        "check",
        "use",
        "doctor",
        "explain",
        "history",
        "issues",
        "context-report",
        "venue-report",
    ];
    clap::Command::new("billion-token-router")
        .about("Scan live deals (AA ≥ 35, at most $0.05/M output) or run the OMP router")
        .arg(arg!(--serve "Serve the router on 127.0.0.1:11400"))
        .arg(arg!(--supervise "Supervise the router on 127.0.0.1:11400"))
        .arg(arg!(--"no-local" "Disable GPU fallback and explicit local requests")
            .requires("service").conflicts_with_all(client_actions))
        .arg(arg!(--"redact-pii" "Also redact emails, phone numbers, IP addresses and card numbers")
            .requires("service").conflicts_with_all(client_actions))
        .arg(arg!(--route "Show the live routing plan, capacity and spend"))
        .arg(arg!(--metrics "Print live router metrics as JSON (spend in microdollars)"))
        .arg(arg!(--status "Show the last scheduled scan"))
        .arg(arg!(--notify "Update the scan snapshot and notify on new or improved deals"))
        .arg(arg!(--refresh "Refresh benchmark scores and tracked text-only model list"))
        .arg(arg!(--check <SELECTOR> "Verify live eligibility and OMP registration for PROVIDER/MODEL"))
        .arg(arg!(--"use" <SELECTOR> "Start OMP after checking PROVIDER/MODEL"))
        .arg(arg!(--doctor "Check local router status and diagnostics health"))
        .arg(arg!(--explain <REQUEST> "Explain a retained request timeline (PID:ID)"))
        .arg(arg!(--history <KIND> "Print diagnostics history as pretty JSON")
            .value_parser(["requests", "metrics", "health"]))
        .arg(arg!(--issues "Summarize queue pressure, delays, throttles and context calibration"))
        .arg(arg!(--"context-report" "Summarize retained context calibration and limits"))
        .arg(arg!(--"venue-report" "Summarize retained venue outcomes and throttles"))
        .group(ArgGroup::new("service").args(["serve", "supervise"]))
        .group(ArgGroup::new("action").args(["serve", "supervise"]).args(client_actions))
}

fn main() -> ExitCode {
    scrub::scrub_panics();
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            elog!("Error: {e:?}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<()> {
    let args = cli().get_matches();
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
    };
    if args.get_flag("doctor") {
        return runtime()?.block_on(diagnose::doctor());
    }
    if let Some(target) = args.get_one::<String>("explain") {
        let target = diagnose::Target::parse(target)?;
        return runtime()?.block_on(diagnose::explain(target));
    }
    if let Some(kind) = args.get_one::<String>("history") {
        return runtime()?.block_on(diagnose::history(kind));
    }
    if args.get_flag("issues") {
        return runtime()?.block_on(diagnose::issues());
    }
    if args.get_flag("context-report") {
        return runtime()?.block_on(diagnose::context_report());
    }
    if args.get_flag("venue-report") {
        return runtime()?.block_on(diagnose::venue_report());
    }
    let dir = state_dir()?;
    if args.get_flag("supervise") {
        return tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?
            .block_on(billion_token_router::supervisor::run(
                serve::ADDR,
                dir,
                args.get_flag("no-local"),
                args.get_flag("redact-pii"),
            ));
    }
    if args.get_flag("serve") {
        policy::reload(&dir)?;
        let redaction = if args.get_flag("redact-pii") {
            scrub::Policy::SecretsAndPii
        } else {
            scrub::Policy::Secrets
        };
        let scores = load(&dir, "benchmarks.json")?;
        let (updates, live) = tokio::sync::watch::channel(Arc::new(scores));
        let inference = client()
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        let scanner = client().build()?;
        return tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?
            .block_on(async move {
                serve::run(
                    serve::ADDR,
                    args.get_flag("no-local"),
                    redaction,
                    inference,
                    live,
                    supervised_scan(scanner, dir, updates),
                )
                .await
            });
    }
    let metrics = args.get_flag("metrics");
    if metrics || args.get_flag("route") {
        let http = client().timeout(PAGE_TIMEOUT).build()?;
        let path = if metrics { "status.json" } else { "status" };
        let page = runtime()?.block_on(get(&http, &format!("http://{}/{path}", serve::ADDR)))?;
        print!("{}", str::from_utf8(&page)?);
        if metrics {
            println!();
        }
        return Ok(());
    }
    if args.get_flag("status") {
        let snapshot: Snapshot = load(&dir, "offers.json")?;
        ensure!(!snapshot.checked.is_empty(), "no scheduled scan yet");
        snapshot.display();
        return Ok(());
    }
    if args.get_flag("refresh") {
        policy::reload(&dir)?;
        let http = client().timeout(PAGE_TIMEOUT).build()?;
        return runtime()?.block_on(refresh_once(&http, &dir));
    }
    let http = client().timeout(PAGE_TIMEOUT).build()?;
    let snapshot = runtime()?.block_on(scan_once(&http, &dir, args.get_flag("notify"), None))?;
    if let Some(id) = args.get_one::<String>("check") {
        return snapshot.launch(id, false);
    }
    if let Some(id) = args.get_one::<String>("use") {
        return snapshot.launch(id, true);
    }
    ensure!(
        snapshot.errors.is_empty(),
        "partial scan; see warnings above"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn partial_catalog_requalifies_previous_and_new_targets() -> Result<()> {
        let cache: benchmark::Benchmarks = serde_json::from_value(json!({
            "updated": 0, "scores": {}, "targets": ["prior-model", "weaker-model"]
        }))?;
        for source in ["surplus", "unused", "openrouter"] {
            let mut text = BTreeSet::from(["new-model".to_owned()]);
            retain_candidates_on_failure(source, &mut text, &cache);
            let mut current: benchmark::Benchmarks = serde_json::from_value(json!({
                "updated": 0,
                "scores": {
                    "qwen4-35b-a3b": {"name":"Qwen4 35B A3B (Max)","creator":"Alibaba","effort":"Max","score":30},
                    "prior-model": {"name":"Prior","creator":"Lab","effort":"Max","score":40},
                    "weaker-model": {"name":"Weaker","creator":"Lab","effort":"Max","score":29},
                    "new-model": {"name":"New","creator":"Lab","effort":"Max","score":41}
                }
            }))?;
            current.refresh_targets(&text)?;
            let mut expected = BTreeSet::from(["new-model".to_owned()]);
            if source != "openrouter" {
                expected.insert("prior-model".to_owned());
            }
            assert_eq!(current.targets(), &expected, "failed source: {source}");
        }
        Ok(())
    }

    #[test]
    fn service_policy_cannot_be_mistaken_for_a_scan_or_status_request() {
        for flags in [
            vec!["--no-local"],
            vec!["--redact-pii"],
            vec!["--status", "--redact-pii"],
            vec!["--serve", "--metrics"],
            vec!["--supervise", "--metrics"],
            vec!["--route", "--no-local"],
            vec!["--refresh", "--no-local"],
            vec!["--refresh", "--serve"],
            vec!["--refresh", "--supervise"],
            vec!["--serve", "--supervise"],
            vec!["--use", "provider/model", "--notify"],
            vec!["--check"],
            vec!["--doctor", "--serve"],
            vec!["--explain", "1:2", "--metrics"],
            vec!["--history", "health", "--no-local"],
            vec!["--history"],
            vec!["--history", "other"],
            vec!["--issues", "--serve"],
            vec!["--context-report", "--metrics"],
            vec!["--venue-report", "--no-local"],
        ] {
            assert!(
                cli()
                    .try_get_matches_from(
                        std::iter::once("billion-token-router").chain(flags.iter().copied())
                    )
                    .is_err(),
                "accepted invalid flags: {flags:?}"
            );
        }
        let refresh = cli()
            .try_get_matches_from(["billion-token-router", "--refresh"])
            .unwrap();
        assert!(refresh.get_flag("refresh"));
        let serve = cli()
            .try_get_matches_from(["billion-token-router", "--no-local", "--serve"])
            .unwrap();
        assert!(serve.get_flag("serve") && serve.get_flag("no-local"));
        let supervise = cli()
            .try_get_matches_from([
                "billion-token-router",
                "--supervise",
                "--no-local",
                "--redact-pii",
            ])
            .unwrap();
        assert!(
            supervise.get_flag("supervise")
                && supervise.get_flag("no-local")
                && supervise.get_flag("redact-pii")
        );
        let check = cli()
            .try_get_matches_from(["billion-token-router", "--check", "provider/model"])
            .unwrap();
        assert_eq!(check.get_one::<String>("check").unwrap(), "provider/model");
        let explain = cli()
            .try_get_matches_from(["billion-token-router", "--explain", "12:34"])
            .unwrap();
        assert_eq!(explain.get_one::<String>("explain").unwrap(), "12:34");
        let history = cli()
            .try_get_matches_from(["billion-token-router", "--history", "requests"])
            .unwrap();
        assert_eq!(history.get_one::<String>("history").unwrap(), "requests");
        assert!(
            cli()
                .try_get_matches_from(["billion-token-router", "--doctor"])
                .unwrap()
                .get_flag("doctor")
        );
        for flag in ["--issues", "--context-report", "--venue-report"] {
            assert!(
                cli()
                    .try_get_matches_from(["billion-token-router", flag])
                    .is_ok(),
                "rejected {flag}"
            );
        }
    }

    fn quote(identity: &str, price: &str) -> Quote {
        serde_json::from_value(json!({
            "identity": identity,
            "price": price,
            "route": "r",
            "url": "u",
        }))
        .unwrap()
    }

    fn price(value: &str) -> Price {
        serde_json::from_value(json!(value)).unwrap()
    }

    fn bench(score: f64) -> benchmark::Benchmarks {
        serde_json::from_str(&format!(
            r#"{{"updated":0.0,"scores":{{"glm-5-4":{{"score":{score},"effort":"max","name":"GLM-5.4","creator":"zhipu"}}}}}}"#
        ))
        .unwrap()
    }

    fn deal(identity: &str, price: &str, score: f64) -> Deal {
        Deal {
            quote: quote(identity, price),
            score,
            effort: "max".into(),
        }
    }

    #[test]
    fn quote_qualification_needs_floor_beats_local_and_budget() {
        let strong = bench(37.2);
        assert!(matches!(
            classify_quote(&quote("glm-5.4", "0.05"), &strong, 24.0),
            QuoteClass::Deal { score, effort } if score == 37.2 && effort == "max"
        ));
        assert!(matches!(
            classify_quote(&quote("glm-5.4", "0.050001"), &strong, 24.0),
            QuoteClass::AboveLimit
        ));
        assert!(matches!(
            classify_quote(&quote("glm-5.4", "6"), &strong, 24.0),
            QuoteClass::AboveLimit
        ));
        assert!(matches!(
            classify_quote(&quote("other-model", "0.05"), &strong, 24.0),
            QuoteClass::Skip
        ));
        assert!(matches!(
            classify_quote(&quote("glm-5.4", "0.05"), &bench(34.9), 24.0),
            QuoteClass::Skip
        ));
        assert!(matches!(
            classify_quote(&quote("glm-5.4", "0.05"), &strong, 37.2),
            QuoteClass::Skip
        ));
        assert!(matches!(
            classify_quote(&quote("minimax-m4", "6"), &strong, 24.0),
            QuoteClass::Skip
        ));
    }

    #[test]
    fn notify_diff_notifies_drops_retains_rest_and_recovers_failed() {
        let mut deals = BTreeMap::new();
        deals.insert("surplus/a".to_string(), deal("glm-5.4", "0.03", 40.0));
        deals.insert("surplus/b".to_string(), deal("glm-5.4", "0.04", 38.0));
        deals.insert("surplus/d".to_string(), deal("glm-5.4", "0.031", 38.0));
        let mut previous = Active::new();
        previous.insert("surplus/a".to_string(), price("0.04"));
        previous.insert("surplus/b".to_string(), price("0.04"));
        previous.insert("surplus/c".to_string(), price("0.05"));
        previous.insert("surplus/d".to_string(), price("0.04"));
        previous.insert("surplus/e".to_string(), price("0.02"));
        let failed: BTreeSet<String> = ["surplus/c".to_string()].into_iter().collect();
        let (active, notified) = notify_split(&deals, &previous, &failed);
        let notified: Vec<&str> = notified.iter().map(|(id, _)| id.as_str()).collect();
        assert_eq!(notified, ["surplus/a"]);
        assert_eq!(active["surplus/a"], price("0.03"));
        assert_eq!(active["surplus/b"], price("0.04"));
        assert_eq!(active["surplus/d"], price("0.04"));
        assert_eq!(active["surplus/c"], price("0.05"));
        assert!(!active.contains_key("surplus/e"));
    }

    #[test]
    fn launch_args_validate_effort_and_selector() {
        let entry = json!({"selector": "glm-5.4", "thinking": ["max", "high"]});
        assert_eq!(
            launch_args("glm-5.4", "Max, high", &entry).unwrap(),
            vec!["--model", "glm-5.4", "--thinking", "max"]
        );
        assert_eq!(
            launch_args("glm-5.4", " default ", &entry).unwrap(),
            vec!["--model", "glm-5.4"]
        );
        let bare = json!({"selector": "glm-5.4"});
        assert!(launch_args("glm-5.4", "max", &bare).is_err());
        let catalog = json!({"models": [entry, json!({"selector": "other"})]});
        assert!(catalog_entry(&catalog, "other").is_ok());
        assert!(catalog_entry(&catalog, "missing").is_err());
        assert!(catalog_entry(&json!({}), "x").is_err());
    }

    #[tokio::test]
    async fn refresh_commit_rejects_mismatch_then_finishes_recovered_scores() {
        let dir = env::temp_dir().join(format!("btr-refresh-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let now = Utc::now().timestamp_millis() as f64 / 1000.0;
        let scores: benchmark::Benchmarks = serde_json::from_value(json!({
            "updated": now - 60.0,
            "scores": {
                "qwen4-35b-a3b": {
                    "score": 23.97,
                    "effort": "Xhigh",
                    "name": "Qwen4 35B A3B (Xhigh)",
                    "creator": "Alibaba"
                },
                "mistral-5-0-nano": {
                    "score": 33.52,
                    "effort": "Max",
                    "name": "Mistral 5 Nano (Max)",
                    "creator": "Mistral"
                }
            },
            "targets": ["mistral-5-nano"]
        }))
        .unwrap();
        let expected = serde_json::to_value(&scores).unwrap();
        let mut other = expected.clone();
        other["updated"] = json!(now - 59.0);
        let other: benchmark::Benchmarks = serde_json::from_value(other).unwrap();
        save(&dir, "benchmarks.json", &other).unwrap();

        let job = workflow::Job::open(&dir).unwrap();
        job.save_scores(&scores).unwrap();
        assert!(commit_refresh(job, &dir, scores, false).await.is_err());

        let job = workflow::Job::open(&dir).unwrap();
        let recovered = job.scores().unwrap().unwrap();
        assert_eq!(serde_json::to_value(&recovered).unwrap(), expected);
        commit_refresh(job, &dir, recovered, true).await.unwrap();
        let persisted: benchmark::Benchmarks = load(&dir, "benchmarks.json").unwrap();
        assert_eq!(serde_json::to_value(persisted).unwrap(), expected);

        let job = workflow::Job::open(&dir).unwrap();
        assert!(job.catalog().unwrap().is_none());
        assert!(job.scores().unwrap().is_none());
        drop(job);
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn live_reload_updates_valid_benchmarks_and_preserves_last_good_on_error() {
        let dir = env::temp_dir().join(format!("btr-reload-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let now = Utc::now().timestamp_millis() as f64 / 1000.0;
        let initial: benchmark::Benchmarks = serde_json::from_value(json!({
            "updated": now - 60.0,
            "scores": {
                "qwen4-35b-a3b": {
                    "score": 23.97,
                    "effort": "Xhigh",
                    "name": "Qwen4 35B A3B (Xhigh)",
                    "creator": "Alibaba"
                },
                "mistral-5-0-nano": {
                    "score": 33.52,
                    "effort": "Max",
                    "name": "Mistral 5 Nano (Max)",
                    "creator": "Mistral"
                }
            },
            "targets": ["mistral-5-nano"]
        }))
        .unwrap();
        let (tx, rx) = tokio::sync::watch::channel(Arc::new(initial));

        // 0. Missing file must be rejected without disturbing the live snapshot.
        assert!(reload_benchmarks(&dir, &tx).await.is_err());
        assert!(rx.borrow().targets().contains("mistral-5-nano"));

        // 1. Corrupt file must be rejected without disturbing the live snapshot.
        fs::write(dir.join("benchmarks.json"), b"{not valid json").unwrap();
        assert!(reload_benchmarks(&dir, &tx).await.is_err());
        assert!(rx.borrow().targets().contains("mistral-5-nano"));

        // 2. Stale file must be rejected without disturbing the live snapshot.
        save(
            &dir,
            "benchmarks.json",
            &json!({
                "updated": now - 9.0 * 86_400.0,
                "scores": {
                    "qwen4-35b-a3b": {
                        "score": 23.97,
                        "effort": "Xhigh",
                        "name": "Qwen4 35B A3B (Xhigh)",
                        "creator": "Alibaba"
                    }
                },
                "targets": []
            }),
        )
        .unwrap();
        assert!(reload_benchmarks(&dir, &tx).await.is_err());
        assert!(rx.borrow().targets().contains("mistral-5-nano"));

        // 3. Valid refreshed file with a newly discovered model live-reloads cleanly.
        save(
            &dir,
            "benchmarks.json",
            &json!({
                "updated": now - 1.0,
                "scores": {
                    "qwen4-35b-a3b": {
                        "score": 23.97,
                        "effort": "Xhigh",
                        "name": "Qwen4 35B A3B (Xhigh)",
                        "creator": "Alibaba"
                    },
                    "mistral-5-0-nano": {
                        "score": 33.52,
                        "effort": "Max",
                        "name": "Mistral 5 Nano (Max)",
                        "creator": "Mistral"
                    },
                    "gemini-4-hydrogen": {
                        "score": 50.89,
                        "effort": "Xhigh",
                        "name": "Gemini 4 Hydrogen (Xhigh)",
                        "creator": "Google"
                    }
                },
                "targets": ["mistral-5-nano", "gemini-4-hydrogen"]
            }),
        )
        .unwrap();
        let (targets, scored) = reload_benchmarks(&dir, &tx).await.unwrap();
        assert_eq!(targets, 2);
        assert_eq!(scored, 3);
        let live = rx.borrow();
        assert!(live.targets().contains("gemini-4-hydrogen"));
        assert!(live.targets().contains("mistral-5-nano"));

        let _ = fs::remove_dir_all(&dir);
    }
}
