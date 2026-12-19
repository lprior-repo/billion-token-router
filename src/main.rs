#![forbid(unsafe_code)]
mod benchmark;
mod markets;

use ai_deals::{FLOOR, LOCAL_MODEL, LUNA, SOURCES, beats_local};
use anyhow::{Context, Result, bail, ensure};
use benchmark::slug;
use chrono::{Local, Utc};
use markets::{FEEDS, Price, Quote, SI};
use rayon::prelude::*;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    env, fs,
    io::{self, IsTerminal},
    os::unix::{fs::DirBuilderExt, process::CommandExt},
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};

const HOT: [&str; 7] = [
    "deepseek-v4.1-flash-1214",
    "glm-5.4",
    "kimi-k3.1-pro",
    "gpt-6.2-sol",
    "gpt-6.1-sol",
    "gpt-6-sol",
    "minimax-m4",
];
const USAGE: &str = "ai-deals [--status | --notify | --heartbeat | --route | --check PROVIDER/MODEL | --use PROVIDER/MODEL]\nDefault: live scan (AA ≥ 35, at most $0.05/M output). --status: last scheduled scan.\n--heartbeat renews OMP routes. --route shows the current $0.01/M route and its minNN floor.\n--check verifies live eligibility and local OMP registration. --use starts OMP after checking.\n--notify updates the snapshot and alerts on entry, return or a further 25% drop.";
type Active = BTreeMap<String, Price>;

struct Http(ureq::Agent);
impl Http {
    fn new() -> Self {
        Self(
            ureq::Agent::config_builder()
                .timeout_global(Some(Duration::from_secs(10)))
                .build()
                .into(),
        )
    }
    fn get(&self, url: &str) -> Result<String> {
        Ok(self
            .0
            .get(url)
            .header("User-Agent", "ai-deals/2.0")
            .call()?
            .body_mut()
            .with_config()
            .limit(12_000_000)
            .read_to_string()?)
    }
}
fn load<T: DeserializeOwned + Default>(dir: &Path, name: &str) -> Result<T> {
    let path = dir.join(name);
    if !path.try_exists()? {
        return Ok(T::default());
    }
    ensure!(path.metadata()?.len() <= 12_000_000, "oversized {name}");
    serde_json::from_slice(&fs::read(path)?).with_context(|| format!("reading {name}"))
}
fn save(dir: &Path, name: &str, value: &impl Serialize) -> Result<()> {
    let tmp = dir.join(format!("{name}.new"));
    fs::write(&tmp, serde_json::to_vec_pretty(value)?)?;
    Ok(fs::rename(tmp, dir.join(name))?)
}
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
    quotes: BTreeMap<String, Quote>,
}
impl Scan {
    fn collect(&mut self, http: &Http, previous: &Active) {
        self.books.extend(HOT.map(String::from));
        self.books.extend(
            previous
                .keys()
                .filter_map(|s| s.strip_prefix("surplus/"))
                .map(String::from),
        );
        let feeds: Vec<_> = FEEDS
            .par_iter()
            .map(|&(src, url)| (src, markets::fetch(http, src, url)))
            .collect();
        for (source, result) in feeds {
            match result {
                Ok(list) => {
                    self.books.extend(list.books);
                    self.quotes.extend(
                        list.offers
                            .into_iter()
                            .map(|(id, q)| (format!("{source}/{id}"), q)),
                    );
                }
                Err(e) => {
                    self.snapshot.errors.push(format!("{source}: {e:#}"));
                    let prefix = format!("{source}/");
                    self.failed
                        .extend(previous.keys().filter(|s| s.starts_with(&prefix)).cloned());
                }
            }
        }
    }
    fn check_books(&mut self, http: &Http, bench: &benchmark::Benchmarks) {
        let eligible: Vec<_> = self
            .books
            .iter()
            .filter(|id| bench.qualify(id).is_some())
            .collect();
        let results: Vec<_> = eligible
            .par_iter()
            .map(|id| {
                let response = http.get(&format!("{SI}/{id}"))?;
                markets::book(id, &response, Utc::now().timestamp_millis())
            })
            .collect();
        for (id, result) in eligible.into_iter().zip(results) {
            let key = format!("surplus/{id}");
            match result {
                Ok(quote) => {
                    self.failed.remove(&key);
                    if let Some(q) = quote {
                        self.quotes.insert(key, q);
                    }
                }
                Err(e) => {
                    self.snapshot.errors.push(format!("{id}: {e:#}"));
                    self.failed.insert(key);
                }
            }
        }
    }
    fn run(dir: &Path, previous: &Active) -> Result<Self> {
        let http = Http::new();
        let mut scan = Scan::default();
        scan.collect(&http, previous);
        let keys = scan
            .books
            .iter()
            .map(|m| slug(m))
            .chain(scan.quotes.values().map(|q| slug(&q.identity)))
            .chain([slug(LOCAL_MODEL), slug(LUNA)])
            .collect();
        let bench = benchmark::lookup(&http, dir, keys, &mut scan.snapshot.errors)?;
        let local = bench.local_score()?;
        scan.check_books(&http, &bench);
        for (id, quote) in std::mem::take(&mut scan.quotes) {
            if let Some((provider, model)) = id.split_once('/')
                && let Some(source) = ai_deals::source(model)
                && provider == source.provider
                && let Some(price) = quote.price.micros()
            {
                scan.snapshot.capacity.insert(model.to_owned(), price);
            }
            let Some(entry) = bench
                .qualify(&quote.identity)
                .filter(|s| beats_local(s.score, local))
            else {
                continue;
            };
            if quote.price.affordable() {
                scan.snapshot.deals.insert(
                    id,
                    Deal {
                        quote,
                        score: entry.score,
                        effort: entry.effort.clone(),
                    },
                );
            } else if HOT.contains(&quote.identity.as_str()) {
                scan.snapshot
                    .above_limit
                    .insert(quote.identity, quote.price);
            }
        }
        scan.snapshot.checked = Local::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, false);
        Ok(scan)
    }
    fn notify(&self, dir: &Path, previous: Active) -> Result<()> {
        save(dir, "offers.json", &self.snapshot)?;
        let mut active = Active::new();
        let mut lines = Vec::new();
        for (id, deal) in &self.snapshot.deals {
            let price = &deal.quote.price;
            if let Some(old) = previous.get(id).filter(|old| !price.dropped(old)) {
                active.insert(id.clone(), old.clone());
            } else {
                lines.push(format!(
                    "{id} · AA {:.2} · {price}/M · {}",
                    deal.score, deal.quote.route
                ));
                active.insert(id.clone(), price.clone());
            }
        }
        for (id, price) in previous {
            if self.failed.contains(&id) {
                active.entry(id).or_insert(price);
            }
        }
        if !lines.is_empty() {
            lines.push("Run ai-deals --status for access details.".into());
            let ok = Command::new("notify-send")
                .args([
                    "--app-name=AI Deals",
                    "--expire-time=20000",
                    &format!("AA ≥ {FLOOR} · up to 5¢/M output"),
                    &lines.join("\n"),
                ])
                .status()?;
            ensure!(ok.success(), "notification not delivered");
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
                "Launch: ai-deals --use PROVIDER/MODEL  |  Quotes are not billing guarantees."
            );
        }
        for (id, price) in &self.above_limit {
            println!("Over budget: surplus/{id} {price}");
        }
        for error in &self.errors {
            eprintln!("Warning: {error}");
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
        let output = Command::new("omp")
            .args(["models", source, "--json"])
            .output()?;
        ensure!(output.status.success(), "OMP catalog unavailable");
        let catalog: Value = serde_json::from_slice(&output.stdout)?;
        let entry = catalog["models"]
            .as_array()
            .context("invalid OMP catalog")?
            .iter()
            .find(|m| m["selector"] == id)
            .context(
                "exact selector not available in OMP; check provider login and registration",
            )?;
        let effort = deal
            .effort
            .split(',')
            .next()
            .context("missing effort")?
            .trim()
            .to_ascii_lowercase();
        let mut args = vec!["--model", id];
        if effort != "default" {
            ensure!(
                entry["thinking"]
                    .as_array()
                    .is_some_and(|a| a.iter().any(|e| e == &effort)),
                "OMP does not list the measured effort {effort} for {id}"
            );
            args.extend(["--thinking", &effort]);
        }
        println!("omp {}", args.join(" "));
        if start {
            ensure!(
                io::stdin().is_terminal() && io::stdout().is_terminal(),
                "--use requires a terminal; try --check"
            );
            return Err(Command::new("omp").args(args).exec().into());
        }
        Ok(())
    }
}
fn state_dir() -> Result<PathBuf> {
    let base = match env::var_os("XDG_STATE_HOME").filter(|v| !v.is_empty()) {
        Some(path) => PathBuf::from(path),
        None => PathBuf::from(env::var_os("HOME").context("missing home directory")?)
            .join(".local/state"),
    };
    let dir = base.join("ai-deals");
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&dir)?;
    Ok(dir)
}
fn main() -> Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    let dir = state_dir()?;
    match args.as_slice() {
        [flag] if flag == "--help" || flag == "-h" => {
            println!("{USAGE}");
            return Ok(());
        }
        [flag] if flag == "--heartbeat" => return markets::heartbeat::renew(&dir),
        [flag] if flag == "--route" => return markets::heartbeat::display(&dir),
        [flag] if flag == "--status" => {
            let snapshot: Snapshot = load(&dir, "offers.json")?;
            ensure!(!snapshot.checked.is_empty(), "no scheduled scan yet");
            snapshot.display();
            return Ok(());
        }
        [] => (),
        [flag] if flag == "--notify" => (),
        [flag, _] if flag == "--use" || flag == "--check" => (),
        _ => bail!("{USAGE}"),
    }
    let lock = fs::File::options()
        .create(true)
        .write(true)
        .truncate(false)
        .open(dir.join("scan.lock"))?;
    lock.lock()?;
    let previous: Active = load(&dir, "notified.json")?;
    let workers = rayon::ThreadPoolBuilder::new().num_threads(5).build()?;
    let scan = workers.install(|| Scan::run(&dir, &previous))?;
    scan.snapshot.display();
    if let [flag] = args.as_slice()
        && flag == "--notify"
    {
        scan.notify(&dir, previous)?;
    }
    drop(lock);
    if let [flag, id] = args.as_slice() {
        return scan.snapshot.launch(id, flag == "--use");
    }
    ensure!(
        scan.snapshot.errors.is_empty(),
        "partial scan; see warnings above"
    );
    Ok(())
}
