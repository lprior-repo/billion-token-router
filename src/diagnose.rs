use anyhow::{Result, bail};
use billion_token_router::plan::ContextSource;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures_util::StreamExt;
use serde::Deserialize;
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write as _,
    time::Duration,
};

const TIMEOUT: Duration = Duration::from_secs(5);
const MAX_RESPONSE_BYTES: usize = 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Target {
    pub pid: u32,
    pub id: u64,
}

impl Target {
    pub fn parse(text: &str) -> Result<Self> {
        let Some((pid, id)) = text.split_once(':') else {
            bail!("expected PID:ID with numeric worker pid and request id");
        };
        if pid.is_empty() || id.is_empty() || id.contains(':') {
            bail!("expected PID:ID with numeric worker pid and request id");
        }
        let pid = pid.parse().map_err(|_| {
            anyhow::anyhow!("expected PID:ID with numeric worker pid and request id")
        })?;
        let id = id.parse().map_err(|_| {
            anyhow::anyhow!("expected PID:ID with numeric worker pid and request id")
        })?;
        Ok(Self { pid, id })
    }
}

#[derive(Debug)]
enum FetchError {
    Unavailable,
    Status(u16),
    TooLarge,
    InvalidJson,
}

impl std::fmt::Display for FetchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unavailable => write!(f, "connection failed or timed out"),
            Self::Status(status) => write!(f, "HTTP {status}"),
            Self::TooLarge => write!(f, "response exceeded {MAX_RESPONSE_BYTES} bytes"),
            Self::InvalidJson => write!(f, "invalid JSON"),
        }
    }
}

fn client() -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(2))
        .timeout(TIMEOUT)
        .tcp_nodelay(true)
        .build()
        .map_err(|_| anyhow::anyhow!("could not initialize the diagnostics HTTP client"))
}

fn append_capped(body: &mut Vec<u8>, chunk: &[u8]) -> Result<(), FetchError> {
    if body.len().saturating_add(chunk.len()) > MAX_RESPONSE_BYTES {
        return Err(FetchError::TooLarge);
    }
    body.extend_from_slice(chunk);
    Ok(())
}

async fn fetch(http: &reqwest::Client, path: &str) -> Result<Vec<u8>, FetchError> {
    let url = format!("http://{}/{path}", crate::serve::ADDR);
    let response = http
        .get(url)
        .header("User-Agent", "billion-token-router/2.0")
        .header("Accept", "application/json")
        .send()
        .await
        .map_err(|_| FetchError::Unavailable)?;
    let status = response.status();
    if !status.is_success() {
        return Err(FetchError::Status(status.as_u16()));
    }
    if response
        .content_length()
        .is_some_and(|length| length > MAX_RESPONSE_BYTES as u64)
    {
        return Err(FetchError::TooLarge);
    }
    let mut stream = response.bytes_stream();
    let mut body = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk: Bytes = chunk.map_err(|_| FetchError::Unavailable)?;
        append_capped(&mut body, &chunk)?;
    }
    Ok(body)
}

fn parse_json<T: serde::de::DeserializeOwned>(body: &[u8]) -> Result<T, FetchError> {
    serde_json::from_slice(body).map_err(|_| FetchError::InvalidJson)
}

fn unavailable(path: &str, error: &FetchError) -> anyhow::Error {
    anyhow::anyhow!("diagnostics {path} unavailable: {error}")
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Lane {
    Auto,
    Main,
    Economy,
    Local,
    Pinned(Gpu),
}

impl std::fmt::Display for Lane {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Auto => f.write_str("auto"),
            Self::Main => f.write_str("main"),
            Self::Economy => f.write_str("economy"),
            Self::Local => f.write_str("local"),
            Self::Pinned(gpu) => write!(f, "pinned {gpu}"),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Gpu {
    Rtx5090,
    Rtx3090,
}

impl std::fmt::Display for Gpu {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Rtx5090 => f.write_str("rtx5090"),
            Self::Rtx3090 => f.write_str("rtx3090"),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
enum ClientKind {
    Omp,
    Rig,
    Jcode,
    #[default]
    #[serde(other)]
    Unknown,
}

impl std::fmt::Display for ClientKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Omp => "omp",
            Self::Rig => "rig",
            Self::Jcode => "jcode",
            Self::Unknown => "unknown",
        })
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
enum Role {
    Primary,
    Subagent,
    SideTurn,
    Compaction,
    #[default]
    #[serde(other)]
    Unknown,
}

impl std::fmt::Display for Role {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Primary => "primary",
            Self::Subagent => "subagent",
            Self::SideTurn => "side_turn",
            Self::Compaction => "compaction",
            Self::Unknown => "unknown",
        })
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Refusal {
    Context,
    Busy,
    Duplicate,
    Exhausted,
    Waited,
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Context => f.write_str("context"),
            Self::Busy => f.write_str("busy"),
            Self::Duplicate => f.write_str("duplicate"),
            Self::Exhausted => f.write_str("exhausted"),
            Self::Waited => f.write_str("waited"),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Cause {
    Connect,
    Timeout,
    Status(u16),
    Stream,
}

impl std::fmt::Display for Cause {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Connect => f.write_str("connect"),
            Self::Timeout => f.write_str("timeout"),
            Self::Status(status) => write!(f, "HTTP {status}"),
            Self::Stream => f.write_str("stream"),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ErrorClass {
    SupplyUnavailable,
    CreditExhausted,
    Status(u16),
}

impl std::fmt::Display for ErrorClass {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SupplyUnavailable => f.write_str("supply_unavailable"),
            Self::CreditExhausted => f.write_str("credit_exhausted"),
            Self::Status(status) => write!(f, "HTTP {status}"),
        }
    }
}

#[derive(Debug, Deserialize)]
struct Attempt {
    venue: String,
    model: Option<String>,
    gpu: Option<Gpu>,
    max_tokens: u32,
    input_quote_micros: Option<u64>,
    output_quote_micros: Option<u64>,
    elapsed_ms: u64,
    finished_at_ms: i64,
    outcome: String,
    cause: Option<Cause>,
    error_class: Option<ErrorClass>,
}

#[derive(Debug, Deserialize)]
struct Trace {
    worker_pid: u32,
    request_id: u64,
    #[serde(default)]
    client: ClientKind,
    #[serde(default)]
    role: Role,
    at_ms: Option<u64>,
    policy_revision: Option<u64>,
    first_dispatch_delay_ms: Option<u64>,
    lane: Option<Lane>,
    stream: Option<bool>,
    #[serde(default)]
    unused_incompatible: bool,
    #[serde(default)]
    blocked_venues: Vec<String>,
    #[serde(default)]
    attempts: Vec<Attempt>,
    #[serde(default)]
    attempts_truncated: bool,
    response_status: Option<u16>,
    elapsed_ms: Option<u64>,
    stream_completed: Option<bool>,
    stream_duration_ms: Option<u64>,
    recovered_after_retry: Option<bool>,
    refusal: Option<Refusal>,
    context_tokens: Option<u32>,
    context_source: Option<ContextSource>,
    context_estimate: Option<u32>,
    actual_prompt_tokens: Option<u32>,
    context_limit: Option<u32>,
    remaining_context: Option<u32>,
    #[serde(default, alias = "canceled")]
    cancelled: Option<bool>,
}

fn timestamp(ms: i64) -> String {
    DateTime::<Utc>::from_timestamp_millis(ms).map_or_else(
        || format!("{ms}ms"),
        |at| at.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string(),
    )
}

fn timestamp_u64(ms: u64) -> String {
    i64::try_from(ms).map_or_else(|_| format!("{ms}ms"), timestamp)
}

fn price(micros: u64) -> String {
    format!("${}.{:06}/M", micros / 1_000_000, micros % 1_000_000)
}

fn yes_no(value: bool) -> &'static str {
    if value { "yes" } else { "no" }
}

fn render_trace(trace: &Trace) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "Request {}:{}", trace.worker_pid, trace.request_id);
    let _ = writeln!(out, "Client: {}", trace.client);
    let _ = writeln!(out, "Role: {}", trace.role);
    if let Some(at_ms) = trace.at_ms {
        let _ = writeln!(out, "Trace started: {}", timestamp_u64(at_ms));
    }
    if let Some(revision) = trace.policy_revision {
        let _ = writeln!(out, "Policy revision: {revision}");
    }
    if let Some(delay) = trace.first_dispatch_delay_ms {
        let _ = writeln!(out, "First dispatch delay: {delay}ms");
    }
    match &trace.lane {
        Some(lane) => {
            let _ = writeln!(
                out,
                "Admission: lane {lane} · stream {}",
                trace.stream.map_or("not recorded", yes_no)
            );
            let _ = writeln!(
                out,
                "Admission flags: unused_incompatible {} · blocked venues {}",
                yes_no(trace.unused_incompatible),
                if trace.blocked_venues.is_empty() {
                    "none".to_owned()
                } else {
                    trace.blocked_venues.join(", ")
                }
            );
        }
        None => {
            let _ = writeln!(out, "Admission: not recorded");
        }
    }
    if let Some(refusal) = &trace.refusal {
        let _ = writeln!(out, "Refusal: {refusal}");
    }
    if let Some(context_tokens) = trace.context_tokens {
        let _ = writeln!(out, "Context tokens: {context_tokens}");
    }
    if let Some(context_source) = trace.context_source {
        let _ = writeln!(out, "Context source: {context_source}");
    }
    if let Some(estimate) = trace.context_estimate {
        let _ = writeln!(out, "Context estimate: {estimate} tokens");
    }
    if let Some(actual) = trace.actual_prompt_tokens {
        let _ = writeln!(out, "Actual prompt tokens: {actual}");
    }
    if let Some(error) = calibration_error(trace) {
        let _ = writeln!(
            out,
            "Context calibration error: {error:+} tokens (actual - estimate)"
        );
    }
    if let Some(limit) = trace.context_limit {
        let _ = writeln!(out, "Context limit: {limit} tokens");
    }
    if let Some(remaining) = trace.remaining_context {
        let _ = writeln!(out, "Remaining context: {remaining} tokens");
    }
    if trace.attempts.is_empty() {
        let _ = writeln!(out, "Attempts: none recorded");
    } else {
        let _ = writeln!(out, "Attempts: {}", trace.attempts.len());
    }
    for (index, attempt) in trace.attempts.iter().enumerate() {
        let _ = write!(
            out,
            "  {}. {} · {} · {} · outcome {} · {}ms · max_tokens {}",
            index + 1,
            timestamp(attempt.finished_at_ms),
            attempt.venue,
            attempt.model.as_deref().unwrap_or("model not recorded"),
            attempt.outcome,
            attempt.elapsed_ms,
            attempt.max_tokens
        );
        if let Some(gpu) = &attempt.gpu {
            let _ = write!(out, " · gpu {gpu}");
        }
        if let Some(input) = attempt.input_quote_micros {
            let _ = write!(out, " · input {}", price(input));
        }
        if let Some(output) = attempt.output_quote_micros {
            let _ = write!(out, " · output {}", price(output));
        }
        if let Some(cause) = &attempt.cause {
            let _ = write!(out, " · cause {cause}");
        }
        if let Some(class) = &attempt.error_class {
            let _ = write!(out, " · class {class}");
        }
        out.push('\n');
    }
    if trace.attempts_truncated {
        let _ = writeln!(out, "Attempt cap: reached · later attempts omitted");
    }
    if let Some(commit) = trace
        .attempts
        .iter()
        .position(|attempt| attempt.outcome == "committed")
    {
        let _ = writeln!(out, "Failovers before commit: {commit}");
    } else {
        let _ = writeln!(
            out,
            "Failovers before commit: none recorded · no committed attempt"
        );
    }
    match (trace.response_status, trace.elapsed_ms) {
        (Some(status), Some(elapsed)) => {
            let _ = writeln!(out, "Response: HTTP {status} · {elapsed}ms");
        }
        (Some(status), None) => {
            let _ = writeln!(out, "Response: HTTP {status} · elapsed not recorded");
        }
        (None, Some(elapsed)) => {
            let _ = writeln!(out, "Response: status not recorded · {elapsed}ms");
        }
        (None, None) => {
            let _ = writeln!(out, "Response: not recorded");
        }
    }
    let _ = writeln!(
        out,
        "Stream completed: {}",
        trace.stream_completed.map_or("not recorded", yes_no)
    );
    if let Some(duration) = trace.stream_duration_ms {
        let _ = writeln!(out, "Stream duration: {duration}ms");
    }
    if let Some(recovered) = trace.recovered_after_retry {
        let _ = writeln!(out, "Recovered after retry: {}", yes_no(recovered));
    }
    let _ = writeln!(
        out,
        "Cancellation: {}",
        trace.cancelled.map_or("not recorded", yes_no)
    );
    out
}

pub async fn explain(target: Target) -> Result<()> {
    let http = client()?;
    let path = format!("diagnostics/requests/{}/{}", target.pid, target.id);
    let body = fetch(&http, &path).await.map_err(|error| match error {
        FetchError::Status(404) => anyhow::anyhow!(
            "no retained trace for {}:{} (unknown, expired, or held by another worker)",
            target.pid,
            target.id
        ),
        other => unavailable(&path, &other),
    })?;
    let trace: Trace = parse_json(&body).map_err(|error| unavailable(&path, &error))?;
    if trace.worker_pid != target.pid || trace.request_id != target.id {
        bail!("diagnostics {path} returned a mismatched trace");
    }
    print!("{}", render_trace(&trace));
    Ok(())
}

#[derive(Debug, Deserialize, serde::Serialize)]
struct Health {
    ready: bool,
    bytes: u64,
    retention_days: u64,
    dropped: u64,
    write_errors: u64,
}

fn pretty_history(kind: &str, body: &[u8]) -> Result<String, FetchError> {
    if kind == "health" {
        let health: Health = parse_json(body)?;
        return serde_json::to_string_pretty(&health).map_err(|_| FetchError::InvalidJson);
    }
    let entries: Vec<Value> = parse_json(body)?;
    serde_json::to_string_pretty(&entries).map_err(|_| FetchError::InvalidJson)
}

pub async fn history(kind: &str) -> Result<()> {
    let http = client()?;
    let path = format!("diagnostics/history/{kind}");
    let body = fetch(&http, &path)
        .await
        .map_err(|error| unavailable(&path, &error))?;
    let pretty = pretty_history(kind, &body).map_err(|error| unavailable(&path, &error))?;
    println!("{pretty}");
    Ok(())
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct Rates {
    starts_per_second: f64,
    request_limits: u64,
    token_limits: u64,
    concurrency_limits: u64,
    responses_429: u64,
    cooldown_ms: u64,
    recovering: bool,
    cooldowns: u64,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct Ledger {
    arrived: u64,
    cloud: u64,
    local: u64,
    failovers: u64,
    rejected: u64,
    overcharges: u64,
    spend: u64,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct Counters {
    attempts: u64,
    completed: u64,
    failed: u64,
    unknown: u64,
    cost_micro: u64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case", tag = "state", content = "counters")]
enum Durable {
    Standalone,
    Unavailable,
    Ready(Counters),
}

#[derive(Debug, Deserialize)]
struct Status {
    worker_pid: u32,
    policy_revision: u64,
    #[serde(default)]
    draining: bool,
    #[serde(default)]
    waiting: usize,
    #[serde(default)]
    waiting_roots: usize,
    #[serde(default)]
    cloud_busy: usize,
    #[serde(default)]
    cloud_limit: usize,
    #[serde(default)]
    inflight: usize,
    #[serde(default)]
    ledger: Ledger,
    #[serde(default)]
    rate_limit: Rates,
    #[serde(default)]
    venue_rate_limits: BTreeMap<String, Rates>,
    queue: Option<ai_deals_core::core::pressure::Pressure>,
    dispatch_delay_ms: Option<[u64; 3]>,
    incoming_per_second: Option<f64>,
    completed_per_second: Option<f64>,
    durable: Durable,
}

fn render_rates(out: &mut String, label: &str, rates: &Rates) {
    let state = if rates.cooldown_ms > 0 {
        "paused"
    } else if rates.recovering {
        "recovering"
    } else {
        "normal"
    };
    let _ = writeln!(
        out,
        "Rates {label}: {:.2} starts/s · {} · HTTP 429 {} · cooldowns {} · {}ms remaining",
        rates.starts_per_second, state, rates.responses_429, rates.cooldowns, rates.cooldown_ms
    );
    if rates.request_limits != 0 || rates.token_limits != 0 || rates.concurrency_limits != 0 {
        let _ = writeln!(
            out,
            "Explicit limits {label}: requests {} · tokens {} · concurrency {}",
            rates.request_limits, rates.token_limits, rates.concurrency_limits
        );
    }
}

fn render_doctor(status: &Status, health: &Health) -> String {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "Router: reachable · worker pid {} · policy revision {} · draining {}",
        status.worker_pid,
        status.policy_revision,
        yes_no(status.draining)
    );
    let ledger = &status.ledger;
    let _ = writeln!(
        out,
        "Summary: arrived {} · cloud {} · local {} · failovers {} · rejected {} · spend {}µ$ · waiting {} · cloud busy {}/{} · inflight {}",
        ledger.arrived,
        ledger.cloud,
        ledger.local,
        ledger.failovers,
        ledger.rejected,
        ledger.spend,
        status.waiting,
        status.cloud_busy,
        status.cloud_limit,
        status.inflight
    );
    if let (Some(incoming), Some(completed)) =
        (status.incoming_per_second, status.completed_per_second)
    {
        let _ = writeln!(
            out,
            "Throughput (10s): {incoming:.1} incoming/s · {completed:.1} completed/s · {} overcharges total",
            ledger.overcharges
        );
    }
    if let Some([p50, p95, p99]) = status.dispatch_delay_ms {
        let _ = writeln!(
            out,
            "First dispatch: p50 {p50}ms · p95 {p95}ms · p99 {p99}ms"
        );
    }
    if let Some(q) = &status.queue {
        let _ = writeln!(
            out,
            "Queue age: p50 {}ms · p95 {}ms · p99 {}ms · oldest {}ms",
            q.p50_ms, q.p95_ms, q.p99_ms, q.oldest_ms
        );
        let _ = writeln!(
            out,
            "Capacity: {} pending grants · {} eligible idle slots · oldest ready request {}ms",
            q.pending_grants, q.eligible_idle_slots, q.oldest_ready_ms
        );
        let mut accounted = 0usize;
        for reason in ai_deals_core::core::pressure::REASONS {
            if let Some(&count) = q.reasons.get(reason) {
                accounted = accounted.saturating_add(count);
                let _ = writeln!(out, "Waiting {reason}: {count}");
            }
        }
        let _ = writeln!(
            out,
            "Unaccounted waiting: {}",
            status.waiting.abs_diff(accounted)
        );
    }
    render_rates(&mut out, "overall", &status.rate_limit);
    for (venue, rates) in &status.venue_rate_limits {
        render_rates(&mut out, venue, rates);
    }
    match &status.durable {
        Durable::Standalone => {
            let _ = writeln!(out, "Durable: standalone");
        }
        Durable::Unavailable => {
            let _ = writeln!(out, "Durable: unavailable");
        }
        Durable::Ready(counters) => {
            let _ = writeln!(
                out,
                "Durable: ready · attempts {} · completed {} · failed {} (unknown {}) · observed-usage cost {}µ$",
                counters.attempts,
                counters.completed,
                counters.failed,
                counters.unknown,
                counters.cost_micro
            );
        }
    }
    let _ = writeln!(
        out,
        "History: {} · bytes {} · retention {} days · dropped {} · write errors {}",
        if health.ready { "ready" } else { "not ready" },
        health.bytes,
        health.retention_days,
        health.dropped,
        health.write_errors
    );
    out
}

pub async fn doctor() -> Result<()> {
    let http = client()?;
    let status = match fetch(&http, "status.json").await {
        Ok(body) => match parse_json::<Status>(&body) {
            Ok(status) => Some(status),
            Err(error) => {
                println!("Router status: unavailable · {error}");
                None
            }
        },
        Err(error) => {
            println!("Router status: unavailable · {error}");
            None
        }
    };
    let health = match fetch(&http, "diagnostics/history/health").await {
        Ok(body) => match parse_json::<Health>(&body) {
            Ok(health) => Some(health),
            Err(error) => {
                println!("History health: unavailable · {error}");
                None
            }
        },
        Err(error) => {
            println!("History health: unavailable · {error}");
            None
        }
    };
    match (status, health) {
        (Some(status), Some(health)) => {
            print!("{}", render_doctor(&status, &health));
            Ok(())
        }
        _ => bail!("one or more doctor checks were unavailable"),
    }
}

#[derive(Default)]
struct DelayStats {
    samples: u64,
    total_ms: u128,
    max_ms: u64,
}

impl DelayStats {
    fn add(&mut self, delay: Option<u64>) {
        if let Some(delay) = delay {
            self.samples = self.samples.saturating_add(1);
            self.total_ms = self.total_ms.saturating_add(u128::from(delay));
            self.max_ms = self.max_ms.max(delay);
        }
    }

    fn render(&self) -> String {
        if self.samples == 0 {
            return "not recorded".to_owned();
        }
        format!(
            "{} samples · mean {:.1}ms · max {}ms",
            self.samples,
            self.total_ms as f64 / self.samples as f64,
            self.max_ms
        )
    }
}

#[derive(Default)]
struct CalibrationStats {
    samples: u64,
    total_error: i128,
    total_absolute: u128,
    max_absolute: u64,
    worst: Option<(u32, u64)>,
}

impl CalibrationStats {
    fn add(&mut self, error: i64, trace: &Trace) {
        let absolute = error.unsigned_abs();
        self.samples = self.samples.saturating_add(1);
        self.total_error = self.total_error.saturating_add(i128::from(error));
        self.total_absolute = self.total_absolute.saturating_add(u128::from(absolute));
        if absolute > self.max_absolute {
            self.max_absolute = absolute;
            self.worst = Some((trace.worker_pid, trace.request_id));
        }
    }

    fn render(&self) -> String {
        if self.samples == 0 {
            return "not recorded".to_owned();
        }
        let worst = self
            .worst
            .map_or_else(String::new, |(pid, id)| format!(" · max at {pid}:{id}"));
        format!(
            "{} pairs · mean signed error {:+.1} tokens · mean absolute error {:.1} tokens · max absolute error {}{worst}",
            self.samples,
            self.total_error as f64 / self.samples as f64,
            self.total_absolute as f64 / self.samples as f64,
            self.max_absolute
        )
    }
}

#[derive(Default)]
struct RoleSummary {
    requests: u64,
    failed: u64,
    refusals: u64,
    context_refusals: u64,
    delays: DelayStats,
    calibration: CalibrationStats,
}

impl RoleSummary {
    fn add(&mut self, trace: &Trace) {
        self.requests = self.requests.saturating_add(1);
        self.failed = self.failed.saturating_add(u64::from(
            trace
                .response_status
                .is_some_and(|status| !(200..300).contains(&status)),
        ));
        self.refusals = self
            .refusals
            .saturating_add(u64::from(trace.refusal.is_some()));
        self.context_refusals = self
            .context_refusals
            .saturating_add(u64::from(matches!(&trace.refusal, Some(Refusal::Context))));
        self.delays.add(trace.first_dispatch_delay_ms);
        if let Some(error) = calibration_error(trace) {
            self.calibration.add(error, trace);
        }
    }
}

#[derive(Default)]
struct VenueSummary {
    attempts: u64,
    committed: u64,
    failed: u64,
    other: u64,
    throttled: u64,
    total_elapsed_ms: u128,
}

impl VenueSummary {
    fn add(&mut self, attempt: &Attempt) {
        self.attempts = self.attempts.saturating_add(1);
        match attempt.outcome.as_str() {
            "committed" => self.committed = self.committed.saturating_add(1),
            "failed" => self.failed = self.failed.saturating_add(1),
            _ => self.other = self.other.saturating_add(1),
        }
        self.throttled = self.throttled.saturating_add(u64::from(matches!(
            &attempt.cause,
            Some(Cause::Status(429))
        )));
        self.total_elapsed_ms = self
            .total_elapsed_ms
            .saturating_add(u128::from(attempt.elapsed_ms));
    }

    fn mean_elapsed_ms(&self) -> String {
        if self.attempts == 0 {
            return "not recorded".to_owned();
        }
        format!(
            "{:.1}ms",
            self.total_elapsed_ms as f64 / self.attempts as f64
        )
    }
}

#[derive(Default)]
struct ContextCoverage {
    estimates: u64,
    actuals: u64,
    limits: u64,
    remaining: u64,
}

#[derive(Default)]
struct Report {
    overall: RoleSummary,
    groups: BTreeMap<(ClientKind, Role), RoleSummary>,
    venues: BTreeMap<String, VenueSummary>,
    coverage: ContextCoverage,
}

impl Report {
    fn new(traces: &[Trace]) -> Self {
        let mut report = Self::default();
        for trace in traces {
            report.overall.add(trace);
            report
                .groups
                .entry((trace.client, trace.role))
                .or_default()
                .add(trace);
            report.coverage.estimates = report
                .coverage
                .estimates
                .saturating_add(u64::from(trace.context_estimate.is_some()));
            report.coverage.actuals = report
                .coverage
                .actuals
                .saturating_add(u64::from(trace.actual_prompt_tokens.is_some()));
            report.coverage.limits = report
                .coverage
                .limits
                .saturating_add(u64::from(trace.context_limit.is_some()));
            report.coverage.remaining = report
                .coverage
                .remaining
                .saturating_add(u64::from(trace.remaining_context.is_some()));
            for attempt in &trace.attempts {
                report
                    .venues
                    .entry(attempt.venue.clone())
                    .or_default()
                    .add(attempt);
            }
        }
        report
    }

    fn throttled(&self) -> u64 {
        self.venues
            .values()
            .fold(0, |total, venue| total.saturating_add(venue.throttled))
    }
}

fn calibration_error(trace: &Trace) -> Option<i64> {
    Some(i64::from(trace.actual_prompt_tokens?) - i64::from(trace.context_estimate?))
}

fn pressure(current: usize, capacity: usize) -> f64 {
    current as f64 * 100.0 / capacity as f64
}

fn render_role_summaries(report: &Report) -> String {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "First dispatch delays: {}",
        report.overall.delays.render()
    );
    let _ = writeln!(
        out,
        "Context calibration: {}",
        report.overall.calibration.render()
    );
    let _ = writeln!(out, "Client/role summaries:");
    if report.groups.is_empty() {
        let _ = writeln!(out, "  none retained");
    }
    for ((client, role), summary) in &report.groups {
        let _ = writeln!(
            out,
            "  {client}/{role}: requests {} · failed {} · refusals {} · delays {} · calibration {}",
            summary.requests,
            summary.failed,
            summary.refusals,
            summary.delays.render(),
            summary.calibration.render()
        );
    }
    out
}

fn render_issues(status: &Status, traces: &[Trace]) -> String {
    let report = Report::new(traces);
    let max_waiting = ai_deals_core::core::MAX_WAITING;
    let max_inflight = ai_deals_core::core::MAX_INFLIGHT;
    let mut out = String::new();
    let _ = writeln!(out, "Issues: {} retained requests", traces.len());
    let _ = writeln!(
        out,
        "Queue capacity: {max_waiting} waiting · {max_inflight} in flight"
    );
    let _ = writeln!(
        out,
        "Current pressure: {} waiting ({:.2}% of queue) across {} roots · {} in flight ({:.2}% of capacity) · cloud busy {}/{}",
        status.waiting,
        pressure(status.waiting, max_waiting),
        status.waiting_roots,
        status.inflight,
        pressure(status.inflight, max_inflight),
        status.cloud_busy,
        status.cloud_limit
    );
    let _ = writeln!(
        out,
        "Throttles: {} retained HTTP 429 attempts",
        report.throttled()
    );
    render_rates(&mut out, "overall", &status.rate_limit);
    for (venue, rates) in &status.venue_rate_limits {
        render_rates(&mut out, venue, rates);
    }
    out.push_str(&render_role_summaries(&report));
    out
}

fn render_context_report(traces: &[Trace]) -> String {
    let report = Report::new(traces);
    let minimum_remaining = traces
        .iter()
        .filter_map(|trace| {
            trace
                .remaining_context
                .map(|remaining| (remaining, trace.worker_pid, trace.request_id))
        })
        .min();
    let mut out = String::new();
    let _ = writeln!(out, "Context report: {} retained requests", traces.len());
    let _ = writeln!(
        out,
        "Overall calibration: {}",
        report.overall.calibration.render()
    );
    let _ = writeln!(out, "Client/role calibration:");
    if report.groups.is_empty() {
        let _ = writeln!(out, "  none retained");
    }
    for ((client, role), summary) in &report.groups {
        let _ = writeln!(out, "  {client}/{role}: {}", summary.calibration.render());
    }
    let _ = writeln!(
        out,
        "Field coverage: estimates {}/{} · actual prompt {} · limits {} · remaining {}",
        report.coverage.estimates,
        traces.len(),
        report.coverage.actuals,
        report.coverage.limits,
        report.coverage.remaining
    );
    match minimum_remaining {
        Some((remaining, pid, id)) => {
            let _ = writeln!(
                out,
                "Minimum remaining context: {remaining} tokens at {pid}:{id}"
            );
        }
        None => {
            let _ = writeln!(out, "Minimum remaining context: not recorded");
        }
    }
    let _ = writeln!(out, "Context refusals: {}", report.overall.context_refusals);
    out
}

fn render_venue_report(status: &Status, traces: &[Trace]) -> String {
    let report = Report::new(traces);
    let venues: BTreeSet<&str> = status
        .venue_rate_limits
        .keys()
        .map(String::as_str)
        .chain(report.venues.keys().map(String::as_str))
        .collect();
    let mut out = String::new();
    let _ = writeln!(out, "Venue report: {} retained requests", traces.len());
    if venues.is_empty() {
        let _ = writeln!(out, "Venues: none recorded");
    }
    for venue in venues {
        if let Some(summary) = report.venues.get(venue) {
            let _ = writeln!(
                out,
                "Venue {venue}: attempts {} · committed {} · failed {} · other {} · throttled {} · mean attempt {}",
                summary.attempts,
                summary.committed,
                summary.failed,
                summary.other,
                summary.throttled,
                summary.mean_elapsed_ms()
            );
        }
        if let Some(rates) = status.venue_rate_limits.get(venue) {
            render_rates(&mut out, venue, rates);
        } else {
            let _ = writeln!(out, "Rates {venue}: not recorded");
        }
    }
    out
}

async fn fetch_status(http: &reqwest::Client) -> Result<Status> {
    let body = fetch(http, "status.json")
        .await
        .map_err(|error| unavailable("status.json", &error))?;
    parse_json(&body).map_err(|error| unavailable("status.json", &error))
}

async fn fetch_traces(http: &reqwest::Client) -> Result<Vec<Trace>> {
    let path = "diagnostics/history/requests";
    let body = fetch(http, path)
        .await
        .map_err(|error| unavailable(path, &error))?;
    parse_json(&body).map_err(|error| unavailable(path, &error))
}

pub async fn issues() -> Result<()> {
    let http = client()?;
    let (status, traces) = tokio::join!(fetch_status(&http), fetch_traces(&http));
    print!("{}", render_issues(&status?, &traces?));
    Ok(())
}

pub async fn context_report() -> Result<()> {
    let http = client()?;
    let traces = fetch_traces(&http).await?;
    print!("{}", render_context_report(&traces));
    Ok(())
}

pub async fn venue_report() -> Result<()> {
    let http = client()?;
    let (status, traces) = tokio::join!(fetch_status(&http), fetch_traces(&http));
    print!("{}", render_venue_report(&status?, &traces?));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn target_parse_rejects_malformed_identifiers() {
        assert_eq!(
            Target::parse("123:456").unwrap(),
            Target { pid: 123, id: 456 }
        );
        for invalid in [
            "",
            "123",
            ":",
            "1:",
            ":2",
            "1:2:3",
            "a:2",
            "1:b",
            "-1:2",
            "1:-2",
            " 1:2",
            "4294967296:1",
        ] {
            assert!(Target::parse(invalid).is_err(), "accepted {invalid:?}");
        }
    }

    #[test]
    fn response_cap_counts_every_chunk() {
        let mut body = vec![0; MAX_RESPONSE_BYTES - 1];
        append_capped(&mut body, &[1]).unwrap();
        assert!(matches!(
            append_capped(&mut body, &[2]),
            Err(FetchError::TooLarge)
        ));
        assert_eq!(body.len(), MAX_RESPONSE_BYTES);
    }

    #[test]
    fn explain_renders_recorded_timeline_without_inventing_reasons() {
        let trace: Trace = serde_json::from_value(json!({
            "worker_pid": 42,
            "request_id": 7,
            "at_ms": 0,
            "policy_revision": 3,
            "first_dispatch_delay_ms": 4,
            "lane": "auto",
            "stream": true,
            "unused_incompatible": true,
            "blocked_venues": ["surplus"],
            "attempts": [
                {
                    "venue": "surplus", "model": "model-a", "gpu": null,
                    "max_tokens": 100, "input_quote_micros": 50,
                    "output_quote_micros": 1000000, "elapsed_ms": 12,
                    "finished_at_ms": 0, "outcome": "failed",
                    "cause": {"status": 429}, "error_class": "credit_exhausted"
                },
                {
                    "venue": "local", "model": null, "gpu": "rtx5090",
                    "max_tokens": 80, "input_quote_micros": null,
                    "output_quote_micros": null, "elapsed_ms": 20,
                    "finished_at_ms": 1000, "outcome": "committed",
                    "cause": null, "error_class": null
                }
            ],
            "attempts_truncated": true,
            "response_status": 200,
            "elapsed_ms": 32,
            "stream_completed": false,
            "stream_duration_ms": 9,
            "recovered_after_retry": true,
            "cancelled": true
        }))
        .unwrap();
        let out = render_trace(&trace);
        for expected in [
            "Request 42:7",
            "Trace started: 1970-01-01T00:00:00.000Z",
            "Policy revision: 3",
            "First dispatch delay: 4ms",
            "Admission: lane auto · stream yes",
            "unused_incompatible yes · blocked venues surplus",
            "1970-01-01T00:00:00.000Z",
            "outcome failed · 12ms · max_tokens 100",
            "input $0.000050/M · output $1.000000/M",
            "cause HTTP 429 · class credit_exhausted",
            "gpu rtx5090",
            "Attempt cap: reached · later attempts omitted",
            "Failovers before commit: 1",
            "Response: HTTP 200 · 32ms",
            "Stream completed: no",
            "Stream duration: 9ms",
            "Recovered after retry: yes",
            "Cancellation: yes",
        ] {
            assert!(out.contains(expected), "missing {expected:?} in:\n{out}");
        }
    }

    #[test]
    fn final_failure_is_not_counted_as_a_failover() {
        let mut trace: Trace = serde_json::from_value(json!({
            "worker_pid": 1, "request_id": 2, "lane": null, "stream": null,
            "unused_incompatible": false, "blocked_venues": [],
            "attempts": [{
                "venue": "surplus", "model": "m", "gpu": null, "max_tokens": 1,
                "input_quote_micros": null, "output_quote_micros": null,
                "elapsed_ms": 1, "finished_at_ms": 1, "outcome": "failed",
                "cause": "timeout", "error_class": null
            }],
            "attempts_truncated": false, "response_status": 504,
            "elapsed_ms": 1, "stream_completed": null
        }))
        .unwrap();
        assert!(render_trace(&trace).contains("Failovers before commit: none recorded"));
        trace.attempts.clear();
        let out = render_trace(&trace);
        assert!(out.contains("Attempts: none recorded"));
        assert!(out.contains("Admission: not recorded"));
        assert!(!out.contains("Admission flags:"));
        assert!(out.contains("Stream completed: not recorded"));
        assert!(out.contains("Cancellation: not recorded"));
    }

    #[test]
    fn explain_renders_context_refusal_without_attempts() {
        let trace: Trace = serde_json::from_value(json!({
            "worker_pid": 42,
            "request_id": 8,
            "lane": "auto",
            "stream": true,
            "refusal": "context",
            "context_tokens": 125953,
            "context_source": "estimate",
            "response_status": 400,
            "elapsed_ms": 3,
            "cancelled": false
        }))
        .unwrap();
        let out = render_trace(&trace);
        for expected in [
            "Refusal: context\n",
            "Context tokens: 125953\n",
            "Context source: estimate\n",
            "Attempts: none recorded\n",
            "Response: HTTP 400 · 3ms\n",
        ] {
            assert!(out.contains(expected), "missing {expected:?} in:\n{out}");
        }
    }

    #[test]
    fn explain_omits_unrecorded_refusal_and_context() {
        let trace: Trace = serde_json::from_value(json!({
            "worker_pid": 1,
            "request_id": 2
        }))
        .unwrap();
        let out = render_trace(&trace);
        assert!(!out.contains("Refusal:"));
        assert!(!out.contains("Context tokens:"));
        assert!(!out.contains("Context source:"));
    }

    #[test]
    fn explain_renders_client_role_and_context_calibration() {
        let trace: Trace = serde_json::from_value(json!({
            "worker_pid": 42,
            "request_id": 9,
            "client": "rig",
            "role": "subagent",
            "context_tokens": 100,
            "context_source": "estimate",
            "context_estimate": 100,
            "actual_prompt_tokens": 125,
            "context_limit": 1000,
            "remaining_context": 875
        }))
        .unwrap();
        let out = render_trace(&trace);
        for expected in [
            "Client: rig\n",
            "Role: subagent\n",
            "Context estimate: 100 tokens\n",
            "Actual prompt tokens: 125\n",
            "Context calibration error: +25 tokens (actual - estimate)\n",
            "Context limit: 1000 tokens\n",
            "Remaining context: 875 tokens\n",
        ] {
            assert!(out.contains(expected), "missing {expected:?} in:\n{out}");
        }
    }

    fn report_traces() -> Vec<Trace> {
        serde_json::from_value(json!([
            {
                "worker_pid": 1,
                "request_id": 1,
                "client": "omp",
                "role": "primary",
                "first_dispatch_delay_ms": 10,
                "context_estimate": 100,
                "actual_prompt_tokens": 125,
                "context_limit": 1000,
                "remaining_context": 500,
                "refusal": "busy",
                "response_status": 429,
                "attempts": [{
                    "venue": "surplus",
                    "model": "model-a",
                    "max_tokens": 10,
                    "elapsed_ms": 30,
                    "finished_at_ms": 1,
                    "outcome": "failed",
                    "cause": {"status": 429}
                }]
            },
            {
                "worker_pid": 2,
                "request_id": 2,
                "client": "rig",
                "role": "subagent",
                "first_dispatch_delay_ms": 20,
                "context_estimate": 200,
                "actual_prompt_tokens": 150,
                "context_limit": 1000,
                "remaining_context": 0,
                "response_status": 200,
                "attempts": [{
                    "venue": "unused_market",
                    "model": "model-b",
                    "max_tokens": 10,
                    "elapsed_ms": 50,
                    "finished_at_ms": 2,
                    "outcome": "committed",
                    "cause": null
                }]
            }
        ]))
        .unwrap()
    }

    fn report_status() -> Status {
        serde_json::from_value(json!({
            "worker_pid": 10,
            "policy_revision": 3,
            "waiting": 25,
            "waiting_roots": 4,
            "cloud_busy": 2,
            "cloud_limit": 8,
            "inflight": 30,
            "rate_limit": {"starts_per_second": 10.0, "responses_429": 1, "cooldown_ms": 50, "recovering": false, "cooldowns": 1},
            "venue_rate_limits": {
                "surplus": {"starts_per_second": 5.0, "responses_429": 1, "cooldown_ms": 50, "recovering": false, "cooldowns": 1},
                "unused_market": {"starts_per_second": 5.0, "responses_429": 0, "cooldown_ms": 0, "recovering": false, "cooldowns": 0}
            },
            "durable": {"state": "standalone"}
        }))
        .unwrap()
    }

    #[test]
    fn issues_reports_pressure_delays_throttles_calibration_and_roles() {
        let out = render_issues(&report_status(), &report_traces());
        for expected in [
            "Queue capacity: 10000 waiting",
            "Current pressure: 25 waiting",
            "across 4 roots",
            "Throttles: 1 retained HTTP 429 attempts",
            "First dispatch delays: 2 samples · mean 15.0ms · max 20ms",
            "mean signed error -12.5 tokens",
            "mean absolute error 37.5 tokens",
            "max absolute error 50 · max at 2:2",
            "omp/primary: requests 1 · failed 1 · refusals 1",
            "rig/subagent: requests 1 · failed 0 · refusals 0",
            "Rates surplus: 5.00 starts/s · paused · HTTP 429 1",
        ] {
            assert!(out.contains(expected), "missing {expected:?} in:\n{out}");
        }
    }

    #[test]
    fn context_report_uses_only_paired_measurements_and_preserves_zero() {
        let out = render_context_report(&report_traces());
        assert!(out.contains("Overall calibration: 2 pairs"));
        assert!(out.contains("Minimum remaining context: 0 tokens at 2:2"));
        assert!(out.contains("Context refusals: 0"));

        let legacy: Vec<Trace> = serde_json::from_value(json!([{
            "worker_pid": 3,
            "request_id": 4,
            "context_tokens": 999,
            "context_source": "estimate"
        }]))
        .unwrap();
        let out = render_context_report(&legacy);
        assert!(out.contains("Overall calibration: not recorded"));
        assert!(out.contains("Minimum remaining context: not recorded"));
        assert!(
            out.contains(
                "Field coverage: estimates 0/1 · actual prompt 0 · limits 0 · remaining 0"
            )
        );
        assert!(out.contains("unknown/unknown: not recorded"));
    }

    #[test]
    fn venue_report_combines_attempt_outcomes_with_current_throttles() {
        let out = render_venue_report(&report_status(), &report_traces());
        for expected in [
            "Venue surplus: attempts 1 · committed 0 · failed 1 · other 0 · throttled 1 · mean attempt 30.0ms",
            "Venue unused_market: attempts 1 · committed 1 · failed 0 · other 0 · throttled 0 · mean attempt 50.0ms",
            "Rates surplus: 5.00 starts/s · paused · HTTP 429 1",
            "Rates unused_market: 5.00 starts/s · normal · HTTP 429 0",
        ] {
            assert!(out.contains(expected), "missing {expected:?} in:\n{out}");
        }
    }

    #[test]
    fn history_is_validated_and_pretty_printed() {
        let pretty = pretty_history("requests", br#"[{"request_id":1,"pid":2}]"#).unwrap();
        assert_eq!(
            pretty,
            "[\n  {\n    \"pid\": 2,\n    \"request_id\": 1\n  }\n]"
        );
        assert!(pretty_history("requests", br#"{"ready":true}"#).is_err());
        assert!(pretty_history("metrics", b"not json").is_err());
        let health = pretty_history(
            "health",
            br#"{"ready":true,"bytes":12,"retention_days":7,"dropped":0,"write_errors":0}"#,
        )
        .unwrap();
        assert!(health.contains("\"retention_days\": 7"));
        assert!(pretty_history("health", br#"{"ready":true}"#).is_err());
    }

    #[test]
    fn doctor_renders_summary_rates_and_health_deterministically() {
        let status: Status = serde_json::from_value(json!({
            "worker_pid": 10,
            "policy_revision": 3,
            "draining": false,
            "waiting": 2,
            "queue": {"reasons":{"venue_pacing":1,"supply_probe":1},"pending_grants":0,"p50_ms":7,"p95_ms":44,"p99_ms":44,"oldest_ms":44,"oldest_ready_ms":0,"eligible_idle_slots":0},
            "dispatch_delay_ms": [1,5,7],
            "incoming_per_second": 5.3,
            "completed_per_second": 5.1,
            "cloud_busy": 1,
            "cloud_limit": 8,
            "inflight": 3,
            "ledger": {"arrived": 9, "cloud": 4, "local": 2, "failovers": 1, "rejected": 1, "spend": 25},
            "rate_limit": {"starts_per_second": 20.0, "responses_429": 0, "cooldown_ms": 0, "recovering": false, "cooldowns": 0},
            "venue_rate_limits": {
                "unused_market": {"starts_per_second": 5.0, "responses_429": 2, "cooldown_ms": 50, "recovering": false, "cooldowns": 1},
                "surplus": {"starts_per_second": 10.0, "responses_429": 0, "cooldown_ms": 0, "recovering": true, "cooldowns": 0}
            },
            "durable": {"state": "ready", "counters": {"attempts": 4, "completed": 3, "failed": 1, "unknown": 0, "cost_micro": 25}}
        }))
        .unwrap();
        let health: Health = serde_json::from_value(json!({
            "ready": false, "bytes": 100, "retention_days": 7, "dropped": 2, "write_errors": 1
        }))
        .unwrap();
        let out = render_doctor(&status, &health);
        assert!(out.contains(
            "Summary: arrived 9 · cloud 4 · local 2 · failovers 1 · rejected 1 · spend 25µ$"
        ));
        assert!(out.contains("First dispatch: p50 1ms · p95 5ms · p99 7ms"));
        assert!(out.contains("Waiting supply_probe: 1"));
        assert!(out.contains("Unaccounted waiting: 0"));
        assert!(out.contains("5.3 incoming/s · 5.1 completed/s"));
        assert!(out.find("Rates surplus").unwrap() < out.find("Rates unused_market").unwrap());
        assert!(out.contains("Rates unused_market: 5.00 starts/s · paused · HTTP 429 2"));
        assert!(out.contains("Durable: ready · attempts 4 · completed 3 · failed 1 (unknown 0)"));
        assert!(out.contains(
            "History: not ready · bytes 100 · retention 7 days · dropped 2 · write errors 1"
        ));
    }
}
