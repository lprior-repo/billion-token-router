use anyhow::{Result, bail};
use billion_token_router::plan::ContextSource;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures_util::StreamExt;
use serde::Deserialize;
use serde_json::Value;
use std::{collections::BTreeMap, fmt::Write as _, time::Duration};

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
        assert!(out.find("Rates surplus").unwrap() < out.find("Rates unused_market").unwrap());
        assert!(out.contains("Rates unused_market: 5.00 starts/s · paused · HTTP 429 2"));
        assert!(out.contains("Durable: ready · attempts 4 · completed 3 · failed 1 (unknown 0)"));
        assert!(out.contains(
            "History: not ready · bytes 100 · retention 7 days · dropped 2 · write errors 1"
        ));
    }
}
