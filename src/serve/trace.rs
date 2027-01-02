use super::{
    Attempt, Cause, Dispatch, FailureDetail, Gpu, Lane, Outcome, Refusal, RequestId, Shell, Tokens,
    Upstream, Venue,
};
use crate::plan::ContextSource;
use axum::{
    Json,
    extract::{Path, RawQuery, State, rejection::PathRejection},
    http::{HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use parking_lot::Mutex;
use serde::Serialize;
use std::{collections::BTreeMap, time::Duration};

const MAX_REQUESTS: usize = 1024;
const MAX_ATTEMPTS: usize = 32;

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum GpuKind {
    Rtx5090,
    Rtx3090,
}

impl From<Gpu> for GpuKind {
    fn from(gpu: Gpu) -> Self {
        match gpu {
            Gpu::Rtx5090 => Self::Rtx5090,
            Gpu::Rtx3090 => Self::Rtx3090,
        }
    }
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum LaneKind {
    Auto,
    Main,
    Economy,
    Local,
    Pinned(GpuKind),
}

impl From<Lane> for LaneKind {
    fn from(lane: Lane) -> Self {
        match lane {
            Lane::Auto => Self::Auto,
            Lane::Main => Self::Main,
            Lane::Economy => Self::Economy,
            Lane::Local => Self::Local,
            Lane::Pinned(gpu) => Self::Pinned(gpu.into()),
        }
    }
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum VenueKind {
    UnusedMarket,
    Surplus,
    Local,
}

impl From<Venue> for VenueKind {
    fn from(venue: Venue) -> Self {
        match venue {
            Venue::UnusedMarket => Self::UnusedMarket,
            Venue::Surplus => Self::Surplus,
        }
    }
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum OutcomeKind {
    Committed,
    Failed,
    Uncertain,
    Revoked,
    DurableError,
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum CauseKind {
    Connect,
    Timeout,
    Status(u16),
    Stream,
}

impl From<Cause> for CauseKind {
    fn from(cause: Cause) -> Self {
        match cause {
            Cause::Connect => Self::Connect,
            Cause::Timeout => Self::Timeout,
            Cause::Status(status) => Self::Status(status),
            Cause::Stream => Self::Stream,
        }
    }
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum ErrorClass {
    SupplyUnavailable,
    CreditExhausted,
    Status(u16),
}

impl ErrorClass {
    fn from_detail(detail: &FailureDetail) -> Self {
        let body = detail.body.as_ref();
        if ai_deals_core::wire::supply_unavailable(body) {
            Self::SupplyUnavailable
        } else if ai_deals_core::wire::credit_exhausted(body) {
            Self::CreditExhausted
        } else {
            Self::Status(detail.status.as_u16())
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum RefusalKind {
    Context,
    Busy,
    Duplicate,
    Exhausted,
    Waited,
}

impl From<Refusal> for RefusalKind {
    fn from(refusal: Refusal) -> Self {
        match refusal {
            Refusal::Context => Self::Context,
            Refusal::Busy => Self::Busy,
            Refusal::Duplicate => Self::Duplicate,
            Refusal::Exhausted => Self::Exhausted,
            Refusal::Waited => Self::Waited,
        }
    }
}

#[derive(Clone, Serialize)]
struct AttemptTrace {
    venue: VenueKind,
    model: Option<String>,
    gpu: Option<GpuKind>,
    max_tokens: u32,
    input_quote_micros: Option<u64>,
    output_quote_micros: Option<u64>,
    elapsed_ms: u64,
    finished_at_ms: i64,
    outcome: OutcomeKind,
    cause: Option<CauseKind>,
    error_class: Option<ErrorClass>,
}

impl AttemptTrace {
    fn new(dispatch: &Dispatch, elapsed: Duration, outcome: &Outcome) -> Self {
        let (venue, model, gpu, input_quote_micros, output_quote_micros) = match &dispatch.attempt {
            Attempt::Cloud(route) => (
                route.venue.into(),
                Some(route.model.as_str().to_owned()),
                None,
                Some(route.max_input().get()),
                Some(route.output.get()),
            ),
            Attempt::Local(gpu) => (VenueKind::Local, None, Some((*gpu).into()), None, None),
        };
        let (outcome, cause, detail) = match outcome {
            Outcome::Committed(_) => (OutcomeKind::Committed, None, None),
            Outcome::Failed(cause, detail, _, _) => {
                (OutcomeKind::Failed, Some((*cause).into()), detail.as_ref())
            }
            Outcome::Uncertain(cause, _) => (OutcomeKind::Uncertain, Some((*cause).into()), None),
            Outcome::Revoked => (OutcomeKind::Revoked, None, None),
            Outcome::Durable(_) => (OutcomeKind::DurableError, None, None),
        };
        Self {
            venue,
            model,
            gpu,
            max_tokens: dispatch.max_tokens.get(),
            input_quote_micros,
            output_quote_micros,
            elapsed_ms: millis(elapsed),
            finished_at_ms: crate::heartbeat::now().get(),
            outcome,
            cause,
            error_class: detail.map(ErrorClass::from_detail),
        }
    }
}

#[derive(Clone, Serialize)]
struct RequestTrace {
    worker_pid: u32,
    request_id: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    client: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    role: Option<&'static str>,
    at_ms: u64,
    policy_revision: u64,
    first_dispatch_delay_ms: Option<u64>,
    lane: Option<LaneKind>,
    stream: Option<bool>,
    unused_incompatible: bool,
    blocked_venues: Vec<&'static str>,
    attempts: Vec<AttemptTrace>,
    attempts_truncated: bool,
    response_status: Option<u16>,
    elapsed_ms: Option<u64>,
    stream_completed: Option<bool>,
    stream_duration_ms: Option<u64>,
    recovered_after_retry: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    refusal: Option<RefusalKind>,
    #[serde(skip_serializing_if = "Option::is_none")]
    context_tokens: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    context_source: Option<ContextSource>,
    #[serde(skip_serializing_if = "Option::is_none")]
    context_estimate: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    context_limit: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    remaining_context: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    actual_prompt_tokens: Option<u32>,
    cancelled: bool,
    #[serde(skip)]
    response_at_ms: Option<u64>,
    #[serde(skip)]
    stream_ended_at_ms: Option<u64>,
}

impl RequestTrace {
    fn finished(&self) -> bool {
        self.cancelled
            || self
                .response_status
                .is_some_and(|status| !(200..300).contains(&status))
            || (self.response_status.is_some()
                && (self.stream != Some(true) || self.stream_completed.is_some()))
    }

    fn new(id: RequestId) -> Self {
        Self {
            worker_pid: std::process::id(),
            request_id: id.get(),
            client: None,
            role: None,
            at_ms: epoch_ms(),
            policy_revision: crate::policy::current().revision(),
            first_dispatch_delay_ms: None,
            lane: None,
            stream: None,
            unused_incompatible: false,
            blocked_venues: Vec::new(),
            attempts: Vec::new(),
            attempts_truncated: false,
            response_status: None,
            elapsed_ms: None,
            stream_completed: None,
            stream_duration_ms: None,
            recovered_after_retry: None,
            refusal: None,
            context_tokens: None,
            context_source: None,
            context_estimate: None,
            context_limit: None,
            remaining_context: None,
            actual_prompt_tokens: None,
            cancelled: false,
            response_at_ms: None,
            stream_ended_at_ms: None,
        }
    }
}

enum Insertion {
    Admission,
    Update,
}

#[derive(Default)]
pub(super) struct Traces {
    requests: Mutex<BTreeMap<u64, RequestTrace>>,
    pub(super) history: Option<crate::observation::Client>,
}

impl Traces {
    pub(super) fn new(client: Option<crate::observation::Client>) -> Self {
        Self {
            requests: Mutex::new(BTreeMap::new()),
            history: client,
        }
    }
    fn get_or_insert(
        requests: &mut BTreeMap<u64, RequestTrace>,
        id: RequestId,
        insertion: Insertion,
    ) -> Option<&mut RequestTrace> {
        let key = id.get();
        if !requests.contains_key(&key) && requests.len() >= MAX_REQUESTS {
            let (&newest, _) = requests.last_key_value()?;
            let evict = requests
                .iter()
                .find(|(_, request)| request.finished())
                .or_else(|| requests.first_key_value())
                .map(|(&id, _)| id)?;
            let cutoff = match insertion {
                Insertion::Admission => evict,
                Insertion::Update => newest,
            };
            if key <= cutoff {
                return None;
            }
            requests.remove(&evict);
        }
        Some(requests.entry(key).or_insert_with(|| RequestTrace::new(id)))
    }

    pub(super) fn admit(
        &self,
        id: RequestId,
        lane: Lane,
        stream: bool,
        blocked_venues: u8,
        incompatible: bool,
    ) {
        let lane = lane.into();
        let blocked_venues: Vec<_> = Venue::ALL
            .into_iter()
            .filter(|venue| blocked_venues & venue.bit() != 0)
            .map(|venue| venue.as_str())
            .collect();
        let mut requests = self.requests.lock();
        if let Some(request) = Self::get_or_insert(&mut requests, id, Insertion::Admission) {
            request.lane = Some(lane);
            request.stream = Some(stream);
            request.unused_incompatible = incompatible;
            request.blocked_venues = blocked_venues;
        }
    }

    pub(super) fn context(
        &self,
        id: RequestId,
        headers: &axum::http::HeaderMap,
        context: crate::plan::Context,
        estimate: Tokens,
    ) {
        let client = headers
            .get("x-ai-deals-client")
            .and_then(|value| value.to_str().ok())
            .map(|value| match value {
                "omp" => "omp",
                "rig" => "rig",
                "jcode" => "jcode",
                _ => "unknown",
            })
            .unwrap_or("unknown");
        let role = headers
            .get("x-ai-deals-role")
            .and_then(|value| value.to_str().ok())
            .map(|value| match value {
                "primary" => "primary",
                "subagent" => "subagent",
                "side_turn" => "side_turn",
                "compaction" => "compaction",
                _ => "unknown",
            })
            .unwrap_or("unknown");
        let estimate = estimate.get();
        let limit = crate::plan::CONTEXT_LIMIT;
        let mut requests = self.requests.lock();
        if let Some(request) = Self::get_or_insert(&mut requests, id, Insertion::Update) {
            request.client = Some(client);
            request.role = Some(role);
            request.context_estimate = Some(estimate);
            request.context_limit = Some(limit);
            request.remaining_context =
                Some(ai_deals_core::core::remaining_context(context.tokens.get()));
            request.context_tokens = Some(context.tokens.get());
            request.context_source = Some(context.source);
        }
    }

    pub(super) fn usage(&self, id: RequestId, usage: Option<super::Usage>) {
        let mut requests = self.requests.lock();
        if let Some(request) = requests.get_mut(&id.get())
            && let Some(usage) = usage
        {
            let prompt = usage.prompt.get();
            if prompt != 0 {
                request.actual_prompt_tokens = Some(prompt);
            }
        }
    }

    pub(super) fn refusal(
        &self,
        id: RequestId,
        refusal: Refusal,
        context: Tokens,
        source: ContextSource,
    ) {
        let mut requests = self.requests.lock();
        if let Some(request) = Self::get_or_insert(&mut requests, id, Insertion::Update) {
            request.refusal = Some(refusal.into());
            request.context_tokens = Some(context.get());
            request.context_source = Some(source);
        }
    }

    pub(super) fn attempt(
        &self,
        id: RequestId,
        dispatch: &Dispatch,
        elapsed: Duration,
        outcome: &Outcome,
    ) {
        let trace = AttemptTrace::new(dispatch, elapsed, outcome);
        let finished_at_ms = trace.finished_at_ms;
        let elapsed_ms = trace.elapsed_ms;
        let mut requests = self.requests.lock();
        if let Some(request) = requests.get_mut(&id.get()) {
            if request.first_dispatch_delay_ms.is_none() {
                request.first_dispatch_delay_ms = Some(
                    u64::try_from(finished_at_ms)
                        .unwrap_or(0)
                        .saturating_sub(elapsed_ms)
                        .saturating_sub(request.at_ms),
                );
            }
            if matches!(outcome, Outcome::Committed(_)) && request.stream_completed != Some(false) {
                request.recovered_after_retry = Some(
                    request
                        .attempts
                        .iter()
                        .any(|attempt| !matches!(attempt.outcome, OutcomeKind::Committed)),
                );
            }
            if request.attempts.len() < MAX_ATTEMPTS {
                request.attempts.push(trace);
            } else {
                request.attempts_truncated = true;
            }
        }
    }

    pub(super) fn response(&self, id: RequestId, status: u16, elapsed: Duration) {
        let elapsed_ms = millis(elapsed);
        let now = epoch_ms();
        let snapshot = {
            let mut requests = self.requests.lock();
            let Some(request) = Self::get_or_insert(&mut requests, id, Insertion::Update) else {
                return;
            };
            request.response_status = Some(status);
            request.elapsed_ms = Some(elapsed_ms);
            request.response_at_ms = Some(now);
            if let Some(ended) = request.stream_ended_at_ms {
                request.stream_duration_ms = Some(ended.saturating_sub(now));
            }
            request.clone()
        };
        self.submit(snapshot);
    }

    pub(super) fn stream_end(&self, id: RequestId, completed: bool) {
        let now = epoch_ms();
        let snapshot = {
            let mut requests = self.requests.lock();
            let Some(request) = requests.get_mut(&id.get()) else {
                return;
            };
            request.stream_completed = Some(completed);
            if !completed {
                request.recovered_after_retry = Some(false);
            }
            request.stream_ended_at_ms = Some(now);
            if let Some(response) = request.response_at_ms {
                request.stream_duration_ms = Some(now.saturating_sub(response));
            }
            if request.response_status.is_none() {
                return;
            }
            request.clone()
        };
        self.submit(snapshot);
    }

    pub(super) fn cancelled(&self, id: RequestId) {
        let snapshot = {
            let mut requests = self.requests.lock();
            let Some(request) = Self::get_or_insert(&mut requests, id, Insertion::Update) else {
                return;
            };
            request.cancelled = true;
            request.clone()
        };
        self.submit(snapshot);
    }

    fn submit(&self, trace: RequestTrace) {
        let Some(client) = self.history.as_ref() else {
            return;
        };
        let Ok(data) = serde_json::to_value(&trace) else {
            return;
        };
        let requests = self.requests.lock();
        let Some(current) = requests.get(&trace.request_id) else {
            return;
        };
        if current.response_status != trace.response_status
            || current.stream_completed != trace.stream_completed
            || current.stream_duration_ms != trace.stream_duration_ms
            || current.cancelled != trace.cancelled
        {
            return;
        }
        client.submit(crate::observation::Record::Trace {
            pid: trace.worker_pid,
            id: trace.request_id,
            at_ms: trace.at_ms,
            data,
        });
    }

    fn get(&self, pid: u32, id: u64) -> Option<RequestTrace> {
        let now = epoch_ms();
        self.requests
            .lock()
            .get(&id)
            .filter(|request| {
                request.worker_pid == pid
                    && !crate::observation::policy::expired(request.at_ms, now)
            })
            .cloned()
    }
}

fn millis(elapsed: Duration) -> u64 {
    u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
}

fn epoch_ms() -> u64 {
    crate::heartbeat::now().get().max(0) as u64
}

fn no_store(mut response: Response) -> Response {
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

fn history_response<T: Serialize>(result: anyhow::Result<T>) -> Response {
    match result {
        Ok(value) => no_store(Json(value).into_response()),
        Err(_) => no_store(StatusCode::SERVICE_UNAVAILABLE.into_response()),
    }
}

fn parse_before(query: Option<String>) -> Result<Option<u64>, StatusCode> {
    let Some(query) = query else {
        return Ok(None);
    };
    let Some(value) = query.strip_prefix("before_ms=") else {
        return Err(StatusCode::BAD_REQUEST);
    };
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(StatusCode::BAD_REQUEST);
    }
    value
        .parse::<u64>()
        .map(Some)
        .map_err(|_| StatusCode::BAD_REQUEST)
}

pub(super) async fn request<U: Upstream>(
    State(shell): State<Shell<U>>,
    path: Result<Path<(u32, u64)>, PathRejection>,
) -> Response {
    let Ok(Path((pid, id))) = path else {
        return no_store(StatusCode::NOT_FOUND.into_response());
    };
    if let Some(trace) = shell.hub.traces.get(pid, id) {
        return no_store(Json(trace).into_response());
    }
    let Some(client) = shell.hub.traces.history.as_ref() else {
        return no_store(StatusCode::NOT_FOUND.into_response());
    };
    match client.get(pid, id).await {
        Ok(Some(trace)) => no_store(Json(trace).into_response()),
        Ok(None) => no_store(StatusCode::NOT_FOUND.into_response()),
        Err(_) => no_store(StatusCode::SERVICE_UNAVAILABLE.into_response()),
    }
}

pub(super) async fn history<U: Upstream>(
    State(shell): State<Shell<U>>,
    Path(kind): Path<String>,
    RawQuery(query): RawQuery,
) -> Response {
    if matches!(kind.as_str(), "requests" | "metrics")
        && let Some(query) = query.as_deref()
        && let Some(cursor) = query.strip_prefix("cursor=")
    {
        let metrics = kind == "metrics";
        let (prefix, len) = if metrics { ("6d", 34) } else { ("74", 42) };
        let cursor = if cursor == "start" {
            None
        } else if cursor.len() == len
            && cursor.starts_with(prefix)
            && cursor.bytes().all(|byte| byte.is_ascii_hexdigit())
        {
            Some(cursor.to_owned())
        } else {
            return no_store(StatusCode::BAD_REQUEST.into_response());
        };
        let Some(client) = shell.hub.traces.history.as_ref() else {
            return no_store(StatusCode::SERVICE_UNAVAILABLE.into_response());
        };
        return match client.page(metrics, 100, cursor).await {
            Ok((values, next)) => {
                let mut response = no_store(Json(values).into_response());
                if let Some(next) = next {
                    match HeaderValue::from_bytes(next.as_bytes()) {
                        Ok(next) => {
                            response
                                .headers_mut()
                                .insert("x-ai-deals-next-cursor", next);
                        }
                        Err(_) => {
                            return no_store(StatusCode::SERVICE_UNAVAILABLE.into_response());
                        }
                    }
                }
                response
            }
            Err(_) => no_store(StatusCode::SERVICE_UNAVAILABLE.into_response()),
        };
    }
    let before = match parse_before(query) {
        Ok(before) => before,
        Err(status) => return no_store(status.into_response()),
    };
    if !matches!(kind.as_str(), "requests" | "metrics" | "health") {
        return no_store(StatusCode::NOT_FOUND.into_response());
    }
    let Some(client) = shell.hub.traces.history.as_ref() else {
        return no_store(StatusCode::SERVICE_UNAVAILABLE.into_response());
    };
    match kind.as_str() {
        "requests" => {
            let result = match before {
                Some(before_ms) => client.before(false, 100, before_ms).await,
                None => client.recent(false, 100).await,
            };
            history_response(result)
        }
        "metrics" => {
            let result = match before {
                Some(before_ms) => client.before(true, 100, before_ms).await,
                None => client.recent(true, 100).await,
            };
            history_response(result)
        }
        "health" => history_response(client.health().await),
        _ => no_store(StatusCode::NOT_FOUND.into_response()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn late_responses_cannot_displace_recent_requests() {
        let traces = Traces::default();
        let pid = std::process::id();
        for id in 1..=MAX_REQUESTS as u64 {
            traces.response(RequestId::new(id), 400, Duration::ZERO);
        }
        traces.response(RequestId::new(MAX_REQUESTS as u64 + 1), 400, Duration::ZERO);
        assert!(traces.get(pid, 1).is_none());
        traces.response(RequestId::new(1), 200, Duration::ZERO);
        traces.stream_end(RequestId::new(1), true);
        assert!(traces.get(pid, 1).is_none());
        assert_eq!(traces.requests.lock().len(), MAX_REQUESTS);
        assert_eq!(
            traces
                .get(pid, MAX_REQUESTS as u64 + 1)
                .and_then(|r| r.response_status),
            Some(400)
        );
    }

    #[test]
    fn active_stream_survives_finished_request_churn() {
        let traces = Traces::default();
        let pid = std::process::id();
        let active = RequestId::new(1);
        traces.admit(active, Lane::Auto, true, 0, false);
        for id in 2..=MAX_REQUESTS as u64 * 2 {
            let id = RequestId::new(id);
            traces.admit(id, Lane::Auto, false, 0, false);
            traces.response(id, 400, Duration::ZERO);
        }
        assert_eq!(traces.requests.lock().len(), MAX_REQUESTS);
        assert_eq!(
            traces
                .get(pid, active.get())
                .and_then(|r| r.response_status),
            None
        );
        traces.response(active, 200, Duration::ZERO);
        for id in MAX_REQUESTS as u64 * 2 + 1..=MAX_REQUESTS as u64 * 3 {
            let id = RequestId::new(id);
            traces.admit(id, Lane::Auto, false, 0, false);
            traces.response(id, 400, Duration::ZERO);
        }
        assert!(traces.get(pid, active.get()).is_some());
        traces.stream_end(active, true);
        let settled = traces.get(pid, active.get()).map(|request| {
            (
                request.response_status,
                request.stream_completed,
                request.stream_duration_ms,
            )
        });
        assert!(matches!(settled, Some((Some(200), Some(true), Some(_)))));
        assert_eq!(traces.requests.lock().len(), MAX_REQUESTS);
    }

    #[test]
    fn error_stream_is_evicted_before_active_stream() {
        let traces = Traces::default();
        let pid = std::process::id();
        let active = RequestId::new(1);
        let error = RequestId::new(2);
        traces.admit(active, Lane::Auto, true, 0, false);
        traces.admit(error, Lane::Auto, true, 0, false);
        traces.response(error, 400, Duration::ZERO);
        for id in 3..=MAX_REQUESTS as u64 {
            traces.admit(RequestId::new(id), Lane::Auto, false, 0, false);
        }
        traces.admit(
            RequestId::new(MAX_REQUESTS as u64 + 1),
            Lane::Auto,
            false,
            0,
            false,
        );
        assert!(traces.get(pid, active.get()).is_some());
        assert!(traces.get(pid, error.get()).is_none());
        assert_eq!(traces.requests.lock().len(), MAX_REQUESTS);
    }

    #[test]
    fn out_of_order_admission_can_fill_an_older_hole() {
        let traces = Traces::default();
        let pid = std::process::id();
        for id in 1..=MAX_REQUESTS as u64 {
            let id = RequestId::new(id);
            traces.admit(id, Lane::Auto, false, 0, false);
            traces.response(id, 200, Duration::ZERO);
        }
        let delayed = MAX_REQUESTS as u64 - 1;
        traces.requests.lock().remove(&delayed);
        traces.admit(
            RequestId::new(MAX_REQUESTS as u64 + 1),
            Lane::Auto,
            false,
            0,
            false,
        );
        traces.admit(RequestId::new(delayed), Lane::Auto, false, 0, false);
        assert!(traces.get(pid, 1).is_none());
        assert!(traces.get(pid, delayed).is_some());
        assert!(traces.get(pid, MAX_REQUESTS as u64 + 1).is_some());
        assert_eq!(traces.requests.lock().len(), MAX_REQUESTS);
    }

    #[test]
    fn stale_update_cannot_evict_an_older_finished_candidate() {
        let traces = Traces::default();
        let pid = std::process::id();
        let active = RequestId::new(1);
        let stale = RequestId::new(2);
        traces.admit(active, Lane::Auto, true, 0, false);
        for id in 2..=MAX_REQUESTS as u64 {
            let id = RequestId::new(id);
            traces.admit(id, Lane::Auto, false, 0, false);
            traces.response(id, 400, Duration::ZERO);
        }
        let newest = RequestId::new(MAX_REQUESTS as u64 + 1);
        traces.admit(newest, Lane::Auto, false, 0, false);
        traces.response(newest, 400, Duration::ZERO);
        assert!(traces.get(pid, stale.get()).is_none());
        traces.response(active, 200, Duration::ZERO);
        traces.stream_end(active, true);
        traces.response(stale, 500, Duration::ZERO);
        let current = traces.get(pid, active.get());
        assert_eq!(
            current.as_ref().and_then(|request| request.response_status),
            Some(200)
        );
        assert_eq!(
            current.and_then(|request| request.stream_completed),
            Some(true)
        );
        assert!(traces.get(pid, stale.get()).is_none());
        assert!(traces.get(pid, newest.get()).is_some());
        assert_eq!(traces.requests.lock().len(), MAX_REQUESTS);
    }

    #[test]
    fn before_query_is_strict() {
        assert_eq!(parse_before(None), Ok(None));
        assert_eq!(parse_before(Some("before_ms=42".into())), Ok(Some(42)));
        for query in [
            "before_ms=",
            "before_ms=-1",
            "before_ms=1x",
            "limit=1",
            "before_ms=1&x=2",
        ] {
            assert_eq!(
                parse_before(Some(query.into())),
                Err(StatusCode::BAD_REQUEST)
            );
        }
    }

    #[test]
    fn lookups_drop_traces_older_than_a_week() {
        let traces = Traces::default();
        let pid = std::process::id();
        let id = RequestId::new(7);
        traces.admit(id, Lane::Auto, false, 0, false);
        traces.requests.lock().entry(7).and_modify(|r| {
            r.at_ms = epoch_ms().saturating_sub(604_800_001);
        });
        assert!(traces.get(pid, 7).is_none());
        traces.requests.lock().entry(7).and_modify(|r| {
            r.at_ms = epoch_ms();
        });
        assert!(traces.get(pid, 7).is_some());
    }
}
