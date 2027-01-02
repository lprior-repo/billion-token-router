use super::{
    Attempt, Cause, Dispatch, FailureDetail, Gpu, Lane, Outcome, RequestId, Shell, Upstream, Venue,
};
use axum::{
    Json,
    extract::{Path, State, rejection::PathRejection},
    http::{StatusCode, header},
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
    lane: Option<LaneKind>,
    stream: Option<bool>,
    unused_incompatible: bool,
    blocked_venues: Vec<&'static str>,
    attempts: Vec<AttemptTrace>,
    attempts_truncated: bool,
    response_status: Option<u16>,
    elapsed_ms: Option<u64>,
    stream_completed: Option<bool>,
}

impl RequestTrace {
    fn new(id: RequestId) -> Self {
        Self {
            worker_pid: std::process::id(),
            request_id: id.get(),
            lane: None,
            stream: None,
            unused_incompatible: false,
            blocked_venues: Vec::new(),
            attempts: Vec::new(),
            attempts_truncated: false,
            response_status: None,
            elapsed_ms: None,
            stream_completed: None,
        }
    }
}

#[derive(Default)]
pub(super) struct Traces {
    requests: Mutex<BTreeMap<u64, RequestTrace>>,
}

impl Traces {
    fn get_or_insert(
        requests: &mut BTreeMap<u64, RequestTrace>,
        id: RequestId,
    ) -> Option<&mut RequestTrace> {
        let key = id.get();
        if !requests.contains_key(&key) && requests.len() >= MAX_REQUESTS {
            let (&oldest, _) = requests.first_key_value()?;
            if key <= oldest {
                return None;
            }
            requests.pop_first();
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
        if let Some(request) = Self::get_or_insert(&mut requests, id) {
            request.lane = Some(lane);
            request.stream = Some(stream);
            request.unused_incompatible = incompatible;
            request.blocked_venues = blocked_venues;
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
        let mut requests = self.requests.lock();
        if let Some(request) = requests.get_mut(&id.get()) {
            if request.attempts.len() < MAX_ATTEMPTS {
                request.attempts.push(trace);
            } else {
                request.attempts_truncated = true;
            }
        }
    }

    pub(super) fn response(&self, id: RequestId, status: u16, elapsed: Duration) {
        let elapsed_ms = millis(elapsed);
        let mut requests = self.requests.lock();
        if let Some(request) = Self::get_or_insert(&mut requests, id) {
            request.response_status = Some(status);
            request.elapsed_ms = Some(elapsed_ms);
        }
    }

    pub(super) fn stream_end(&self, id: RequestId, completed: bool) {
        let mut requests = self.requests.lock();
        if let Some(request) = requests.get_mut(&id.get()) {
            request.stream_completed = Some(completed);
        }
    }

    fn get(&self, pid: u32, id: u64) -> Option<RequestTrace> {
        self.requests
            .lock()
            .get(&id)
            .filter(|request| request.worker_pid == pid)
            .cloned()
    }
}

fn millis(elapsed: Duration) -> u64 {
    u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
}

pub(super) async fn request<U: Upstream>(
    State(shell): State<Shell<U>>,
    path: Result<Path<(u32, u64)>, PathRejection>,
) -> Response {
    let trace = match path {
        Ok(Path((pid, id))) => shell.hub.traces.get(pid, id),
        Err(_) => None,
    };
    match trace {
        Some(trace) => ([(header::CACHE_CONTROL, "no-store")], Json(trace)).into_response(),
        None => (StatusCode::NOT_FOUND, [(header::CACHE_CONTROL, "no-store")]).into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn late_responses_cannot_displace_recent_requests() {
        let traces = Traces::default();
        let pid = std::process::id();
        let first = RequestId::new(1);
        traces.admit(first, Lane::Auto, true, 0, false);
        for id in 2..=MAX_REQUESTS as u64 + 1 {
            traces.response(RequestId::new(id), 400, Duration::ZERO);
        }
        traces.response(first, 200, Duration::ZERO);
        traces.stream_end(first, true);
        assert!(traces.get(pid, 1).is_none());
        assert_eq!(traces.requests.lock().len(), MAX_REQUESTS);
        assert_eq!(
            traces.get(pid, 2).and_then(|r| r.response_status),
            Some(400)
        );
    }
}
