use ai_deals_core::{
    core::{Arrival, Attempt, Cause, Dispatch, Lane, Refusal, Status, WAIT_LIMIT_MS, WINDOW},
    domain::{Gpu, Millis, RequestId, SellerId, SessionId, Tokens},
    wire::{Body as Request, estimate_context},
};
use axum::http::{HeaderMap, StatusCode, header};
use serde_json::{Value, json};
use std::{borrow::Cow, fmt::Write as _, time::Duration};

#[derive(Clone)]
pub struct Tuning {
    pub no_local: bool,
    pub surplus: String,
    pub cloud_first: Duration,
    pub local_first: Duration,
    pub idle: Duration,
    /// Longest sleep between ticks. The core's own deadlines set the rest.
    pub tick: Duration,
    pub poll: Duration,
    pub redaction: crate::scrub::Policy,
}

impl Default for Tuning {
    fn default() -> Self {
        Self {
            no_local: false,
            surplus: crate::SURPLUS.to_owned(),
            cloud_first: Duration::from_secs(120),
            local_first: Duration::from_secs(300),
            idle: Duration::from_secs(300),
            tick: Duration::from_secs(30),
            poll: Duration::from_secs(30),
            redaction: crate::scrub::Policy::default(),
        }
    }
}

pub fn header_str<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name)?.to_str().ok()
}

pub(crate) fn bearer(headers: &HeaderMap) -> Option<&str> {
    let (scheme, token) = header_str(headers, header::AUTHORIZATION.as_str())?.split_once(' ')?;
    let token = token.trim();
    (scheme.eq_ignore_ascii_case("bearer") && !token.is_empty() && token != "local")
        .then_some(token)
}

pub(crate) fn session(headers: &HeaderMap) -> Option<SessionId> {
    SessionId::try_from(header_str(headers, "x-ai-deals-session")?).ok()
}

pub fn arrival(id: RequestId, headers: &HeaderMap, body: &Request<'_>, len: usize) -> Arrival {
    let context = header_str(headers, "x-ai-deals-context")
        .and_then(|v| v.trim().parse::<u32>().ok())
        .map_or_else(|| estimate_context(len), Tokens::new);
    Arrival {
        id,
        root: header_str(headers, "x-ai-deals-root")
            .and_then(|s| SessionId::try_from(s).ok())
            .or_else(|| body.root.clone()),
        session: session(headers)
            .or_else(|| body.session.clone())
            .or_else(|| body.opening()),
        lane: if bearer(headers).is_some() {
            body.lane
        } else {
            Lane::Local
        },
        only: body.only.clone(),
        context,
        requested: body.requested.unwrap_or(Tokens::new(u32::MAX)),
    }
}

pub enum SegmentedBody {
    Single(Vec<u8>),
    Split {
        frames: std::vec::IntoIter<bytes::Bytes>,
        remaining: u64,
    },
}

impl SegmentedBody {
    fn new(request: &Request<'_>, dispatch: &Dispatch) -> Self {
        if request.shared_len() < 4096 {
            let mut out = Vec::new();
            request.render(dispatch, &mut out);
            return Self::Single(out);
        }
        let mut frames = Vec::new();
        let mut control = Vec::with_capacity(512);
        request.render_parts(dispatch, &mut control, |prefix, bytes| {
            if bytes.len() < 4096 {
                prefix.extend_from_slice(bytes);
            } else {
                frames.push(bytes::Bytes::from(std::mem::take(prefix)));
                frames.push(bytes.clone());
            }
        });
        frames.push(bytes::Bytes::from(control));
        Self::Split {
            remaining: frames.iter().map(|frame| frame.len() as u64).sum(),
            frames: frames.into_iter(),
        }
    }
}

impl http_body::Body for SegmentedBody {
    type Data = bytes::Bytes;
    type Error = std::convert::Infallible;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        let frame = match &mut *self {
            Self::Single(data) => {
                (!data.is_empty()).then(|| bytes::Bytes::from(std::mem::take(data)))
            }
            Self::Split { frames, remaining } => frames
                .next()
                .inspect(|frame| *remaining -= frame.len() as u64),
        };
        std::task::Poll::Ready(frame.map(|data| Ok(http_body::Frame::data(data))))
    }

    fn is_end_stream(&self) -> bool {
        self.size_hint().exact() == Some(0)
    }

    fn size_hint(&self) -> http_body::SizeHint {
        http_body::SizeHint::with_exact(match self {
            Self::Single(data) => data.len() as u64,
            Self::Split { remaining, .. } => *remaining,
        })
    }
}

#[test]
fn only_the_explicit_prefix_pins_a_model() -> anyhow::Result<()> {
    let mut headers = HeaderMap::new();
    headers.insert(header::AUTHORIZATION, "Bearer key".parse()?);
    for (name, only) in [
        ("only/gpt-6-luna", Some("gpt-6-luna")),
        ("ai-deals/only/gpt-6-luna", Some("gpt-6-luna")),
        ("only/local", Some("local")),
        ("gpt-6-luna", None),
        ("ai-deals/auto", None),
        ("only", None),
        ("not a model!", None),
    ] {
        let raw = serde_json::to_vec(&json!({"model": name, "messages": []}))?;
        let request = Request::parse(&raw)?;
        let arrival = arrival(RequestId::new(1), &headers, &request, raw.len());
        assert_eq!(arrival.lane, Lane::Auto, "{name}");
        assert_eq!(arrival.only.as_ref().map(|m| m.as_str()), only, "{name}");
    }
    assert!(Request::parse(br#"{"model":"only/","messages":[]}"#).is_err());
    Ok(())
}

#[tokio::test]
async fn segmented_retry_preserves_wire_bytes_and_length() -> anyhow::Result<()> {
    use http_body::Body as _;
    use http_body_util::BodyExt as _;
    for escape in ["", r"\uD800"] {
        let raw = bytes::Bytes::from(format!(
            r#"{{"model":"auto","m\u0065ssages":["{}{escape}"],"tools":["{}"],"stream":true}}"#,
            "x".repeat(8192),
            "y".repeat(4096)
        ));
        let request = Request::parse_shared(&raw)?;
        for gpu in [Gpu::Rtx5090, Gpu::Rtx3090] {
            let dispatch = Dispatch {
                attempt: Attempt::Local(gpu),
                max_tokens: Tokens::new(12),
            };
            let mut body = SegmentedBody::new(&request, &dispatch);
            let mut expected = Vec::new();
            Request::parse(&raw)?.render(&dispatch, &mut expected);
            let mut actual = Vec::new();
            while let Some(frame) = body.frame().await {
                let data = frame?
                    .into_data()
                    .map_err(|_| anyhow::anyhow!("unexpected trailer"))?;
                actual.extend_from_slice(&data);
                assert_eq!(
                    body.size_hint().exact(),
                    Some((expected.len() - actual.len()) as u64)
                );
            }
            assert_eq!(actual, expected);
            assert!(body.is_end_stream());
        }
    }
    Ok(())
}

pub struct Outbound<'a> {
    pub url: Cow<'static, str>,
    pub body: SegmentedBody,
    pub bearer: Option<&'a str>,
}

pub fn outbound<'a>(
    dispatch: &Dispatch,
    headers: &'a HeaderMap,
    tuning: &Tuning,
    request: &Request<'_>,
) -> Outbound<'a> {
    let (url, bearer) = match &dispatch.attempt {
        Attempt::Cloud(route) => (
            Cow::Owned(format!(
                "{}/min{}/v1/chat/completions",
                tuning.surplus,
                route.floor.get()
            )),
            bearer(headers),
        ),
        Attempt::Local(gpu) => {
            let url = match gpu {
                Gpu::Rtx5090 => "http://127.0.0.1:11000/v1/chat/completions",
                Gpu::Rtx3090 => "http://127.0.0.1:11001/v1/chat/completions",
            };
            (Cow::Borrowed(url), None)
        }
    };
    Outbound {
        url,
        body: SegmentedBody::new(request, dispatch),
        bearer,
    }
}

pub fn first_wait(dispatch: &Dispatch, tuning: &Tuning) -> Duration {
    match &dispatch.attempt {
        Attempt::Cloud(_) => tuning.cloud_first,
        Attempt::Local(_) => tuning.local_first,
    }
}

pub fn recv_wait() -> Duration {
    Duration::from_millis(WAIT_LIMIT_MS.unsigned_abs()) + Duration::from_secs(30)
}

pub fn cause(e: &reqwest::Error) -> Cause {
    if e.is_connect() {
        Cause::Connect
    } else if e.is_timeout() {
        Cause::Timeout
    } else {
        Cause::Stream
    }
}

pub fn seller(headers: &reqwest::header::HeaderMap) -> Option<SellerId> {
    let raw = headers.get("x-si-provider-family")?.to_str().ok()?;
    if raw.eq_ignore_ascii_case("unknown") {
        return None;
    }
    SellerId::try_from(raw).ok()
}

pub fn route_label(dispatch: &Dispatch, seller: Option<&SellerId>) -> String {
    match &dispatch.attempt {
        Attempt::Cloud(r) => format!(
            "surplus/{}@{}",
            r.model,
            seller.map_or("?", SellerId::as_str)
        ),
        Attempt::Local(g) => format!("local/{}", g.name()),
    }
}

pub fn error_json(kind: &str, message: &str) -> Value {
    json!({"error":{"message":message,"type":kind,"code":kind}})
}

pub struct Refused {
    pub status: StatusCode,
    pub body: Value,
    pub retry_after: bool,
}

pub fn refusal(refusal: Refusal, context: Tokens) -> Refused {
    match refusal {
        Refusal::Context => Refused {
            status: StatusCode::BAD_REQUEST,
            body: error_json(
                "context_length_exceeded",
                &format!(
                    "This model's maximum context length is {WINDOW} tokens. However, your messages resulted in {} tokens.",
                    context.get()
                ),
            ),
            retry_after: false,
        },
        Refusal::Busy | Refusal::Waited => Refused {
            status: StatusCode::SERVICE_UNAVAILABLE,
            body: error_json(
                "overloaded",
                "billion-token-router: admission limit or queue timeout reached",
            ),
            retry_after: true,
        },
        r => Refused {
            status: StatusCode::BAD_GATEWAY,
            body: error_json(
                "upstream_unavailable",
                &format!("billion-token-router: {r:?}"),
            ),
            retry_after: false,
        },
    }
}

pub fn render(s: &Status, at: Millis) -> String {
    let mut out = String::new();
    let books = s
        .books_at
        .map_or("never".into(), |b| format!("{}s ago", at.since(b) / 1000));
    let _ = writeln!(
        out,
        "Books: {books} · local Qwen AA {}",
        s.local.as_deref().unwrap_or("?")
    );
    if s.no_local {
        let _ = writeln!(out, "Cloud only · local models disabled");
    }
    if s.plan.is_empty() {
        let fallback = if s.no_local { "no route" } else { "GPUs" };
        let reason = if !s.supply_paused.is_empty() || !s.ejected.is_empty() {
            "all eligible models temporarily paused"
        } else {
            "nothing above AA 25 and smarter than local at or below $0.05/M output"
        };
        let _ = writeln!(out, "Cloud: {reason} → {fallback}");
    }
    for (i, r) in s.plan.iter().enumerate() {
        let sellers: Vec<&str> = r.ids().map(SellerId::as_str).collect();
        let _ = writeln!(
            out,
            "{}. {} AA {} · quote ${:.6}/M out · gate min{} · {}",
            i + 1,
            r.model,
            r.score,
            r.output.get() as f64 / 1e6,
            r.floor.get(),
            sellers.join(" → ")
        );
    }
    if !s.no_local {
        for (g, c) in Gpu::ALL.iter().zip(s.cards) {
            let down = if c.down_until > at {
                format!(" (down {})", when(c.down_until, at))
            } else {
                String::new()
            };
            let _ = writeln!(out, "{}: {}/{} busy{down}", g.name(), c.busy, g.slots());
        }
    }
    let _ = writeln!(
        out,
        "Queue {} across {} roots · in flight {} · cloud busy {}/{} · sessions {}",
        s.waiting, s.waiting_roots, s.inflight, s.cloud_busy, s.cloud_limit, s.sessions
    );
    for (m, until) in &s.supply_paused {
        let _ = writeln!(out, "Supply: {m} paused for {}", when(*until, at));
    }
    for (m, until) in &s.ejected {
        let _ = writeln!(
            out,
            "Overcharge: {m} paused for at most {}",
            when(*until, at)
        );
    }
    for fault in s.recent_failures.iter().rev() {
        let _ = write!(
            out,
            "Cloud failure {} ago · {} · ",
            when(at, fault.at),
            fault.model
        );
        match fault.cause {
            Cause::Status(status) => {
                let _ = write!(out, "HTTP {status}");
            }
            cause => {
                let _ = write!(out, "{cause:?}");
            }
        }
        match (&fault.seller, &fault.first_choice) {
            (Some(seller), _) => {
                let _ = writeln!(out, " · seller {seller}");
            }
            (None, Some(first)) => {
                let _ = writeln!(out, " · seller unknown (first choice {first})");
            }
            (None, None) => out.push('\n'),
        }
    }
    let l = s.ledger;
    let _ = writeln!(
        out,
        "Requests {} · cloud attempts {} · local attempts {} · failovers {} · refused {} · overcharges {} · spend ${:.6}",
        l.arrived,
        l.cloud,
        l.local,
        l.failovers,
        l.rejected,
        l.overcharges,
        l.spend.get() as f64 / 1e6
    );
    out
}

#[test]
fn adapter_preserves_seller_and_token_case() -> anyhow::Result<()> {
    let mut h = HeaderMap::new();
    h.insert(header::AUTHORIZATION, "bearer  MiXeD".parse()?);
    h.insert("x-si-provider-family", "FastCo".parse()?);
    assert_eq!(bearer(&h), Some("MiXeD"));
    assert_eq!(seller(&h).as_ref().map(SellerId::as_str), Some("FastCo"));
    h.insert(header::AUTHORIZATION, "BEARER local".parse()?);
    assert_eq!(bearer(&h), None);
    Ok(())
}

#[test]
fn status_distinguishes_paused_models_from_empty_book() -> anyhow::Result<()> {
    use ai_deals_core::{
        core::{Card, Ledger},
        domain::ModelId,
    };
    use std::collections::VecDeque;
    let at = Millis::new(100_000);
    let base = Status {
        books_at: Some(Millis::new(90_000)),
        local: Some("23.9".to_owned()),
        no_local: true,
        plan: Vec::new(),
        cards: [Card::default(); 2],
        waiting: 0,
        waiting_roots: 0,
        cloud_busy: 0,
        cloud_limit: 500,
        inflight: 0,
        sessions: 0,
        supply_paused: Vec::new(),
        ejected: Vec::new(),
        recent_failures: VecDeque::new(),
        ledger: Ledger::default(),
    };
    let empty_text = render(&base, at);
    assert!(empty_text.contains(
        "Cloud: nothing above AA 25 and smarter than local at or below $0.05/M output → no route"
    ));

    let mut paused = base.clone();
    paused.supply_paused = vec![(ModelId::try_from("glm-5.3-flash")?, Millis::new(110_000))];
    let paused_text = render(&paused, at);
    assert!(paused_text.contains("Cloud: all eligible models temporarily paused → no route"));
    assert!(!paused_text.contains("nothing above AA 25"));

    let mut local_empty = base;
    local_empty.no_local = false;
    assert!(render(&local_empty, at).contains(
        "Cloud: nothing above AA 25 and smarter than local at or below $0.05/M output → GPUs"
    ));
    let mut local_paused = paused;
    local_paused.no_local = false;
    assert!(
        render(&local_paused, at).contains("Cloud: all eligible models temporarily paused → GPUs")
    );
    Ok(())
}

fn when(at: Millis, now: Millis) -> String {
    format!("{}s", at.since(now).max(0) / 1000)
}
