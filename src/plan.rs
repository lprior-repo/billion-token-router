use ai_deals_core::{
    core::{
        Arrival, Attempt, Cause, Dispatch, Lane, MIN_ROOM, Refusal, Status, TEMPLATE_MARGIN,
        WAIT_LIMIT_MS, WINDOW,
    },
    domain::{CAP, Gpu, MAIN_CAP, Micro, Millis, RequestId, SellerId, SessionId, Tokens, Venue},
    wire::{Body as Request, estimate_context},
};
use axum::http::{HeaderMap, StatusCode, header};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{borrow::Cow, fmt::Write as _, time::Duration};

#[derive(Clone)]
pub struct Tuning {
    pub no_local: bool,
    pub surplus: String,
    pub unused: Option<String>,
    pub surplus_key: Option<String>,
    pub unused_key: Option<String>,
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
            unused: None,
            surplus_key: None,
            unused_key: None,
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

fn client_venue(key: &str) -> Venue {
    if key.starts_with("unsd_") {
        Venue::UnusedMarket
    } else {
        Venue::Surplus
    }
}

impl Tuning {
    fn stored(&self, venue: Venue) -> Option<&str> {
        let key = match venue {
            Venue::Surplus => self.surplus_key.as_deref(),
            Venue::UnusedMarket => self.unused_key.as_deref(),
        }?;
        (!key.is_empty() && key != "local" && client_venue(key) == venue).then_some(key)
    }

    fn credential<'a>(&'a self, client: Option<&'a str>, venue: Venue) -> Option<&'a str> {
        if venue == Venue::UnusedMarket && self.unused.is_none() {
            return None;
        }
        let key = client?;
        let source = client_venue(key);
        if source == venue {
            return Some(key);
        }
        if self.stored(source) == Some(key) {
            return self.stored(venue);
        }
        None
    }
}

pub(crate) fn blocked_venues(headers: &HeaderMap, tuning: &Tuning) -> u8 {
    let client = bearer(headers);
    Venue::ALL
        .into_iter()
        .filter(|&venue| tuning.credential(client, venue).is_none())
        .fold(0, |mask, venue| mask | venue.bit())
}

pub(crate) fn independent_credits(headers: &HeaderMap, tuning: &Tuning) -> u8 {
    let Some(key) = bearer(headers) else {
        return 0;
    };
    let venue = client_venue(key);
    if tuning.stored(venue) == Some(key) {
        0
    } else {
        venue.bit()
    }
}

pub(crate) fn session(headers: &HeaderMap) -> Option<SessionId> {
    SessionId::try_from(header_str(headers, "x-ai-deals-session")?).ok()
}

fn tier_session(lane: Lane, session: SessionId) -> Option<SessionId> {
    let (prefix, context) = match lane {
        Lane::Main => ("main", "billion-token-router/session/main/v1"),
        Lane::Economy => ("economy", "billion-token-router/session/economy/v1"),
        _ => return Some(session),
    };
    let mut hasher = blake3::Hasher::new_derive_key(context);
    hasher.update(session.as_str().as_bytes());
    let digest = hasher.finalize().to_hex();
    SessionId::try_from(format!("{prefix}-{digest}")).ok()
}

pub(crate) fn conversation(headers: &HeaderMap, body: &Request<'_>) -> Option<SessionId> {
    session(headers)
        .or_else(|| body.session.clone())
        .or_else(|| body.opening())
        .and_then(|session| tier_session(body.lane, session))
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ContextSource {
    Header,
    Estimate,
}

impl std::fmt::Display for ContextSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Header => f.write_str("header"),
            Self::Estimate => f.write_str("estimate"),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Context {
    pub tokens: Tokens,
    pub source: ContextSource,
}

pub use ai_deals_core::core::CONTEXT_LIMIT;

fn selected_context(headers: &HeaderMap, estimate: Tokens) -> Context {
    header_str(headers, "x-ai-deals-context")
        .and_then(|v| v.trim().parse::<u32>().ok())
        .map_or(
            Context {
                tokens: estimate,
                source: ContextSource::Estimate,
            },
            |tokens| Context {
                tokens: Tokens::new(tokens),
                source: ContextSource::Header,
            },
        )
}

pub fn context(headers: &HeaderMap, len: usize) -> Context {
    selected_context(headers, estimate_context(len))
}

pub fn request_context(headers: &HeaderMap, body: &Request<'_>, len: usize) -> (Context, Tokens) {
    let estimate = body.estimate_context(len);
    (selected_context(headers, estimate), estimate)
}

pub fn arrival(id: RequestId, headers: &HeaderMap, body: &Request<'_>, len: usize) -> Arrival {
    arrival_with_context(
        id,
        headers,
        body,
        request_context(headers, body, len).0.tokens,
    )
}

pub fn arrival_with_context(
    id: RequestId,
    headers: &HeaderMap,
    body: &Request<'_>,
    context: Tokens,
) -> Arrival {
    let client = bearer(headers).map(client_venue);
    Arrival {
        id,
        independent_credits: 0,
        blocked_venues: Venue::ALL
            .into_iter()
            .filter(|&venue| Some(venue) != client)
            .fold(0, |mask, venue| mask | venue.bit()),
        root: header_str(headers, "x-ai-deals-root")
            .and_then(|s| SessionId::try_from(s).ok())
            .or_else(|| body.root.clone()),
        session: conversation(headers, body),
        lane: if client.is_some() {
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
fn request_context_uses_the_body_estimate_unless_a_header_selects_a_count() -> anyhow::Result<()> {
    let raw = br#"{"messages":[{"role":"user","content":"hello"}]}"#;
    let request = Request::parse(raw)?;
    let mut headers = HeaderMap::new();
    let (selected, estimate) = request_context(&headers, &request, raw.len());
    assert_eq!(selected.tokens, estimate);
    assert_eq!(selected.source, ContextSource::Estimate);
    assert_eq!(
        arrival(RequestId::new(1), &headers, &request, raw.len()).context,
        estimate
    );
    headers.insert("x-ai-deals-context", "42".parse()?);
    let (selected, estimate) = request_context(&headers, &request, raw.len());
    assert_eq!(
        (selected.tokens.get(), selected.source),
        (42, ContextSource::Header)
    );
    assert!(estimate.get() > 0);
    assert_eq!(context(&headers, raw.len()).tokens, Tokens::new(42));
    assert_eq!(CONTEXT_LIMIT, 125_952);
    Ok(())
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

#[test]
fn tiered_sessions_are_full_domain_separated_digests_and_auto_is_stable() -> anyhow::Result<()> {
    let headers = HeaderMap::new();
    let raw = SessionId::try_from("shared-client-session")?;
    let id = |model: &str| -> anyhow::Result<SessionId> {
        let raw = serde_json::to_vec(&json!({"model": model, "ai_deals_session": raw.as_str()}))?;
        let body = Request::parse(&raw)?;
        conversation(&headers, &body).ok_or_else(|| anyhow::anyhow!("missing session"))
    };
    let automatic = id("auto")?;
    let main = id("main")?;
    let economy = id("economy")?;
    assert_eq!(automatic, raw);
    for (prefix, scoped) in [("main-", &main), ("economy-", &economy)] {
        let digest = scoped
            .as_str()
            .strip_prefix(prefix)
            .ok_or_else(|| anyhow::anyhow!("missing tier prefix"))?;
        assert_eq!(digest.len(), 64);
        assert!(
            digest
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        );
    }
    assert_ne!(main, economy);
    assert_ne!(main, automatic);
    assert_ne!(economy, automatic);
    assert_eq!(id("ai-deals/main")?, main);
    assert_eq!(id("ai-deals/economy")?, economy);
    Ok(())
}

#[test]
fn outbound_cap_enforces_tier_ceiling_and_tighter_configuration() {
    let policy = crate::policy::Policy::default();
    assert!(within_output_cap(Lane::Main, Micro::new(400_000), &policy));
    assert!(!within_output_cap(Lane::Main, Micro::new(400_001), &policy));
    assert!(within_output_cap(Lane::Economy, CAP, &policy));
    assert!(!within_output_cap(
        Lane::Economy,
        Micro::new(50_001),
        &policy
    ));
    assert!(!within_output_cap(Lane::Auto, Micro::new(50_001), &policy));

    let mut hot = policy;
    hot.main.maximum_output_price = Micro::new(300_000);
    hot.maximum_output_price = Micro::new(40_000);
    assert!(within_output_cap(Lane::Main, Micro::new(300_000), &hot));
    assert!(!within_output_cap(Lane::Main, Micro::new(300_001), &hot));
    assert!(within_output_cap(Lane::Economy, Micro::new(40_000), &hot));
    assert!(!within_output_cap(Lane::Economy, Micro::new(40_001), &hot));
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
    pub unused_prices: Option<(Micro, Micro)>,
    pub unused_session: Option<String>,
}

fn unused_session(model: &str, session: &SessionId, reuse: bool) -> Option<String> {
    if !reuse {
        return None;
    }
    let mut hasher =
        blake3::Hasher::new_derive_key("billion-token-router/unused-market/session/v1");
    for value in [model, session.as_str()] {
        hasher.update(&u64::try_from(value.len()).ok()?.to_le_bytes());
        hasher.update(value.as_bytes());
    }
    Some(hasher.finalize().to_hex().to_string())
}

pub fn outbound<'a>(
    dispatch: &Dispatch,
    headers: &'a HeaderMap,
    tuning: &'a Tuning,
    request: &Request<'_>,
) -> Outbound<'a> {
    let (url, bearer, unused_prices, unused_session) = match &dispatch.attempt {
        Attempt::Cloud(route) => {
            let credential = tuning.credential(bearer(headers), route.venue);
            match route.venue {
                Venue::Surplus => (
                    Cow::Owned(format!(
                        "{}/min{}/v1/chat/completions",
                        tuning.surplus,
                        route.floor.get()
                    )),
                    credential,
                    None,
                    None,
                ),
                Venue::UnusedMarket => (
                    Cow::Owned(tuning.unused.as_deref().map_or_else(String::new, |base| {
                        format!("{}/v1/chat/completions", base.trim_end_matches('/'))
                    })),
                    credential,
                    Some((route.max_input(), route.output)),
                    conversation(headers, request).and_then(|id| {
                        unused_session(route.model.as_str(), &id, crate::policy::current().reuse)
                    }),
                ),
            }
        }
        Attempt::Local(gpu) => {
            let url = match gpu {
                Gpu::Rtx5090 => "http://127.0.0.1:11000/v1/chat/completions",
                Gpu::Rtx3090 => "http://127.0.0.1:11001/v1/chat/completions",
            };
            (Cow::Borrowed(url), None, None, None)
        }
    };
    Outbound {
        url,
        body: SegmentedBody::new(request, dispatch),
        bearer,
        unused_prices,
        unused_session,
    }
}

fn within_output_cap(lane: Lane, output: Micro, policy: &crate::policy::Policy) -> bool {
    let (ceiling, configured) = if lane == Lane::Main {
        (MAIN_CAP, policy.main.maximum_output_price)
    } else {
        (CAP, policy.maximum_output_price)
    };
    output <= ceiling.min(configured)
}

pub(crate) fn within_tier_cap(request: &Request<'_>, dispatch: &Dispatch) -> bool {
    let Attempt::Cloud(route) = &dispatch.attempt else {
        return true;
    };
    within_output_cap(request.lane, route.output, &crate::policy::current())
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
    let raw = headers
        .get("x-si-provider-family")
        .or_else(|| headers.get("x-unused-listing"))?
        .to_str()
        .ok()?;
    if raw.eq_ignore_ascii_case("unknown") {
        return None;
    }
    SellerId::try_from(raw).ok()
}

pub fn route_label(dispatch: &Dispatch, seller: Option<&SellerId>) -> String {
    match &dispatch.attempt {
        Attempt::Cloud(r) => format!(
            "{}/{}@{}",
            r.venue.as_str(),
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
                    "This model's maximum context length is {WINDOW} tokens. Context admission counted {} tokens, which may be estimated. The effective limit is {} tokens after reserving {TEMPLATE_MARGIN} tokens for the template and {MIN_ROOM} tokens for the minimum reply. Compact the messages to reduce the context count.",
                    context.get(),
                    CONTEXT_LIMIT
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

pub const SCORE_CREDIT: &str = "AA scores: Artificial Analysis · https://artificialanalysis.ai/";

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
    if s.main_plan.is_empty() {
        let _ = writeln!(out, "Main: no eligible route → Auto");
    }
    if s.plan.is_empty() {
        let fallback = if s.no_local { "no route" } else { "GPUs" };
        let reason = if !s.supply_paused_by_venue.is_empty()
            || !s.ejected_by_venue.is_empty()
            || !s.venue_paused.is_empty()
            || !s.credit_paused.is_empty()
        {
            "all eligible models temporarily paused"
        } else {
            "nothing scoring at least 25 and smarter than local at or below $0.05/M output"
        };
        let _ = writeln!(out, "Cloud: {reason} → {fallback}");
    }
    for (prefix, plan) in [("Main ", &s.main_plan), ("", &s.plan)] {
        for (i, r) in plan.iter().enumerate() {
            let sellers: Vec<&str> = r.ids().map(SellerId::as_str).collect();
            let label =
                if crate::benchmark::provisional_score(r.model.as_str()) == Some(r.score.get()) {
                    "routing"
                } else {
                    "AA"
                };
            let _ = writeln!(
                out,
                "{prefix}{}. {}/{} {label} {} · quote ${:.6}/M out{} · {}",
                i + 1,
                r.venue.as_str(),
                r.model,
                r.score,
                r.output.get() as f64 / 1e6,
                match r.venue {
                    Venue::Surplus => format!(" · gate min{}", r.floor.get()),
                    Venue::UnusedMarket => String::new(),
                },
                sellers.join(" → ")
            );
        }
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
    for (v, until) in &s.venue_paused {
        let _ = writeln!(out, "Venue: {v} paused for {}", when(*until, at));
    }
    for (v, until) in &s.credit_paused {
        let _ = writeln!(out, "Credit: {v} paused for {}", when(*until, at));
    }
    for (v, m, until) in &s.supply_paused_by_venue {
        let _ = writeln!(out, "Supply: {m} paused for {} on {v}", when(*until, at));
    }
    for (v, m, until) in &s.ejected_by_venue {
        let _ = writeln!(
            out,
            "Overcharge: {m} paused for at most {} on {v}",
            when(*until, at)
        );
    }
    for fault in s.recent_failures.iter().rev() {
        let _ = write!(
            out,
            "Cloud failure {} ago · {}/{} · ",
            when(at, fault.at),
            fault.venue.as_str(),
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
    let _ = writeln!(out, "{SCORE_CREDIT}");
    out
}

#[test]
fn only_matching_clients_can_use_the_other_configured_key() -> anyhow::Result<()> {
    let mut tuning = Tuning {
        unused: Some("https://unused.invalid".into()),
        surplus_key: Some("configured".into()),
        unused_key: Some("unsd_configured".into()),
        ..Tuning::default()
    };
    let mut headers = HeaderMap::new();
    let s = Venue::Surplus.bit();
    let u = Venue::UnusedMarket.bit();
    assert_eq!(blocked_venues(&headers, &tuning), s | u);
    let raw = br#"{"model":"auto","messages":[]}"#;
    let request = Request::parse(raw)?;
    assert_eq!(independent_credits(&headers, &tuning), 0);
    for (key, initial, configured, independent) in [
        ("local", s | u, s | u, 0),
        ("other", u, u, s),
        ("unsd_other", s, s, u),
        ("configured", u, 0, 0),
        ("unsd_configured", s, 0, 0),
    ] {
        headers.insert(header::AUTHORIZATION, format!("Bearer {key}").parse()?);
        let a = arrival(RequestId::new(1), &headers, &request, raw.len());
        assert_eq!(a.blocked_venues, initial);
        assert_eq!(a.independent_credits, 0);
        assert_eq!(blocked_venues(&headers, &tuning), configured);
        assert_eq!(independent_credits(&headers, &tuning), independent);
    }
    tuning.unused = None;
    assert_eq!(blocked_venues(&headers, &tuning), u);
    headers.insert(header::AUTHORIZATION, "Bearer unsd_other".parse()?);
    assert_eq!(blocked_venues(&headers, &tuning), s | u);
    Ok(())
}

#[test]
fn unused_dispatch_selects_listing_prices_and_only_unused_credentials() -> anyhow::Result<()> {
    use ai_deals_core::{
        book::{Pick, Route},
        domain::{Floor, ModelId, Score},
    };
    let tuning = Tuning {
        unused: Some("https://unused.invalid/".into()),
        surplus_key: Some("configured".into()),
        unused_key: Some("unsd_configured".into()),
        ..Tuning::default()
    };
    let mut headers = HeaderMap::new();
    headers.insert("x-unused-listing", "Listing-A".parse()?);
    let id = seller(&headers).ok_or_else(|| anyhow::anyhow!("missing listing"))?;
    let route = Route {
        model: ModelId::try_from("sample-model")?,
        score: Score::try_from(30.0)?,
        venue: Venue::UnusedMarket,
        floor: Floor::MAX,
        sellers: [Pick {
            id: id.clone(),
            input: Micro::new(125),
        }]
        .into_iter()
        .collect(),
        output: Micro::new(250),
    };
    let dispatch = Dispatch {
        attempt: Attempt::Cloud(route.into()),
        max_tokens: Tokens::new(10),
    };
    assert_eq!(
        route_label(&dispatch, Some(&id)),
        "unused_market/sample-model@Listing-A"
    );
    let request = Request::parse(br#"{"model":"auto","messages":[]}"#)?;
    for (key, expected) in [
        ("configured", Some("unsd_configured")),
        ("other", None),
        ("unsd_other", Some("unsd_other")),
        ("local", None),
    ] {
        headers.insert(header::AUTHORIZATION, format!("Bearer {key}").parse()?);
        let call = outbound(&dispatch, &headers, &tuning, &request);
        assert_eq!(call.bearer, expected);
        assert_eq!(call.unused_session, None);
        assert_eq!(call.url, "https://unused.invalid/v1/chat/completions");
        assert_eq!(call.unused_prices, Some((Micro::new(125), Micro::new(250))));
    }
    Ok(())
}

#[cfg(test)]
fn assert_unused_session(session: &Option<String>) {
    let hex = session.as_deref().expect("missing unused-market session");
    assert_eq!(hex.len(), 64);
    assert!(
        hex.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    );
}

#[test]
fn unused_session_follows_conversation_precedence_and_dispatched_model() -> anyhow::Result<()> {
    use ai_deals_core::{
        book::{Pick, Route},
        domain::{Floor, ModelId, Score},
    };
    let cloud = |model: &str, venue| -> anyhow::Result<Dispatch> {
        let route = Route {
            model: ModelId::try_from(model)?,
            score: Score::try_from(30.0)?,
            venue,
            floor: Floor::MAX,
            sellers: [Pick {
                id: SellerId::try_from("seller")?,
                input: Micro::new(125),
            }]
            .into_iter()
            .collect(),
            output: Micro::new(250),
        };
        Ok(Dispatch {
            attempt: Attempt::Cloud(route.into()),
            max_tokens: Tokens::new(10),
        })
    };
    let tuning = Tuning {
        unused: Some("https://unused.invalid".into()),
        ..Tuning::default()
    };
    let mut headers = HeaderMap::new();
    headers.insert(header::AUTHORIZATION, "Bearer unsd_test".parse()?);
    headers.insert("x-session-id", "ignored".parse()?);
    headers.insert("x-ai-deals-root", "root".parse()?);
    let unused = cloud("first", Venue::UnusedMarket)?;
    let id = |headers: &HeaderMap, request: &Request<'_>| {
        outbound(&unused, headers, &tuning, request).unused_session
    };
    let empty = Request::parse(br#"{"messages":[]}"#)?;
    assert_eq!(id(&headers, &empty), None);
    let opening = Request::parse(br#"{"messages":[{"role":"user","content":"hello"}]}"#)?;
    let later = Request::parse(br#"{"messages":[{"role":"user","content":"hello"},{"role":"assistant","content":"hi"},{"role":"user","content":"again"}]}"#)?;
    let fallback = id(&headers, &opening);
    assert_unused_session(&fallback);
    assert_eq!(id(&headers, &later), fallback);
    let body = Request::parse(
        br#"{"ai_deals_session":"one","messages":[{"role":"user","content":"hello"}]}"#,
    )?;
    let explicit = id(&headers, &body);
    assert_unused_session(&explicit);
    assert_ne!(explicit, fallback);
    headers.insert("x-ai-deals-session", "one".parse()?);
    assert_eq!(id(&headers, &empty), explicit);
    headers.insert("x-ai-deals-session", "two".parse()?);
    let preferred = id(&headers, &body);
    assert_unused_session(&preferred);
    assert_ne!(preferred, explicit);
    assert_eq!(preferred, id(&headers, &empty));
    let other = cloud("second", Venue::UnusedMarket)?;
    let changed = outbound(&other, &headers, &tuning, &body).unused_session;
    assert_unused_session(&changed);
    assert_ne!(changed, preferred);
    let surplus = cloud("first", Venue::Surplus)?;
    headers.insert(header::AUTHORIZATION, "Bearer test".parse()?);
    assert_eq!(
        outbound(&surplus, &headers, &tuning, &body).unused_session,
        None
    );
    let raw = SessionId::try_from("two")?;
    assert_eq!(unused_session("first", &raw, false), None);
    assert_unused_session(&unused_session("first", &raw, true));
    assert_ne!(
        unused_session("ab", &SessionId::try_from("c")?, true),
        unused_session("a", &SessionId::try_from("bc")?, true)
    );
    Ok(())
}

#[test]
fn local_dispatch_omits_market_session() -> anyhow::Result<()> {
    let request = Request::parse(br#"{"ai_deals_session":"private","messages":[]}"#)?;
    let dispatch = Dispatch {
        attempt: Attempt::Local(Gpu::Rtx5090),
        max_tokens: Tokens::new(10),
    };
    let headers = HeaderMap::new();
    let tuning = Tuning::default();
    assert_eq!(
        outbound(&dispatch, &headers, &tuning, &request).unused_session,
        None
    );
    Ok(())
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

#[cfg(test)]
fn empty_status() -> Status {
    use ai_deals_core::core::{Card, Ledger};
    use std::collections::VecDeque;
    Status {
        books_at: Some(Millis::new(90_000)),
        local: Some("23.9".to_owned()),
        no_local: true,
        plan: Vec::new(),
        main_plan: Vec::new(),
        cards: [Card::default(); 2],
        waiting: 0,
        waiting_roots: 0,
        cloud_busy: 0,
        cloud_limit: 500,
        inflight: 0,
        sessions: 0,
        supply_paused: Vec::new(),
        supply_paused_by_venue: Vec::new(),
        ejected_by_venue: Vec::new(),
        venue_paused: Vec::new(),
        credit_paused: Vec::new(),
        ejected: Vec::new(),
        recent_failures: VecDeque::new(),
        ledger: Ledger::default(),
    }
}

#[test]
fn status_labels_only_matching_provisional_ratings_as_routing() -> anyhow::Result<()> {
    use ai_deals_core::{
        book::Route,
        domain::{Floor, ModelId, Score},
    };
    for (model, score, expected) in [
        ("claude-sonnet-5", 40.0, "routing 40.0"),
        ("qwen3-coder-next", 25.0, "routing 25.0"),
        ("claude-sonnet-5", 40.1, "AA 40.1"),
        ("sample-model", 25.0, "AA 25.0"),
    ] {
        let mut status = empty_status();
        status.plan.push(
            Route {
                model: ModelId::try_from(model)?,
                score: Score::try_from(score)?,
                venue: Venue::UnusedMarket,
                floor: Floor::MAX,
                sellers: Default::default(),
                output: Micro::new(250),
            }
            .into(),
        );
        assert!(render(&status, Millis::new(100_000)).contains(&format!("/{model} {expected} ·")));
    }
    Ok(())
}

#[test]
fn status_distinguishes_paused_models_from_empty_book() -> anyhow::Result<()> {
    use ai_deals_core::domain::ModelId;
    let at = Millis::new(100_000);
    let base = empty_status();
    let empty_text = render(&base, at);
    assert!(empty_text.contains("Main: no eligible route → Auto"));
    assert!(empty_text.contains(
        "Cloud: nothing scoring at least 25 and smarter than local at or below $0.05/M output → no route"
    ));

    let mut paused = base.clone();
    let model = ModelId::try_from("glm-5.3-flash")?;
    paused.supply_paused_by_venue = vec![(Venue::Surplus, model.clone(), Millis::new(110_000))];
    paused.ejected_by_venue = vec![(Venue::UnusedMarket, model, Millis::new(120_000))];
    let paused_text = render(&paused, at);
    assert!(paused_text.contains("Supply: glm-5.3-flash paused for 10s on surplus"));
    assert!(
        paused_text.contains("Overcharge: glm-5.3-flash paused for at most 20s on unused_market")
    );
    assert!(paused_text.contains("Cloud: all eligible models temporarily paused → no route"));
    assert!(!paused_text.contains("nothing scoring at least 25"));

    let mut local_empty = base;
    local_empty.no_local = false;
    assert!(render(&local_empty, at).contains(
        "Cloud: nothing scoring at least 25 and smarter than local at or below $0.05/M output → GPUs"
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
