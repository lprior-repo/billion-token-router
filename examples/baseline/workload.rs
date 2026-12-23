use crate::{Case, Sample, http::Loopback};
use ai_deals_core::{
    book::{Heartbeat, Market, Speeds},
    core::{Attempt, Core, Effect, Input, Usage},
    domain::{ModelId, RequestId, Score},
    wire::{self, Body, Precommit, Tail, Verdict},
};
use anyhow::{Context, Result, bail, ensure};
use axum::http::{HeaderMap, HeaderValue, header};
use billion_token_router::{heartbeat::now, plan};
use bytes::Bytes;
use parking_lot::Mutex;
use serde_json::json;
use std::{
    borrow::Cow,
    hint::black_box,
    time::{Duration, Instant},
};

pub const JSON: &str = r#"{"choices":[{"message":{"content":"ok"}}],"usage":{"prompt_tokens":10,"completion_tokens":1,"buyer_cost_micro":0}}"#;
pub const TOKEN: &str = "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n";
pub const END: &str = "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":16,\"buyer_cost_micro\":0}}\n\ndata: [DONE]\n\n";
pub const FRAMES: usize = 16;

/// Payload composition, selected by the `BASELINE_SHAPE` environment
/// variable. `clean` (unset/empty) is the historical baseline body.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Shape {
    Clean,
    Tools,
    Surrogate,
}

pub fn shape() -> Result<Shape> {
    let Ok(name) = std::env::var("BASELINE_SHAPE") else {
        return Ok(Shape::Clean);
    };
    match name.as_str() {
        "" | "clean" => Ok(Shape::Clean),
        "tools" => Ok(Shape::Tools),
        "surrogate" => Ok(Shape::Surrogate),
        other => bail!("BASELINE_SHAPE must be clean, tools, or surrogate, got {other:?}"),
    }
}

/// A lone-surrogate JSON escape placed inside string content.
const SURROGATE_FILL: &[u8] = br#"\ud800"#;

fn turn(shape: Shape, size: usize) -> Cow<'static, str> {
    match shape {
        Shape::Clean => Cow::from(
            r#"{"role":"user","content":"Inspect src/lib.rs"},{"role":"assistant","tool_calls":[{"id":"t","type":"function","function":{"name":"read","arguments":"{}"}}]},{"role":"tool","tool_call_id":"t","content":""#,
        ),
        Shape::Tools => {
            // Tool-call fan-out scales with the case so 1 KiB stays representable.
            let calls = (size / 256).clamp(1, 64);
            let mut turn = String::from(
                r#"{"role":"user","content":"Inspect src/lib.rs"},{"role":"assistant","tool_calls":["#,
            );
            for i in 0..calls {
                if i > 0 {
                    turn.push(',');
                }
                turn.push_str(&format!(
                    r#"{{"id":"t{i}","type":"function","function":{{"name":"read","arguments":"{{\"path\":\"src/lib.rs\",\"line\":{i},\"bytes\":4096}}"}}}}"#
                ));
            }
            turn.push_str(r#"]},{"role":"tool","tool_call_id":"t0","content":""#);
            Cow::from(turn)
        }
        Shape::Surrogate => Cow::from(
            // A lone surrogate forces the mend path; the trailing pair is kept.
            r#"{"role":"user","content":"\ud800Inspect\udfff src/lib.rs"},{"role":"assistant","tool_calls":[{"id":"t","type":"function","function":{"name":"read","arguments":"{}"}}]},{"role":"tool","tool_call_id":"t","content":""#,
        ),
    }
}

fn fill(data: &mut Vec<u8>, shape: Shape, target: usize) {
    match shape {
        Shape::Surrogate => {
            let remaining = target.saturating_sub(data.len());
            let escapes = remaining / SURROGATE_FILL.len();
            for _ in 0..escapes {
                data.extend_from_slice(SURROGATE_FILL);
            }
            data.resize(target, b'x');
        }
        _ => data.resize(target, b'x'),
    }
}

pub fn payload(case: &Case) -> Result<Bytes> {
    let shape = shape()?;
    let prefix = format!(
        r#"{{"model":"auto","stream":{},"max_tokens":64,"tools":[{{"type":"function","function":{{"name":"read","parameters":{{"type":"object"}}}}}}],"messages":["#,
        case.streaming
    );
    let turn = turn(shape, case.size);
    let suffix = br#""},{"role":"user","content":"baseline-end"}]}"#;
    let mut data = Vec::with_capacity(case.size);
    data.extend_from_slice(prefix.as_bytes());
    while data.len() + turn.len() * 2 + 4096 + suffix.len() + 3 <= case.size {
        data.extend_from_slice(turn.as_bytes());
        let grown = data.len() + 4096;
        fill(&mut data, shape, grown);
        data.extend_from_slice(br#""},"#);
    }
    data.extend_from_slice(turn.as_bytes());
    fill(&mut data, shape, case.size - suffix.len());
    data.extend_from_slice(suffix);
    ensure!(data.len() == case.size, "input size mismatch");
    Ok(data.into())
}

pub fn books() -> Result<Heartbeat> {
    let at = now();
    let offer = serde_json::from_value(json!({
        "provider_id":"benchmark", "healthy":true, "available":true, "pricing_mode":"per_token",
        "direct_input_per_1m":200000, "direct_output_per_1m":500000,
        "effective_input_per_1m":20000, "effective_output_per_1m":10000
    }))?;
    let market = Market::new(
        ModelId::try_from("bench-model")?,
        Score::try_from(50.0)?,
        at,
        &[offer],
        &Speeds::new(),
        at,
    )
    .context("synthetic market unavailable")?;
    Ok(Heartbeat::new(at, Score::try_from(24.0)?, vec![market]))
}

// Keep context admission independent of the byte sweep, including oversized synthetic tool output.
pub fn headers(id: usize) -> Result<HeaderMap> {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::AUTHORIZATION,
        HeaderValue::from_static("Bearer synthetic"),
    );
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    headers.insert("x-ai-deals-context", HeaderValue::from_static("4096"));
    headers.insert("x-ai-deals-session", format!("session-{id}").parse()?);
    Ok(headers)
}

pub fn validate_wire(bytes: &[u8], stream: bool) -> Result<()> {
    #[derive(serde::Deserialize)]
    struct Wire<'a> {
        model: &'a str,
        reasoning_effort: &'a str,
        stream: bool,
        #[serde(borrow)]
        messages: &'a serde_json::value::RawValue,
        #[serde(borrow)]
        tools: &'a serde_json::value::RawValue,
    }
    let v: Wire<'_> = serde_json::from_slice(bytes)?;
    ensure!(
        v.model == "bench-model" && v.reasoning_effort == "medium" && v.stream == stream,
        "incorrect outbound controls"
    );
    ensure!(
        v.messages.get().ends_with(r#""baseline-end"}]"#)
            && v.tools.get().contains(r#""name":"read""#),
        "payload lost"
    );
    Ok(())
}

#[derive(Default)]
pub struct Scratch {
    effects: Vec<Effect>,
    outbound: Vec<u8>,
}

pub enum Engine {
    Http(Loopback),
    Core(Box<Mutex<Core>>, Duration, bool),
}

impl Engine {
    pub async fn new(case: &Case) -> Result<Self> {
        if case.mode == crate::Mode::Http {
            return Ok(Self::Http(Loopback::new(case).await?));
        }
        let mut core = Core::cloud_only().with_cloud_cap(ai_deals_core::core::MAX_CLOUD_CEILING);
        core.step(now(), Input::Books(books()?), &mut Vec::new());
        Ok(Self::Core(
            Box::new(Mutex::new(core)),
            case.delay,
            case.streaming,
        ))
    }

    pub async fn one(&self, input: &Bytes, n: usize, scratch: &mut Scratch) -> Result<Sample> {
        let (core, delay, streaming) = match self {
            Self::Http(client) => return client.one(input, n).await,
            Self::Core(core, delay, streaming) => (core, *delay, *streaming),
        };
        let start = Instant::now();
        let id = RequestId::new(n as u64);
        let body = Body::parse(input)?;
        let arrival = plan::arrival(id, &headers(n)?, &body, input.len());
        let Scratch { effects, outbound } = scratch;
        core.lock().step(now(), Input::Arrive(arrival), effects);
        let Some(Effect::Dispatch {
            id: routed,
            dispatch,
        }) = effects.pop()
        else {
            bail!("no dispatch for request {n}");
        };
        ensure!(
            routed == id && matches!(dispatch.attempt, Attempt::Cloud(_)),
            "wrong dispatch"
        );
        body.render(&dispatch, outbound);
        if n == 0 {
            validate_wire(outbound, streaming)?;
        }
        black_box(outbound.as_slice());
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        core.lock()
            .step(now(), Input::Committed { id, seller: None }, effects);
        let usage = response(streaming)?;
        core.lock().step(
            now(),
            Input::Finished {
                id,
                usage: Some(usage),
            },
            effects,
        );
        ensure!(effects.is_empty(), "unexpected lifecycle event");
        let total = start.elapsed();
        Ok(Sample {
            first: total,
            total,
        })
    }

    pub async fn check(&self, expected: usize) -> Result<()> {
        let status = match self {
            Self::Http(client) => return client.check(expected).await,
            Self::Core(core, ..) => core.lock().status(now()),
        };
        let ledger = status.ledger;
        ensure!(
            status.inflight == 0
                && status.waiting == 0
                && ledger.arrived == expected as u64
                && ledger.cloud == expected as u64
                && ledger.local == 0
                && ledger.rejected == 0
                && ledger.failovers == 0,
            "unexpected core state: {status:?}"
        );
        Ok(())
    }
}

fn response(streaming: bool) -> Result<Usage> {
    if !streaming {
        ensure!(
            wire::classify(JSON.as_bytes()) == wire::Event::Visible,
            "invisible response"
        );
        return wire::usage(JSON.as_bytes()).context("missing JSON usage");
    }
    let mut head = Precommit::default();
    ensure!(
        head.push(TOKEN.as_bytes()) == Verdict::Commit,
        "no stream commit"
    );
    let mut tail = Tail::default();
    tail.push(&head.into_bytes());
    for _ in 1..FRAMES {
        tail.push(TOKEN.as_bytes());
    }
    tail.push(END.as_bytes());
    ensure!(tail.terminated() && !tail.failed(), "incomplete stream");
    tail.usage().context("missing stream usage")
}
