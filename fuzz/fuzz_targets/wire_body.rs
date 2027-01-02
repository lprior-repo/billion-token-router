#![no_main]
use ai_deals_core::{
    book::{Pick, Route},
    core::{Attempt, Dispatch},
    domain::{Floor, Gpu, LOCAL_MODEL, Micro, ModelId, Score, SellerId, Tokens, Venue},
    wire::Body,
};
use libfuzzer_sys::fuzz_target;
use std::collections::BTreeMap;

fn cloud_route() -> Route {
    Route {
        venue: Venue::Surplus,
        model: ModelId::try_from("glm-5.4").unwrap(),
        score: Score::try_from(37.2).unwrap(),
        floor: Floor::try_from(98).unwrap(),
        sellers: ["prov-a", "prov-b"]
            .into_iter()
            .map(|s| Pick {
                id: SellerId::try_from(s).unwrap(),
                input: Micro::new(200),
            })
            .collect(),
        output: Micro::new(9_000),
    }
}

fuzz_target!(|data| {
    let Ok(body) = Body::parse(data) else {
        return;
    };
    let opening = body.opening();
    let shared = bytes::Bytes::copy_from_slice(data);
    let shared = Body::parse_shared(&shared).expect("both parsers accept the same bodies");
    assert_eq!(opening, shared.opening());
    let max_tokens = Tokens::new(500);
    let route = std::sync::Arc::new(cloud_route());
    let mut out = Vec::new();

    body.render(
        &Dispatch {
            attempt: Attempt::Cloud(route.clone()),
            max_tokens,
        },
        &mut out,
    );
    let cloud = fields(&out);
    assert_eq!(cloud["max_tokens"], "500");
    assert_eq!(cloud["model"], format!("\"{}\"", route.model.as_str()));
    assert_eq!(cloud["reasoning_effort"], "\"medium\"");
    assert_eq!(cloud["si_route"], r#"{"objective":"price"}"#);
    let sellers = format!(
        "[{}]",
        route
            .ids()
            .map(|s| format!("\"{}\"", s.as_str()))
            .collect::<Vec<_>>()
            .join(",")
    );
    assert_eq!(cloud["provider"], sellers);
    assert_eq!(cloud["provider_order"], sellers);
    check_stream(&cloud, body.stream);

    for gpu in Gpu::ALL {
        body.render(
            &Dispatch {
                attempt: Attempt::Local(gpu),
                max_tokens,
            },
            &mut out,
        );
        let local = fields(&out);
        assert_eq!(local["max_tokens"], "500");
        assert_eq!(local["model"], format!("\"{LOCAL_MODEL}\""));
        assert_eq!(local["reasoning_effort"], "\"medium\"");
        check_stream(&local, body.stream);
        assert!(!local.contains_key("provider") && !local.contains_key("si_route"));
        let kwargs = fields(local["chat_template_kwargs"].as_bytes());
        assert_eq!(kwargs["enable_thinking"], "true");
        assert_eq!(kwargs["reasoning_effort"], "\"medium\"");
    }
});

fn fields(json: &[u8]) -> BTreeMap<String, String> {
    if let Err(e) = serde_json::from_slice::<serde::de::IgnoredAny>(json) {
        panic!(
            "render is not valid JSON: {e}: {}",
            String::from_utf8_lossy(json)
        );
    }
    sonic_rs::to_object_iter(json)
        .map(|field| {
            let (key, value) = field.expect("render is not a JSON object");
            (key.to_string(), value.as_raw_str().to_owned())
        })
        .collect()
}

fn check_stream(rendered: &BTreeMap<String, String>, stream: bool) {
    if stream {
        assert_eq!(rendered["stream"].trim(), "true");
        assert_eq!(rendered["stream_options"], r#"{"include_usage":true}"#);
    } else {
        assert_ne!(
            rendered.get("stream").map(|s| s.trim()),
            Some("true"),
            "stream passthrough disagrees with parsed flag"
        );
    }
}
