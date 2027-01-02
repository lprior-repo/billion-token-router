use serde_json::{Map, Value};
use std::{collections::BTreeMap, io};

const MAX_INPUT: usize = 1024 * 1024;
const MAX_OUTPUT: usize = 4 * 1024 * 1024;
const MAX_DEPTH: usize = 64;
const MAX_NODES: usize = 16_384;
const MAX_MESSAGES: usize = 4_096;
const MAX_TOOLS: usize = 1_024;
const MAX_ID: usize = 1_024;
const MAX_NAME: usize = 64;
const ID_PREFIX: &str = "__btr_";
const ID_HASH_CONTEXT: &str = "ai-deals-core.wire.unused.tool_call_id/v1";

struct Budget {
    nodes: usize,
}

impl Budget {
    fn new() -> Self {
        Self { nodes: 0 }
    }

    fn visit(&mut self, depth: usize) -> Result<(), ()> {
        if depth > MAX_DEPTH {
            return Err(());
        }
        self.nodes += 1;
        if self.nodes > MAX_NODES {
            return Err(());
        }
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    System,
    Developer,
    User,
    Assistant,
    Tool,
}

#[derive(Default)]
struct History {
    results: BTreeMap<String, bool>,
}

impl History {
    fn call(&mut self, id: String) -> Result<(), ()> {
        if self.results.contains_key(&id) {
            return Err(());
        }
        self.results.insert(id, false);
        Ok(())
    }

    fn result(&mut self, id: &str) -> Result<(), ()> {
        match self.results.get_mut(id) {
            Some(answered) if !*answered => {
                *answered = true;
                Ok(())
            }
            Some(_) | None => Err(()),
        }
    }

    fn finish(&self) -> Result<(), ()> {
        if self.results.values().any(|answered| !answered) {
            Err(())
        } else {
            Ok(())
        }
    }
}

fn role(value: &Value) -> Result<Role, ()> {
    match value.as_str().ok_or(())? {
        "system" => Ok(Role::System),
        "developer" => Ok(Role::Developer),
        "user" => Ok(Role::User),
        "assistant" => Ok(Role::Assistant),
        "tool" => Ok(Role::Tool),
        _ => Err(()),
    }
}

fn encoded_id(id: &str) -> Result<String, ()> {
    if id.is_empty() || id.len() > MAX_ID {
        return Err(());
    }
    let ordinary = id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'));
    if ordinary && !id.starts_with(ID_PREFIX) {
        return Ok(id.to_owned());
    }
    let mut hasher = blake3::Hasher::new_derive_key(ID_HASH_CONTEXT);
    hasher.update(id.as_bytes());
    Ok(format!("{ID_PREFIX}{}", hasher.finalize().to_hex()))
}

fn normalize_id(value: &mut Value, changed: &mut bool) -> Result<(), ()> {
    let id = value.as_str().ok_or(())?;
    let encoded = encoded_id(id)?;
    if encoded != id {
        *value = Value::String(encoded);
        *changed = true;
    }
    Ok(())
}

fn content_parts(parts: &[Value], budget: &mut Budget, depth: usize) -> Result<(), ()> {
    for part in parts {
        budget.visit(depth + 1)?;
        let object = part.as_object().ok_or(())?;
        let kind = object.get("type").and_then(Value::as_str).ok_or(())?;
        if matches!(kind, "text" | "input_text" | "output_text")
            && !object.get("text").is_some_and(Value::is_string)
        {
            return Err(());
        }
    }
    Ok(())
}

fn thinking(detail: &Value) -> bool {
    let Some(object) = detail.as_object() else {
        return false;
    };
    match object.get("type").and_then(Value::as_str) {
        Some("thinking") => {
            object
                .get("signature")
                .and_then(Value::as_str)
                .is_some_and(|signature| !signature.is_empty())
                && object.get("thinking").is_some_and(Value::is_string)
        }
        Some("redacted_thinking") => object.get("data").is_some_and(Value::is_string),
        _ => false,
    }
}

fn reasoning_details(message: &mut Map<String, Value>, changed: &mut bool) -> Result<(), ()> {
    let Some(value) = message.get_mut("reasoning_details") else {
        return Ok(());
    };
    let details = value.as_array_mut().ok_or(())?;
    let original = details.len();
    details.retain(thinking);
    if details.len() != original {
        *changed = true;
    }
    if original != 0 && details.is_empty() {
        message.remove("reasoning_details");
    }
    Ok(())
}

fn tool_calls(value: &mut Value, changed: &mut bool, history: &mut History) -> Result<(), ()> {
    let calls = value.as_array_mut().ok_or(())?;
    for call in calls {
        let call = call.as_object_mut().ok_or(())?;
        if call.get("type").and_then(Value::as_str) != Some("function") {
            return Err(());
        }
        normalize_id(call.get_mut("id").ok_or(())?, changed)?;
        let function = call
            .get_mut("function")
            .and_then(Value::as_object_mut)
            .ok_or(())?;
        let name = function.get("name").and_then(Value::as_str).ok_or(())?;
        if !valid_name(name) {
            return Err(());
        }
        if !function.get("arguments").is_some_and(Value::is_string) {
            return Err(());
        }
        let id = call.get("id").and_then(Value::as_str).ok_or(())?.to_owned();
        history.call(id)?;
    }
    Ok(())
}

fn blank_user(value: &Value) -> bool {
    match value {
        Value::String(text) => text.trim().is_empty(),
        Value::Array(parts) => parts.iter().all(|part| {
            let Some(object) = part.as_object() else {
                return false;
            };
            match object.get("type").and_then(Value::as_str) {
                Some("text" | "input_text" | "output_text") => object
                    .get("text")
                    .and_then(Value::as_str)
                    .is_some_and(|text| text.trim().is_empty()),
                _ => false,
            }
        }),
        _ => false,
    }
}

fn prefill(value: &Value) -> bool {
    match value {
        Value::String(_) => true,
        Value::Array(parts) => !parts.is_empty(),
        _ => false,
    }
}

fn message(
    value: &mut Value,
    changed: &mut bool,
    budget: &mut Budget,
    history: &mut History,
    trailing: bool,
) -> Result<(), ()> {
    budget.visit(0)?;
    let message = value.as_object_mut().ok_or(())?;
    let role = role(message.get("role").ok_or(())?)?;
    if role != Role::Assistant && message.contains_key("tool_calls") {
        return Err(());
    }
    if role == Role::Assistant
        && let Some(calls) = message.get_mut("tool_calls")
    {
        tool_calls(calls, changed, history)?;
    }
    if role == Role::Tool {
        let id = message.get_mut("tool_call_id").ok_or(())?;
        normalize_id(id, changed)?;
        history.result(id.as_str().ok_or(())?)?;
    }
    match message.get_mut("content") {
        Some(value @ Value::Null) if role == Role::Tool => {
            *value = Value::String(String::new());
            *changed = true;
        }
        Some(Value::Null) if role == Role::Assistant => {}
        Some(Value::String(_)) => {}
        Some(Value::Array(parts)) => content_parts(parts, budget, 1)?,
        Some(_) => return Err(()),
        None if role == Role::Assistant => {}
        None => return Err(()),
    }
    if role == Role::User && message.get("content").is_some_and(blank_user) {
        return Err(());
    }
    if trailing && role == Role::Assistant && message.get("content").is_some_and(prefill) {
        return Err(());
    }
    reasoning_details(message, changed)
}

fn valid_cache_control(value: &Value) -> bool {
    let Some(object) = value.as_object() else {
        return false;
    };
    if object.get("type").and_then(Value::as_str) != Some("ephemeral") {
        return false;
    }
    match object.get("ttl") {
        None => true,
        Some(value) => matches!(value.as_str(), Some("5m" | "1h")),
    }
}

fn cache_controls(
    value: &mut Value,
    changed: &mut bool,
    budget: &mut Budget,
    depth: usize,
) -> Result<(), ()> {
    budget.visit(depth)?;
    match value {
        Value::Array(values) => {
            for value in values {
                cache_controls(value, changed, budget, depth + 1)?;
            }
        }
        Value::Object(object) => {
            if object
                .get("cache_control")
                .is_some_and(|value| !valid_cache_control(value))
            {
                object.remove("cache_control");
                *changed = true;
            }
            for value in object.values_mut() {
                cache_controls(value, changed, budget, depth + 1)?;
            }
        }
        _ => {}
    }
    Ok(())
}

struct Output {
    bytes: Vec<u8>,
}

impl io::Write for Output {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        let remaining = MAX_OUTPUT.checked_sub(self.bytes.len()).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::OutOfMemory,
                "normalized message output limit",
            )
        })?;
        if buffer.len() > remaining {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "normalized message output limit",
            ));
        }
        self.bytes.try_reserve(buffer.len()).map_err(|_| {
            io::Error::new(io::ErrorKind::OutOfMemory, "normalized message allocation")
        })?;
        self.bytes.extend_from_slice(buffer);
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) fn messages(raw: &str) -> Result<Option<Vec<u8>>, ()> {
    if raw.len() > MAX_INPUT {
        return Err(());
    }
    let mut value: Value = serde_json::from_str(raw).map_err(|_| ())?;
    let entries = value.as_array_mut().ok_or(())?;
    if entries.is_empty() || entries.len() > MAX_MESSAGES {
        return Err(());
    }
    let mut changed = false;
    let mut budget = Budget::new();
    let mut history = History::default();
    let last = entries.len() - 1;
    for (index, entry) in entries.iter_mut().enumerate() {
        message(
            entry,
            &mut changed,
            &mut budget,
            &mut history,
            index == last,
        )?;
    }
    history.finish()?;
    let mut budget = Budget::new();
    cache_controls(&mut value, &mut changed, &mut budget, 0)?;
    if !changed {
        return Ok(None);
    }
    let mut output = Output { bytes: Vec::new() };
    serde_json::to_writer(&mut output, &value).map_err(|_| ())?;
    Ok(Some(output.bytes))
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_NAME
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

fn schema(value: &Value, budget: &mut Budget, depth: usize, strict: bool, root: bool) -> bool {
    if budget.visit(depth).is_err() {
        return false;
    }
    let Some(object) = value.as_object() else {
        return !root;
    };
    if root {
        if ["anyOf", "allOf", "oneOf"]
            .into_iter()
            .any(|keyword| object.contains_key(keyword))
        {
            return false;
        }
        match object.get("type") {
            Some(kind) if kind.as_str() != Some("object") => return false,
            None if strict => return false,
            _ => {}
        }
    }
    let object_schema = object.get("type").and_then(Value::as_str) == Some("object")
        || object.contains_key("properties")
        || object.contains_key("required")
        || object.contains_key("additionalProperties");
    if strict && object_schema && object.get("additionalProperties") != Some(&Value::Bool(false)) {
        return false;
    }
    if let Some(properties) = object.get("properties").and_then(Value::as_object) {
        for property in properties.values() {
            if !schema(property, budget, depth + 1, strict, false) {
                return false;
            }
        }
    }
    for keyword in ["items", "not", "additionalProperties"] {
        match object.get(keyword) {
            Some(Value::Array(values)) if keyword == "items" => {
                for value in values {
                    if !schema(value, budget, depth + 1, strict, false) {
                        return false;
                    }
                }
            }
            Some(value @ (Value::Object(_) | Value::Bool(_))) => {
                if !schema(value, budget, depth + 1, strict, false) {
                    return false;
                }
            }
            _ => {}
        }
    }
    for keyword in ["allOf", "anyOf", "oneOf", "prefixItems"] {
        if let Some(values) = object.get(keyword).and_then(Value::as_array) {
            for value in values {
                if !schema(value, budget, depth + 1, strict, false) {
                    return false;
                }
            }
        }
    }
    true
}

fn tool(value: &Value, budget: &mut Budget) -> bool {
    if budget.visit(0).is_err() {
        return false;
    }
    let Some(object) = value.as_object() else {
        return false;
    };
    if object.get("type").and_then(Value::as_str) != Some("function") {
        return false;
    }
    let Some(function) = object.get("function").and_then(Value::as_object) else {
        return false;
    };
    if !function
        .get("name")
        .and_then(Value::as_str)
        .is_some_and(valid_name)
    {
        return false;
    }
    if function
        .get("description")
        .is_some_and(|value| !value.is_string())
    {
        return false;
    }
    let strict = match function.get("strict") {
        None | Some(Value::Bool(false) | Value::Null) => false,
        Some(Value::Bool(true)) => true,
        Some(_) => return false,
    };
    match function.get("parameters") {
        None => true,
        Some(parameters) if parameters.is_object() => schema(parameters, budget, 1, strict, true),
        Some(_) => false,
    }
}

pub(super) fn tools(raw: &str) -> bool {
    if raw.len() > MAX_INPUT {
        return false;
    }
    let Ok(value) = serde_json::from_str::<Value>(raw) else {
        return false;
    };
    let Some(tools) = value.as_array() else {
        return false;
    };
    if tools.len() > MAX_TOOLS {
        return false;
    }
    let mut budget = Budget::new();
    tools.iter().all(|value| tool(value, &mut budget))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn normalized(raw: &str) -> Value {
        let output = messages(raw).unwrap().unwrap();
        serde_json::from_slice(&output).unwrap()
    }

    fn call(id: &str) -> Value {
        json!({"id":id,"type":"function","function":{"name":"read","arguments":"{}"}})
    }

    #[test]
    fn unchanged_histories_are_accepted_and_empty_ones_are_rejected() {
        let raw = r#"[{"role":"user","content":"hello"}]"#;
        assert_eq!(messages(raw), Ok(None));
        assert_eq!(messages("[]"), Err(()));
        assert!(tools("[]"));
    }

    #[test]
    fn punctuation_ids_have_one_stable_reserved_encoding() {
        let raw = json!([
            {"role":"assistant","content":null,"tool_calls":[call("call/a")]},
            {"role":"tool","tool_call_id":"call/a","content":null}
        ])
        .to_string();
        let first = normalized(&raw);
        let second = normalized(&raw);
        assert_eq!(first, second);
        let encoded = first[0]["tool_calls"][0]["id"].as_str().unwrap();
        assert_eq!(first[1]["tool_call_id"], encoded);
        assert!(encoded.starts_with(ID_PREFIX));
        assert!(
            encoded
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        );
        assert_eq!(first[1]["content"], "");
        let id = format!("{ID_PREFIX}plain");
        let reserved = normalized(
            &json!([
                {"role":"assistant","content":null,"tool_calls":[call(&id)]},
                {"role":"tool","tool_call_id":id,"content":""}
            ])
            .to_string(),
        );
        assert!(
            reserved[0]["tool_calls"][0]["id"]
                .as_str()
                .unwrap()
                .starts_with(ID_PREFIX)
        );
        assert_ne!(
            reserved[0]["tool_calls"][0]["id"].as_str().unwrap(),
            format!("{ID_PREFIX}plain").as_str()
        );
        assert_eq!(
            reserved[1]["tool_call_id"],
            reserved[0]["tool_calls"][0]["id"]
        );
    }

    #[test]
    fn reasoning_and_cache_control_are_normalized() {
        let value = normalized(
            &json!([
                {
                    "role":"assistant",
                    "content":[{"type":"text","text":"done","cache_control":{"type":"ephemeral","ttl":"2h"}}],
                    "reasoning_details":[
                        {"type":"reasoning.text","text":"foreign"},
                        {"type":"thinking","thinking":"idea","signature":"sig"},
                        {"type":"redacted_thinking","data":"encrypted"},
                        {"type":"thinking","thinking":"unsigned"}
                    ]
                },
                {"role":"user","content":"continue"}
            ])
            .to_string(),
        );
        assert!(value[0]["content"][0].get("cache_control").is_none());
        let details = value[0]["reasoning_details"].as_array().unwrap();
        assert_eq!(details.len(), 2);
        assert_eq!(details[0]["type"], "thinking");
        assert_eq!(details[1]["type"], "redacted_thinking");
        let valid = json!([{"role":"user","content":[{"type":"text","text":"x","cache_control":{"type":"ephemeral","ttl":"1h"}}]}]).to_string();
        assert_eq!(messages(&valid), Ok(None));
    }

    #[test]
    fn blank_users_and_trailing_prefills_are_rejected() {
        for raw in [
            json!([{"role":"user","content":" \n"}]),
            json!([{"role":"user","content":[]}]),
            json!([{"role":"user","content":[{"type":"text","text":" "}]}]),
            json!([
                {"role":"user","content":"hello"},
                {"role":"assistant","content":"prefill"}
            ]),
        ] {
            assert_eq!(messages(&raw.to_string()), Err(()), "{raw}");
        }
    }

    #[test]
    fn tool_results_must_be_unique_and_complete() {
        for raw in [
            json!([{"role":"tool","tool_call_id":"x","content":""}]),
            json!([{"role":"assistant","content":null,"tool_calls":[call("x")]}]),
            json!([
                {"role":"assistant","content":null,"tool_calls":[call("x")]},
                {"role":"tool","tool_call_id":"x","content":""},
                {"role":"tool","tool_call_id":"x","content":""}
            ]),
            json!([
                {"role":"assistant","content":null,"tool_calls":[call("x"),call("x")]},
                {"role":"tool","tool_call_id":"x","content":""}
            ]),
        ] {
            assert_eq!(messages(&raw.to_string()), Err(()), "{raw}");
        }
    }

    #[test]
    fn malformed_histories_are_rejected() {
        for raw in [
            json!({}),
            json!([null]),
            json!([{"role":"user","content":null}]),
            json!([{"role":"assistant","content":null,"tool_calls":{}}]),
            json!([{"role":"assistant","content":null,"tool_calls":[{"id":"x","function":{"name":"read","arguments":"{}"}}]}]),
            json!([{"role":"assistant","content":null,"tool_calls":[{"id":"x","type":"other","function":{"name":"read","arguments":"{}"}}]}]),
            json!([{"role":"assistant","content":null,"tool_calls":[{"id":"x","type":"function","function":{"name":"bad.name","arguments":"{}"}}]}]),
        ] {
            assert_eq!(messages(&raw.to_string()), Err(()), "{raw}");
        }
    }

    #[test]
    fn tools_allow_live_strict_values_and_simple_schemas() {
        let encoded = |parameters: Value, strict: Value| {
            json!([{"type":"function","function":{
                "name":"read-file_2",
                "parameters":parameters,
                "strict":strict
            }}])
            .to_string()
        };
        for strict in [json!(false), json!(null)] {
            assert!(tools(&encoded(json!({}), strict.clone())));
            assert!(tools(&encoded(json!({"type":"object"}), strict)));
        }
        assert!(tools(&encoded(
            json!({"type":"object","additionalProperties":false}),
            json!(true)
        )));
        assert!(!tools(&encoded(json!({}), json!(true))));
        assert!(!tools(&encoded(json!({"type":"object"}), json!(true))));
        for parameters in [
            json!({"anyOf":[]}),
            json!({"allOf":[]}),
            json!({"oneOf":[]}),
            json!({"type":"array"}),
        ] {
            assert!(!tools(&encoded(parameters, json!(false))));
        }
        assert!(tools(&encoded(
            json!({
                "type":"object",
                "enum":[],
                "minLength":"ignored",
                "properties":{"value":{"anyOf":[{"type":"string"},{"type":"null"}]}}
            }),
            json!(false)
        )));
    }

    #[test]
    fn tools_still_validate_names_and_parameter_containers() {
        assert!(!tools(&json!([{"type":"function","function":{"name":"bad.name","parameters":{"type":"object"}}}]).to_string()));
        assert!(!tools(
            &json!([{"type":"function","function":{"name":"read","parameters":[]}}]).to_string()
        ));
    }

    #[test]
    fn input_and_output_are_bounded() {
        assert_eq!(messages(&" ".repeat(MAX_INPUT + 1)), Err(()));
        assert!(!tools(&" ".repeat(MAX_INPUT + 1)));
        let deep = "[".repeat(MAX_DEPTH + 2) + &"]".repeat(MAX_DEPTH + 2);
        assert_eq!(messages(&deep), Err(()));
    }
}
