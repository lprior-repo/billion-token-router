use crate::{
    durable::{Client, Completion, Failure, Intent, Target},
    plan,
};
use ai_deals_core::{
    core::{
        Attempt, Core, Dispatch, Effect, Usage,
        recovery::{RecoveryError, RecoverySnapshot, session_hash},
    },
    domain::{Millis, RequestId},
    wire::Body as Request,
};
use axum::http::HeaderMap;

pub(super) async fn load(client: &Client) -> anyhow::Result<RecoverySnapshot> {
    client.load().await
}

pub(super) fn restore(
    core: &mut Core,
    now: Millis,
    snapshot: RecoverySnapshot,
    out: &mut Vec<Effect>,
) -> Result<(), RecoveryError> {
    core.restore_recovery(now, snapshot, out)
}

pub(super) fn snapshot(core: &Core, now: Millis) -> RecoverySnapshot {
    core.recovery_snapshot(now)
}

pub(super) async fn checkpoint(client: &Client, snapshot: RecoverySnapshot) -> anyhow::Result<()> {
    client.checkpoint(snapshot).await
}

pub(super) fn intent(
    id: RequestId,
    dispatch: &Dispatch,
    body: &Request<'_>,
    headers: &HeaderMap,
) -> Intent {
    let session = plan::conversation(headers, body).map(|session| session_hash(&session));
    Intent {
        request_id: id.get(),
        session,
        target: target(&dispatch.attempt),
        max_tokens: dispatch.max_tokens.get(),
    }
}

fn target(attempt: &Attempt) -> Target {
    match attempt {
        Attempt::Cloud(route) => Target::Cloud {
            venue: route.venue,
            model: route.model.as_str().to_owned(),
            seller: single_seller(route),
        },
        Attempt::Local(gpu) => Target::Gpu(*gpu),
    }
}

fn single_seller(route: &ai_deals_core::book::Route) -> Option<String> {
    let mut sellers = route.ids();
    match (sellers.next(), sellers.next()) {
        (Some(seller), None) => Some(seller.as_str().to_owned()),
        _ => None,
    }
}

fn from_usage(usage: Usage) -> Completion {
    Completion {
        prompt_tokens: usage.prompt.get(),
        completion_tokens: usage.completion.get(),
        cost_micro: usage.charged.map(|charged| charged.get()),
    }
}

pub(super) fn completion(usage: Option<Usage>) -> Completion {
    usage.map_or_else(Completion::default, from_usage)
}

pub(super) fn failure(unknown: bool, usage: Option<Usage>) -> Failure {
    Failure {
        unknown,
        usage: usage.map(from_usage),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ai_deals_core::domain::{Gpu, Spend, Tokens};

    #[test]
    fn local_intent_uses_hashed_header_session() {
        let body = Request::parse(br#"{"messages":[]}"#).unwrap();
        let dispatch = Dispatch {
            attempt: Attempt::Local(Gpu::Rtx5090),
            max_tokens: Tokens::new(123),
        };
        let mut headers = HeaderMap::new();
        headers.insert("x-ai-deals-session", "session-a".parse().unwrap());

        let intent = intent(RequestId::new(7), &dispatch, &body, &headers);

        assert_eq!(intent.request_id, 7);
        assert_eq!(
            intent.session.as_deref(),
            Some(session_hash(&"session-a".parse().unwrap()).as_str())
        );
        assert_eq!(intent.target, Target::Gpu(Gpu::Rtx5090));
        assert_eq!(intent.max_tokens, 123);
    }

    #[test]
    fn tiered_intent_uses_the_same_isolated_identity_as_scheduler() {
        let dispatch = Dispatch {
            attempt: Attempt::Local(Gpu::Rtx5090),
            max_tokens: Tokens::new(123),
        };
        let headers = HeaderMap::new();
        let intent_for = |model: &str| {
            let raw = format!(r#"{{"model":"{model}","ai_deals_session":"shared"}}"#);
            let body = Request::parse(raw.as_bytes()).unwrap();
            intent(RequestId::new(7), &dispatch, &body, &headers)
        };
        let automatic = intent_for("auto");
        let main = intent_for("main");
        let economy = intent_for("economy");
        assert_ne!(main.session, automatic.session);
        assert_ne!(economy.session, automatic.session);
        assert_ne!(main.session, economy.session);

        let raw = br#"{"model":"main","ai_deals_session":"shared"}"#;
        let body = Request::parse(raw).unwrap();
        let scoped = plan::conversation(&headers, &body).unwrap();
        assert_eq!(
            main.session.as_deref(),
            Some(session_hash(&scoped).as_str())
        );
    }

    #[test]
    fn usage_converts_to_completion_and_failure() {
        let usage = Usage {
            prompt: Tokens::new(11),
            completion: Tokens::new(13),
            charged: Some(Spend::new(17)),
        };

        assert_eq!(
            completion(Some(usage)),
            Completion {
                prompt_tokens: 11,
                completion_tokens: 13,
                cost_micro: Some(17),
            }
        );
        assert_eq!(
            failure(true, Some(usage)),
            Failure {
                unknown: true,
                usage: Some(completion(Some(usage))),
            }
        );
        assert_eq!(completion(None), Completion::default());
        assert_eq!(failure(false, None).usage, None);
    }
}
