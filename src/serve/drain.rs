use axum::{
    Router,
    http::{StatusCode, header},
    response::Response,
};
use std::{future::IntoFuture, io};
use tokio::{
    net::TcpListener,
    signal::unix::{SignalKind, signal},
    sync::watch,
};

// Each admitted chat owns one receiver, from upload through relay teardown.
// Subscribe before reading the flag so shutdown cannot miss a racing admission.
#[derive(Clone)]
pub struct Drain(watch::Sender<bool>);

impl Drain {
    pub(super) fn new() -> Self {
        Self(watch::Sender::new(false))
    }

    pub(super) fn enter(&self) -> Option<watch::Receiver<bool>> {
        let guard = self.0.subscribe();
        let stopping = *guard.borrow();
        (!stopping).then_some(guard)
    }

    pub(super) fn unavailable() -> Response {
        let mut response = super::error(
            StatusCode::SERVICE_UNAVAILABLE,
            "server_error",
            "ai-deals: router restarting",
        );
        response
            .headers_mut()
            .insert(header::RETRY_AFTER, header::HeaderValue::from_static("1"));
        response
    }

    pub(super) async fn serve(self, listener: TcpListener, router: Router) -> io::Result<()> {
        let mut term = signal(SignalKind::terminate())?;
        let mut interrupt = signal(SignalKind::interrupt())?;
        let mut stop = self.0.subscribe();
        let active = self.0.clone();
        let shutdown = async move {
            let _ = stop.wait_for(|stopping| *stopping).await;
            drop(stop);
            active.closed().await;
        };
        let server = axum::serve(listener, router)
            .with_graceful_shutdown(shutdown)
            .into_future();
        tokio::pin!(server);
        let signals = async {
            for _ in 0..2 {
                tokio::select! {
                    _ = term.recv() => (),
                    _ = interrupt.recv() => (),
                }
                if self.0.send_replace(true) {
                    break;
                }
                eprintln!("ai-deals: draining active requests; new chats receive 503 Retry-After");
            }
            eprintln!("ai-deals: second stop signal, terminating active requests");
        };
        tokio::select! {
            result = &mut server => result,
            _ = signals => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn active_chat_keeps_listener_available_for_retry_responses() {
        let (router, _, drain) = super::super::app(
            std::path::PathBuf::new(),
            super::super::client().unwrap(),
            super::super::ReqwestUpstream(super::super::client().unwrap()),
            crate::plan::Tuning::default(),
            None,
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let guard = drain.enter().unwrap();
        let signal = drain.0.clone();
        let task = tokio::spawn(drain.serve(listener, router));
        signal.send_replace(true);
        let client = super::super::client().unwrap();
        for path in ["v1", "gpu/5090/v1", "gpu/3090/v1"] {
            let reply = client
                .post(format!("http://{addr}/{path}/chat/completions"))
                .body("{}")
                .send()
                .await
                .unwrap();
            assert_eq!(reply.status(), StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(reply.headers()[header::RETRY_AFTER], "1");
        }
        drop(guard);
        tokio::time::timeout(std::time::Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}
