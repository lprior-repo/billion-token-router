use super::generation::{Generation, GenerationGuard};
use arc_swap::ArcSwapOption;
use axum::{
    Router,
    body::Body,
    extract::State,
    http::{HeaderName, Request, Response, StatusCode, Uri, header},
    response::IntoResponse,
    routing::any,
};
use bytes::Bytes;
use http_body::{Frame, SizeHint};
use hyper::body::Incoming;
use hyper_util::rt::TokioIo;
use parking_lot::RwLock;
use std::{
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};
use tokio::{net::UnixStream, task::AbortHandle};

const HOP_HEADERS: [HeaderName; 8] = [
    header::CONNECTION,
    HeaderName::from_static("keep-alive"),
    header::PROXY_AUTHENTICATE,
    header::PROXY_AUTHORIZATION,
    header::TE,
    header::TRAILER,
    header::TRANSFER_ENCODING,
    header::UPGRADE,
];

#[derive(Clone)]
pub(crate) struct Proxy {
    inner: Arc<Inner>,
}

struct Inner {
    current: ArcSwapOption<Generation>,
    // A swap excludes admission, so a request either joins the old generation
    // before it drains or joins the new one afterwards. No planned-drain 503.
    admission: RwLock<()>,
}

struct ConnectionGuard {
    generation: Option<GenerationGuard>,
    task: Option<AbortHandle>,
}

struct ProtectedBody {
    inner: Pin<Box<Incoming>>,
    _generation: Option<GenerationGuard>,
    task: Option<AbortHandle>,
}

impl Proxy {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Inner {
                current: ArcSwapOption::empty(),
                admission: RwLock::new(()),
            }),
        }
    }

    pub fn router(&self) -> Router {
        Router::new().fallback(any(handle)).with_state(self.clone())
    }

    pub fn swap(&self, next: Arc<Generation>) -> Option<Arc<Generation>> {
        let _exclusive = self.inner.admission.write();
        let previous = self.inner.current.swap(Some(Arc::clone(&next)));
        if let Some(previous) = &previous {
            previous.begin_drain();
        }
        previous
    }

    pub fn rollback(&self, previous: &Arc<Generation>) -> bool {
        let _exclusive = self.inner.admission.write();
        if !previous.reactivate() {
            return false;
        }
        self.inner.current.store(Some(Arc::clone(previous)));
        true
    }

    pub fn clear_if_current(&self, id: u64) {
        let _exclusive = self.inner.admission.write();
        if self
            .inner
            .current
            .load_full()
            .is_some_and(|current| current.id() == id)
        {
            self.inner.current.store(None);
        }
    }

    pub fn drain_all(&self, generations: &[Arc<Generation>]) {
        let _exclusive = self.inner.admission.write();
        self.inner.current.store(None);
        for generation in generations {
            generation.begin_drain();
        }
    }

    fn admit(&self) -> Option<(Arc<Generation>, GenerationGuard)> {
        let _shared = self.inner.admission.read();
        let generation = self.inner.current.load_full()?;
        let guard = generation.enter()?;
        Some((generation, guard))
    }
}

impl ConnectionGuard {
    fn new(generation: GenerationGuard, task: AbortHandle) -> Self {
        Self {
            generation: Some(generation),
            task: Some(task),
        }
    }

    fn protect(mut self, inner: Incoming) -> ProtectedBody {
        ProtectedBody {
            inner: Box::pin(inner),
            _generation: self.generation.take(),
            task: self.task.take(),
        }
    }
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

impl http_body::Body for ProtectedBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        self.get_mut().inner.as_mut().poll_frame(context)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

impl Drop for ProtectedBody {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

fn internal_path(uri: &Uri) -> bool {
    let path = uri.path();
    path == "/internal" || path.starts_with("/internal/")
}

fn nominated_headers(headers: &header::HeaderMap) -> Vec<HeaderName> {
    headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .filter_map(|name| name.trim().parse::<HeaderName>().ok())
        .collect()
}

fn strip_hop_headers(headers: &mut header::HeaderMap) {
    let nominated = nominated_headers(headers);
    for name in HOP_HEADERS.iter().chain(nominated.iter()) {
        headers.remove(name);
    }
}

fn outbound(request: Request<Body>) -> Result<Request<Body>, Response<Body>> {
    if internal_path(request.uri()) {
        return Err(StatusCode::NOT_FOUND.into_response());
    }
    let (mut parts, body) = request.into_parts();
    let path = parts
        .uri
        .path_and_query()
        .cloned()
        .unwrap_or_else(|| axum::http::uri::PathAndQuery::from_static("/"));
    parts.uri = Uri::builder()
        .path_and_query(path)
        .build()
        .map_err(|_| StatusCode::BAD_REQUEST.into_response())?;
    parts.version = axum::http::Version::HTTP_11;
    strip_hop_headers(&mut parts.headers);
    parts.headers.insert(
        header::HOST,
        axum::http::HeaderValue::from_static("localhost"),
    );
    Ok(Request::from_parts(parts, body))
}

fn bad_gateway() -> Response<Body> {
    (
        StatusCode::BAD_GATEWAY,
        "billion-token-router: worker unavailable",
    )
        .into_response()
}

async fn handle(State(proxy): State<Proxy>, request: Request<Body>) -> Response<Body> {
    let request = match outbound(request) {
        Ok(request) => request,
        Err(response) => return response,
    };
    let Some((generation, guard)) = proxy.admit() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::RETRY_AFTER, "1")],
            "billion-token-router: worker starting",
        )
            .into_response();
    };
    send(generation, guard, request).await
}

async fn send(
    generation: Arc<Generation>,
    guard: GenerationGuard,
    request: Request<Body>,
) -> Response<Body> {
    let stream = match UnixStream::connect(generation.socket()).await {
        Ok(stream) => stream,
        Err(_) => return bad_gateway(),
    };
    let handshake = hyper::client::conn::http1::handshake::<_, Body>(TokioIo::new(stream)).await;
    let (mut sender, connection) = match handshake {
        Ok(parts) => parts,
        Err(_) => return bad_gateway(),
    };
    let task = tokio::spawn(async move {
        drop(connection.await);
    });
    let guard = ConnectionGuard::new(guard, task.abort_handle());
    let response = match sender.send_request(request).await {
        Ok(response) => response,
        Err(_) => return bad_gateway(),
    };
    let (mut parts, incoming) = response.into_parts();
    strip_hop_headers(&mut parts.headers);
    Response::from_parts(parts, Body::new(guard.protect(incoming)))
}

pub(crate) async fn ready(socket: &std::path::Path) -> anyhow::Result<bool> {
    let stream = UnixStream::connect(socket).await?;
    let request = Request::builder()
        .method("GET")
        .uri("/internal/ready")
        .header(header::HOST, "localhost")
        .version(axum::http::Version::HTTP_11)
        .body(http_body_util::Empty::<Bytes>::new())?;
    let (mut sender, connection) = hyper::client::conn::http1::handshake::<
        _,
        http_body_util::Empty<Bytes>,
    >(TokioIo::new(stream))
    .await?;
    let task = tokio::spawn(async move {
        drop(connection.await);
    });
    let response = sender.send_request(request).await;
    task.abort();
    Ok(response?.status() == StatusCode::OK)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    #[test]
    fn internal_routes_are_not_exposed() {
        for path in [
            "/internal",
            "/internal/ready",
            "/internal/a?secret=**redacted**",
        ] {
            let uri = path.parse().unwrap();
            assert!(internal_path(&uri));
        }
        for path in ["/v1/models", "/internalized", "/v1/internal/ready"] {
            let uri = path.parse().unwrap();
            assert!(!internal_path(&uri));
        }
    }

    #[test]
    fn outbound_uses_origin_form_and_local_host() {
        let request = Request::builder()
            .uri("http://public.example/v1/models?verbose=true")
            .header(header::HOST, "public.example")
            .body(Body::empty())
            .unwrap();
        let request = outbound(request).ok().unwrap();
        assert_eq!(request.uri().to_string(), "/v1/models?verbose=true");
        assert_eq!(request.uri().scheme(), None);
        assert_eq!(request.uri().authority(), None);
        assert_eq!(request.headers().get(header::HOST).unwrap(), "localhost");
    }

    #[test]
    fn connection_nominated_headers_are_removed() {
        let mut headers = header::HeaderMap::new();
        headers.insert(header::CONNECTION, HeaderValue::from_static("x-remove"));
        headers.insert("x-remove", HeaderValue::from_static("yes"));
        headers.insert("x-keep", HeaderValue::from_static("yes"));
        strip_hop_headers(&mut headers);
        assert!(!headers.contains_key("x-remove"));
        assert!(headers.contains_key("x-keep"));
        assert!(!headers.contains_key(header::CONNECTION));
    }
}
