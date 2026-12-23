use super::{Body, Bytes, Refusal, Response, StatusCode, Tokens, error, refused};
use ai_deals_core::{core::MAX_WAITING, wire::MAX_BODY};
use axum::body::HttpBody;
use futures_util::StreamExt;
use std::{sync::Arc, time::Duration};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};
use tower::BoxError;

pub(super) const MAX_UPLOADS: usize = 32;
const UPLOAD_WAIT: Duration = Duration::from_secs(30);
type Upload = (Bytes, OwnedSemaphorePermit);
#[derive(Clone)]
pub(super) struct Uploads {
    admitted: Arc<Semaphore>,
    active: Arc<Semaphore>,
    budget: Arc<Semaphore>,
}

pub(super) fn uploads_with(limits: &super::Limits) -> Uploads {
    bounded(limits.max_uploads, MAX_WAITING, limits.upload_bytes)
}

fn bounded(active: usize, waiting: usize, upload_bytes: usize) -> Uploads {
    Uploads {
        admitted: Arc::new(Semaphore::new(active + waiting + 1)),
        active: Arc::new(Semaphore::new(active)),
        budget: Arc::new(Semaphore::new(upload_bytes)),
    }
}

pub(super) async fn admit(uploads: Uploads, body: Body) -> Result<Upload, BoxError> {
    let _slot = uploads.admitted.try_acquire()?;
    tokio::time::timeout(UPLOAD_WAIT, async {
        let _active = uploads.active.acquire().await?;
        receive(uploads.budget, body).await
    })
    .await?
}

async fn receive(budget: Arc<Semaphore>, body: Body) -> Result<Upload, BoxError> {
    let hint = body.size_hint();
    if hint.lower() > MAX_BODY as u64 {
        return Err("request body exceeds limit".into());
    }
    let limit = hint
        .upper()
        .map_or(MAX_BODY, |n| n.min(MAX_BODY as u64) as usize);
    let mut chunks = body.into_data_stream();
    let mut charge = Arc::clone(&budget).try_acquire_many_owned(0)?;
    let mut first = None;
    let mut buffer = Vec::new();
    let mut received = 0;
    while let Some(chunk) = chunks.next().await {
        tokio::task::consume_budget().await;
        let chunk = chunk?;
        if chunk.is_empty() {
            continue;
        }
        if chunk.len() > limit - received {
            return Err("request body exceeds limit".into());
        }
        received += chunk.len();
        let reserved = charge.num_permits();
        if received > reserved {
            let target = received.max((buffer.capacity() * 2).min(limit));
            let acquire =
                |size: usize| Arc::clone(&budget).try_acquire_many_owned((size - reserved) as u32);
            let extra = match acquire(target) {
                Err(TryAcquireError::NoPermits) if target > received => acquire(received)?,
                other => other?,
            };
            charge.merge(extra);
        }
        if reserved == 0 {
            first = Some(chunk);
            continue;
        }
        buffer.try_reserve_exact(charge.num_permits() - buffer.len())?;
        if let Some(head) = first.take() {
            buffer.extend_from_slice(&head);
        }
        buffer.extend_from_slice(&chunk);
    }
    let bytes = match first {
        Some(chunk) => chunk,
        None if buffer.len() == buffer.capacity() => Bytes::from(buffer),
        // Unknown-length uploads must not keep uncharged spare capacity.
        None => Bytes::from(buffer.into_boxed_slice()),
    };
    drop(charge.split(charge.num_permits() - received));
    Ok((bytes, charge))
}

pub(super) fn failure(err: BoxError) -> Response {
    if err.is::<TryAcquireError>() {
        return refused(Refusal::Busy, Tokens::new(0));
    }
    if err.is::<tokio::time::error::Elapsed>() {
        return error(
            StatusCode::REQUEST_TIMEOUT,
            "timeout",
            "billion-token-router: upload timed out",
        );
    }
    error(
        StatusCode::PAYLOAD_TOO_LARGE,
        "invalid_request_error",
        "billion-token-router: invalid or oversized request body",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::{poll, stream};

    #[tokio::test(start_paused = true)]
    async fn slow_uploads_are_bounded_shed_then_release_capacity() -> Result<(), BoxError> {
        let service = bounded(1, 1, crate::serve::UPLOAD_BYTES);
        let blocked = || {
            admit(
                service.clone(),
                Body::from_stream(stream::pending::<Result<Bytes, std::io::Error>>()),
            )
        };
        let mut pending = Vec::new();
        for _ in 0..3 {
            let mut future = Box::pin(blocked());
            assert!(poll!(&mut future).is_pending());
            pending.push(future);
            tokio::task::yield_now().await;
        }
        let err = blocked().await.err().ok_or("expected overload")?;
        assert!(err.is::<TryAcquireError>());
        let response = failure(err);
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers()["retry-after"], "5");
        for upload in pending {
            assert_eq!(
                failure(upload.await.err().ok_or("expected timeout")?).status(),
                StatusCode::REQUEST_TIMEOUT
            );
        }
        tokio::task::yield_now().await;
        let (bytes, guard) = admit(service, Body::from("ok")).await?;
        assert_eq!(bytes, "ok");
        assert_eq!(guard.num_permits(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn incomplete_uploads_never_reserve_unreceived_bytes() -> Result<(), BoxError> {
        let budget = Arc::new(Semaphore::new(crate::serve::UPLOAD_BYTES));
        let mut uploads = Vec::new();
        for _ in 0..16 {
            let chunks = stream::iter([Ok::<_, std::io::Error>("a")]).chain(stream::pending());
            let mut upload = Box::pin(receive(Arc::clone(&budget), Body::from_stream(chunks)));
            assert!(poll!(&mut upload).is_pending());
            uploads.push(upload);
        }
        let (bytes, charge) = receive(Arc::clone(&budget), Body::from("ok")).await?;
        assert_eq!(bytes, "ok");
        assert_eq!(budget.available_permits(), super::super::UPLOAD_BYTES - 18);
        drop((uploads, charge));
        assert_eq!(budget.available_permits(), super::super::UPLOAD_BYTES);
        Ok(())
    }

    #[tokio::test]
    async fn partial_upload_sheds_without_holding_capacity() -> Result<(), BoxError> {
        let budget = Arc::new(Semaphore::new(5));
        let make = |last| {
            Body::from_stream(stream::iter(
                ["a", "", "bc", last].map(Ok::<_, std::io::Error>),
            ))
        };
        let err = receive(Arc::clone(&budget), make("def"))
            .await
            .err()
            .ok_or("expected overload")?;
        assert_eq!(failure(err).status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(budget.available_permits(), 5);
        let (bytes, charge) = receive(Arc::clone(&budget), make("de")).await?;
        assert_eq!(bytes, "abcde");
        assert_eq!(charge.num_permits(), 5);
        Ok(())
    }

    #[tokio::test]
    async fn incomplete_growth_respects_the_advertised_upper_bound() -> Result<(), BoxError> {
        let budget = Arc::new(Semaphore::new(8));
        let chunks =
            stream::iter(["ab", "cd", "e"].map(Ok::<_, std::io::Error>)).chain(stream::pending());
        let body = Body::new(http_body_util::Limited::new(Body::from_stream(chunks), 6));
        let mut upload = Box::pin(receive(Arc::clone(&budget), body));
        assert!(poll!(&mut upload).is_pending());
        let (bytes, charge) = receive(Arc::clone(&budget), Body::from("ok")).await?;
        assert_eq!(bytes, "ok");
        drop((upload, charge));
        assert_eq!(budget.available_permits(), 8);
        Ok(())
    }

    #[tokio::test]
    async fn fragmented_limit_and_stream_errors_release_the_budget() -> Result<(), BoxError> {
        let budget = Arc::new(Semaphore::new(MAX_BODY + 1));
        let chunk = Bytes::from(vec![42; MAX_BODY / 2]);
        let body =
            |tail| Body::from_stream(stream::iter([Ok(chunk.clone()), Ok(chunk.clone()), tail]));
        let (bytes, charge) = receive(Arc::clone(&budget), body(Ok(Bytes::new()))).await?;
        assert_eq!((bytes.len(), charge.num_permits()), (MAX_BODY, MAX_BODY));
        assert_eq!(budget.available_permits(), 1);
        drop((bytes, charge));
        for tail in [
            Ok(Bytes::from_static(b"x")),
            Err(std::io::Error::other("broken upload")),
        ] {
            let err = receive(Arc::clone(&budget), body(tail))
                .await
                .err()
                .ok_or("expected upload failure")?;
            assert_eq!(failure(err).status(), StatusCode::PAYLOAD_TOO_LARGE);
            assert_eq!(budget.available_permits(), MAX_BODY + 1);
        }
        Ok(())
    }

    #[tokio::test]
    async fn chunked_bodies_retain_only_received_bytes() -> Result<(), BoxError> {
        let budget = Arc::new(Semaphore::new(MAX_BODY));
        let body = Body::from_stream(stream::iter(["a", "b", "c"].map(Ok::<_, std::io::Error>)));
        let (bytes, charge) = receive(Arc::clone(&budget), body).await?;
        assert_eq!(bytes, "abc");
        assert_eq!(budget.available_permits(), MAX_BODY - 3);
        drop(charge);
        assert_eq!(budget.available_permits(), MAX_BODY);
        Ok(())
    }
}
