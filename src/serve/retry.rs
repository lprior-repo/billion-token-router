use axum::http::{HeaderMap, header};
use backon::{BackoffBuilder, ExponentialBackoff, ExponentialBuilder};
use std::time::{Duration, SystemTime};

pub(super) async fn wait(backoff: &mut Option<ExponentialBackoff>) {
    let delays = backoff.get_or_insert_with(|| {
        ExponentialBuilder::default()
            .with_min_delay(Duration::from_millis(200))
            .with_max_delay(Duration::from_secs(2))
            .with_max_times(super::MAX_STEPS)
            .with_jitter()
            .build()
    });
    if let Some(delay) = delays.next() {
        tokio::time::sleep(delay).await;
    }
}

pub fn retry_after(headers: &HeaderMap) -> Option<Duration> {
    let value = headers.get(header::RETRY_AFTER)?.to_str().ok()?.trim();
    if !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()) {
        return value.parse::<u64>().ok().map(Duration::from_secs);
    }

    let retry_at = httpdate::parse_http_date(value).ok()?;
    let server_date = headers
        .get(header::DATE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| httpdate::parse_http_date(value.trim()).ok());
    let reference = match server_date {
        Some(date) => date,
        None => SystemTime::now(),
    };
    retry_at
        .duration_since(reference)
        .ok()
        .or(Some(Duration::ZERO))
}

#[cfg(test)]
mod tests {
    use super::retry_after;
    use axum::http::{HeaderMap, HeaderValue, header};
    use std::time::{Duration, SystemTime};

    fn http_date(at: SystemTime) -> Result<HeaderValue, axum::http::header::InvalidHeaderValue> {
        httpdate::fmt_http_date(at).parse()
    }

    #[test]
    fn parses_delta_seconds_and_zero() {
        let mut headers = HeaderMap::new();
        headers.insert(header::RETRY_AFTER, HeaderValue::from_static("17"));
        assert_eq!(retry_after(&headers), Some(Duration::from_secs(17)));

        headers.insert(header::RETRY_AFTER, HeaderValue::from_static("0"));
        assert_eq!(retry_after(&headers), Some(Duration::ZERO));
    }

    #[test]
    fn trims_optional_whitespace_around_delta_seconds() -> anyhow::Result<()> {
        let mut headers = HeaderMap::new();
        headers.insert(header::RETRY_AFTER, HeaderValue::from_bytes(b" \t42\t ")?);
        assert_eq!(retry_after(&headers), Some(Duration::from_secs(42)));
        Ok(())
    }

    #[test]
    fn handles_delta_second_bounds_without_overflow() {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::RETRY_AFTER,
            HeaderValue::from_static("18446744073709551615"),
        );
        assert_eq!(retry_after(&headers), Some(Duration::from_secs(u64::MAX)));

        headers.insert(
            header::RETRY_AFTER,
            HeaderValue::from_static("18446744073709551616"),
        );
        assert_eq!(retry_after(&headers), None);
    }

    #[test]
    fn parses_http_date_relative_to_server_date() -> anyhow::Result<()> {
        let server_date = SystemTime::UNIX_EPOCH + Duration::from_secs(1_600_000_000);
        let retry_date = server_date + Duration::from_secs(90);
        let mut headers = HeaderMap::new();
        headers.insert(header::DATE, http_date(server_date)?);
        headers.insert(header::RETRY_AFTER, http_date(retry_date)?);
        assert_eq!(retry_after(&headers), Some(Duration::from_secs(90)));
        Ok(())
    }

    #[test]
    fn past_http_date_is_zero_relative_to_server_date() -> anyhow::Result<()> {
        let server_date = SystemTime::UNIX_EPOCH + Duration::from_secs(1_600_000_000);
        let retry_date = server_date - Duration::from_secs(1);
        let mut headers = HeaderMap::new();
        headers.insert(header::DATE, http_date(server_date)?);
        headers.insert(header::RETRY_AFTER, http_date(retry_date)?);
        assert_eq!(retry_after(&headers), Some(Duration::ZERO));
        Ok(())
    }

    #[test]
    fn missing_or_invalid_retry_after_is_absent() -> anyhow::Result<()> {
        let mut headers = HeaderMap::new();
        assert_eq!(retry_after(&headers), None);

        headers.insert(header::RETRY_AFTER, HeaderValue::from_static(""));
        assert_eq!(retry_after(&headers), None);
        headers.insert(header::RETRY_AFTER, HeaderValue::from_static("+1"));
        assert_eq!(retry_after(&headers), None);
        headers.insert(header::RETRY_AFTER, HeaderValue::from_static("not a date"));
        assert_eq!(retry_after(&headers), None);
        headers.insert(header::RETRY_AFTER, HeaderValue::from_bytes(b"\xff")?);
        assert_eq!(retry_after(&headers), None);
        Ok(())
    }
}
