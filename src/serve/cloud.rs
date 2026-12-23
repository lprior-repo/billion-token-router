use super::{Hub, Shell, Upstream};
use ai_deals_core::{
    core::pacing::{Decision, Pacing, Signal},
    domain::{Millis, RequestId},
};
use axum::{
    Json,
    extract::State,
    http::{StatusCode, header},
    response::Response,
};
use backon::{BackoffBuilder, ExponentialBackoff, ExponentialBuilder};
use ratewise::{Limits, RateLimiter};
use serde::Serialize;
use std::fmt::Write as _;
use std::time::Duration;
use tokio::{sync::Notify, time::Instant};

const HOST: &str = "surplus";
const STARTS_PER_SECOND: f64 = 20.0;

pub(super) fn limiter(limits: &super::Limits) -> Result<RateLimiter, ratewise::InvalidLimits> {
    Ok(RateLimiter::adaptive(Limits::new(
        limits.starts_per_second,
        limits.pacing_burst.max(1),
    )?))
}

pub(super) struct Feedback {
    epoch: Instant,
    policy: Pacing,
    starts_per_second: f64,
    backoff: Option<ExponentialBackoff>,
}

impl Default for Feedback {
    fn default() -> Self {
        Self::with_rate(STARTS_PER_SECOND)
    }
}

impl Feedback {
    pub(super) fn with_rate(starts_per_second: f64) -> Self {
        Self {
            epoch: Instant::now(),
            policy: Pacing::default(),
            starts_per_second,
            backoff: None,
        }
    }
}

fn ceil_ms(duration: Duration) -> u64 {
    duration
        .as_nanos()
        .div_ceil(1_000_000)
        .min(u128::from(u64::MAX)) as u64
}

#[derive(Serialize)]
pub(super) struct Metrics {
    pub starts_per_second: f64,
    pub responses_429: u64,
    pub cooldown_ms: u64,
    pub recovering: bool,
    pub cooldowns: u64,
}

impl Feedback {
    fn at(&self) -> Millis {
        Millis::new(self.epoch.elapsed().as_millis().min(i64::MAX as u128) as i64)
    }

    pub(super) fn remaining(&self) -> Duration {
        Duration::from_millis(self.policy.cooldown_ms(self.at()))
    }

    fn wait(&self) -> Duration {
        Duration::from_millis(self.policy.wait_ms(self.at()))
    }

    pub(super) fn limited(&mut self, limiter: &RateLimiter, hint: Option<Duration>, status: u16) {
        let at = self.at();
        let backoff_ms = if self.policy.cooldown_ms(at) == 0 {
            let delays = self.backoff.get_or_insert_with(|| {
                ExponentialBuilder::default()
                    .with_max_delay(Duration::from_secs(15))
                    .without_max_times()
                    .with_jitter()
                    .build()
            });
            delays.next().map_or(15_000, ceil_ms)
        } else {
            0
        };
        let signal = Signal::Limited {
            status,
            retry_ms: hint.map(ceil_ms),
            backoff_ms,
        };
        let (policy, decision) = self.policy.transition(at, signal);
        self.policy = policy;
        if decision == Decision::SlowDown {
            limiter.record_slow_down(HOST);
        }
    }

    pub(super) fn committed(&mut self, limiter: &RateLimiter) {
        if self.remaining().is_zero() {
            self.backoff = None;
            limiter.record_ok(HOST);
        }
    }

    pub(super) fn metrics(&self, limiter: &RateLimiter) -> Metrics {
        let rate = limiter.current_rate(HOST);
        let cooldown_ms = self.policy.cooldown_ms(self.at());
        let (responses_429, cooldowns) = self.policy.counts();
        Metrics {
            starts_per_second: rate,
            responses_429,
            cooldown_ms,
            recovering: cooldown_ms == 0 && rate < self.starts_per_second,
            cooldowns,
        }
    }
}

#[derive(Serialize)]
pub(super) struct Snapshot {
    #[serde(flatten)]
    pub(super) router: ai_deals_core::core::Status,
    pub(super) rate_limit: Metrics,
    draining: bool,
}

impl<U> Hub<U> {
    pub(super) fn allow_start(&self, id: RequestId) -> bool {
        let spacing = |rate: f64| {
            if self.limits.pacing_burst > 1 {
                0
            } else {
                (1000.0 / rate).ceil() as u64
            }
        };
        self.with(|l| {
            let spacing_ms = spacing(self.limiter.current_rate(HOST));
            let feedback = &mut l.feedback;
            let (policy, decision) = feedback
                .policy
                .transition(feedback.at(), Signal::Start { spacing_ms });
            if decision != Decision::Send || !l.core.start_cloud(self.at(), id) {
                return false;
            }
            feedback.policy = policy;
            l.flush();
            true
        })
    }

    pub(super) fn service_unavailable(
        &self,
        attempt: &ai_deals_core::core::Attempt,
        seller: Option<&ai_deals_core::domain::SellerId>,
        hint: Option<Duration>,
        detail: &[u8],
    ) -> bool {
        let (ai_deals_core::core::Attempt::Cloud(route), Some(delay)) = (attempt, hint) else {
            return false;
        };
        if !ai_deals_core::wire::supply_unavailable(detail) {
            return self.throttled(StatusCode::SERVICE_UNAVAILABLE, hint);
        }
        self.with(|l| {
            l.core
                .pause_supply(self.at(), route, seller, ceil_ms(delay), &mut l.effects);
            l.flush();
        });
        false
    }

    pub(super) fn throttled(&self, status: StatusCode, hint: Option<Duration>) -> bool {
        if status == StatusCode::TOO_MANY_REQUESTS
            || (status == StatusCode::SERVICE_UNAVAILABLE && hint.is_some())
        {
            self.with(|l| {
                l.feedback.limited(&self.limiter, hint, status.as_u16());
                let delay = l.feedback.remaining().as_millis().min(i64::MAX as u128) as i64;
                l.core.pause_cloud(self.at(), delay, &mut l.effects);
                l.flush();
            });
            return true;
        }
        false
    }

    pub(super) fn retry_hint(&self, response: &mut Response) {
        let remaining = self.with(|l| l.feedback.remaining());
        if !remaining.is_zero() {
            let seconds = remaining
                .as_secs()
                .saturating_add(u64::from(remaining.subsec_nanos() != 0));
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, seconds.into());
        }
    }

    pub(super) fn snapshot(&self, at: ai_deals_core::domain::Millis) -> Snapshot {
        self.with(|l| Snapshot {
            router: l.core.status(at),
            rate_limit: l.feedback.metrics(&self.limiter),
            draining: self.drain.is_draining(),
        })
    }
}

pub(super) async fn status_json<U: Upstream>(State(shell): State<Shell<U>>) -> Json<Snapshot> {
    Json(shell.hub.snapshot(shell.hub.at()))
}

pub(super) async fn status<U: Upstream>(State(shell): State<Shell<U>>) -> String {
    let at = shell.hub.at();
    let snapshot = shell.hub.snapshot(at);
    let mut out = crate::plan::render(&snapshot.router, at);
    if snapshot.draining {
        out.push_str("Draining: new chats receive HTTP 503 until restart\n");
    }
    let m = snapshot.rate_limit;
    let state = if m.cooldown_ms > 0 {
        "paused"
    } else if m.recovering {
        "recovering"
    } else {
        "normal"
    };
    let _ = writeln!(
        out,
        "Cloud pacing {state} · {:.2} starts/s · HTTP 429 {} · cooldowns {} · {}ms remaining",
        m.starts_per_second, m.responses_429, m.cooldowns, m.cooldown_ms
    );
    out
}

pub(super) async fn run<U>(hub: &Hub<U>, demand: &Notify) {
    loop {
        demand.notified().await;
        while let Some(pause) = hub.with(|l| {
            if !l.core.needs_permit() {
                return None;
            }
            let pause = l.feedback.wait();
            (!pause.is_zero() || l.core.can_grant_cloud(hub.at())).then_some(pause)
        }) {
            if !pause.is_zero() {
                tokio::time::sleep(pause.min(Duration::from_secs(60))).await;
                continue;
            }
            hub.limiter.acquire(HOST).await;
            let more = hub.with(|l| {
                if !l.feedback.wait().is_zero() {
                    return true;
                }
                if !l.core.grant_cloud(hub.at(), &mut l.effects) {
                    return false;
                }
                l.flush();
                true
            });
            if !more {
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn clustered_limits_extend_the_pause_once_then_successes_restore_capacity()
    -> anyhow::Result<()> {
        let limiter = limiter(&crate::serve::Limits::default())?;
        let mut f = Feedback::default();
        f.limited(&limiter, Some(Duration::from_secs(2)), 429);
        assert!(f.remaining() >= Duration::from_secs(2));
        for _ in 0..199 {
            f.limited(&limiter, None, 429);
            f.committed(&limiter);
        }
        f.limited(&limiter, Some(Duration::from_secs(12)), 503);
        let metrics = f.metrics(&limiter);
        assert_eq!(metrics.responses_429, 200);
        assert_eq!(metrics.cooldowns, 1);
        assert_eq!(metrics.starts_per_second, 10.0);
        assert_eq!(metrics.cooldown_ms, 12_000);
        tokio::time::advance(f.remaining()).await;
        assert!(f.metrics(&limiter).recovering);
        for _ in 0..50 {
            f.committed(&limiter);
        }
        let metrics = f.metrics(&limiter);
        assert_eq!(metrics.starts_per_second, 20.0);
        assert!(!metrics.recovering);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn missing_hints_back_off_across_waves_and_zero_is_not_a_free_retry() -> anyhow::Result<()>
    {
        let limiter = limiter(&crate::serve::Limits::default())?;
        let mut f = Feedback::default();
        for base in [1, 2, 4] {
            f.limited(&limiter, None, 429);
            assert!(f.remaining() >= Duration::from_secs(base));
            assert!(f.remaining() <= Duration::from_secs(base * 2));
            tokio::time::advance(f.remaining()).await;
        }
        f.committed(&limiter);
        f.limited(&limiter, Some(Duration::ZERO), 429);
        assert!((Duration::from_secs(1)..=Duration::from_secs(2)).contains(&f.remaining()));
        Ok(())
    }
}
