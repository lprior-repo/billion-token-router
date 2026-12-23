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
use serde::Serialize;
use std::fmt::Write as _;
use std::time::Duration;
use tokio::{sync::Notify, time::Instant};

pub(super) struct Feedback {
    epoch: Instant,
    policy: Pacing,
    starts_per_second: f64,
    rate: f64,
    successes: u8,
    burst: f64,
    tokens: f64,
    refilled: Instant,
    backoff: Option<ExponentialBackoff>,
}

impl Feedback {
    pub(super) fn new(limits: &super::Limits) -> Self {
        let epoch = Instant::now();
        let burst = f64::from(limits.pacing_burst);
        Self {
            epoch,
            policy: Pacing::default(),
            starts_per_second: limits.starts_per_second,
            rate: limits.starts_per_second,
            successes: 0,
            burst,
            tokens: burst,
            refilled: epoch,
            backoff: None,
        }
    }

    fn refill(&mut self) {
        let now = Instant::now();
        self.tokens =
            (self.tokens + (now - self.refilled).as_secs_f64() * self.rate).min(self.burst);
        self.refilled = now;
    }

    fn reserve(&mut self) -> Duration {
        self.refill();
        self.tokens -= 1.0;
        Duration::from_secs_f64((-self.tokens / self.rate).max(0.0))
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

    pub(super) fn limited(&mut self, hint: Option<Duration>, status: u16) {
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
            self.refill();
            self.rate = (self.rate / 2.0).max(self.starts_per_second / 10.0);
            self.successes = 0;
        }
    }

    pub(super) fn committed(&mut self) {
        if !self.remaining().is_zero() {
            return;
        }
        self.backoff = None;
        if self.rate < self.starts_per_second {
            self.successes += 1;
            if self.successes == 10 {
                self.refill();
                self.rate = (self.rate + self.starts_per_second / 10.0).min(self.starts_per_second);
                self.successes = 0;
            }
        }
    }

    pub(super) fn metrics(&self) -> Metrics {
        let rate = self.rate;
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
            let spacing_ms = spacing(l.feedback.rate);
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
                l.feedback.limited(hint, status.as_u16());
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
            rate_limit: l.feedback.metrics(),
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
            let delay = hub.with(|l| l.feedback.reserve());
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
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
        let mut f = Feedback::new(&crate::serve::Limits::default());
        f.limited(Some(Duration::from_secs(2)), 429);
        assert!(f.remaining() >= Duration::from_secs(2));
        for _ in 0..199 {
            f.limited(None, 429);
            f.committed();
        }
        f.limited(Some(Duration::from_secs(12)), 503);
        let metrics = f.metrics();
        assert_eq!(metrics.responses_429, 200);
        assert_eq!(metrics.cooldowns, 1);
        assert_eq!(metrics.starts_per_second, 10.0);
        assert_eq!(metrics.cooldown_ms, 12_000);
        tokio::time::advance(f.remaining()).await;
        assert!(f.metrics().recovering);
        for _ in 0..50 {
            f.committed();
        }
        let metrics = f.metrics();
        assert_eq!(metrics.starts_per_second, 20.0);
        assert!(!metrics.recovering);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn missing_hints_back_off_across_waves_and_zero_is_not_a_free_retry() -> anyhow::Result<()>
    {
        let mut f = Feedback::new(&crate::serve::Limits::default());
        for base in [1, 2, 4] {
            f.limited(None, 429);
            assert!(f.remaining() >= Duration::from_secs(base));
            assert!(f.remaining() <= Duration::from_secs(base * 2));
            tokio::time::advance(f.remaining()).await;
        }
        f.committed();
        f.limited(Some(Duration::ZERO), 429);
        assert!((Duration::from_secs(1)..=Duration::from_secs(2)).contains(&f.remaining()));
        Ok(())
    }
}
