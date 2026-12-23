use crate::domain::Millis;

#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct Pacing {
    cooldown_until: Millis,
    next_start: Millis,
    responses_429: u64,
    cooldowns: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Signal {
    Start {
        spacing_ms: u64,
    },
    Limited {
        status: u16,
        retry_ms: Option<u64>,
        backoff_ms: u64,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision {
    Send,
    Requeue,
    SlowDown,
    Unchanged,
}

pub(super) const MAX_PAUSE_MS: u64 = 120_000;

fn after(at: Millis, delay: u64) -> Millis {
    at.after(delay.min(i64::MAX as u64) as i64)
}

impl Pacing {
    pub fn cooldown_ms(self, at: Millis) -> u64 {
        self.cooldown_until.since(at).max(0) as u64
    }

    pub fn wait_ms(self, at: Millis) -> u64 {
        self.next_start.max(self.cooldown_until).since(at).max(0) as u64
    }

    pub fn counts(self) -> (u64, u64) {
        (self.responses_429, self.cooldowns)
    }

    #[must_use]
    pub fn transition(self, at: Millis, signal: Signal) -> (Self, Decision) {
        match signal {
            Signal::Start { .. } if self.wait_ms(at) > 0 => (self, Decision::Requeue),
            Signal::Start { spacing_ms } => (
                Self {
                    next_start: after(at, spacing_ms),
                    ..self
                },
                Decision::Send,
            ),
            Signal::Limited {
                status,
                retry_ms,
                backoff_ms,
            } => {
                let responses_429 = match status {
                    429 => self.responses_429.saturating_add(1),
                    503 if retry_ms.is_some() => self.responses_429,
                    _ => return (self, Decision::Unchanged),
                };
                let limit = after(at, MAX_PAUSE_MS);
                let floor = retry_ms.map_or(at, |ms| after(at, ms).min(limit));
                if at < self.cooldown_until {
                    return (
                        Self {
                            cooldown_until: self.cooldown_until.max(floor),
                            responses_429,
                            ..self
                        },
                        Decision::Unchanged,
                    );
                }
                (
                    Self {
                        cooldown_until: after(floor, backoff_ms).min(limit),
                        cooldowns: self.cooldowns.saturating_add(1),
                        responses_429,
                        ..self
                    },
                    Decision::SlowDown,
                )
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stale_grants_do_not_catch_up_after_a_clustered_limit() {
        let start = Signal::Start { spacing_ms: 50 };
        let limit = |status, retry_ms| Signal::Limited {
            status,
            retry_ms,
            backoff_ms: 1000,
        };
        let at = Millis::new;
        let (p, action) = Pacing::default().transition(at(0), start);
        assert_eq!(action, Decision::Send);
        for ignored in [limit(401, Some(u64::MAX)), limit(503, None)] {
            assert_eq!(p.transition(at(50), ignored), (p, Decision::Unchanged));
        }
        let (paused, action) = p.transition(at(50), limit(429, Some(2000)));
        assert_eq!(action, Decision::SlowDown);
        assert_eq!(paused.wait_ms(at(50)), 3000);
        assert_eq!(
            paused.transition(at(50), start),
            (paused, Decision::Requeue)
        );
        let (cluster, action) = paused.transition(at(100), limit(429, Some(0)));
        assert_eq!(action, Decision::Unchanged);
        assert_eq!(cluster.cooldown_ms(at(100)), 2950);
        let (extended, action) = cluster.transition(at(150), limit(503, Some(4000)));
        assert_eq!(action, Decision::Unchanged);
        assert_eq!(extended.counts(), (2, 1));
        assert_eq!(extended.transition(at(4149), start).1, Decision::Requeue);
        let (resumed, action) = extended.transition(at(4150), start);
        assert_eq!(action, Decision::Send);
        assert_eq!(resumed.transition(at(4199), start).1, Decision::Requeue);
        assert_eq!(resumed.transition(at(4200), start).1, Decision::Send);
        let (max, _) = resumed.transition(at(4200), limit(429, Some(u64::MAX)));
        assert_eq!(max.wait_ms(at(4200)), 120_000);
        assert_eq!(max.transition(at(124_200), start).1, Decision::Send);
    }
}
