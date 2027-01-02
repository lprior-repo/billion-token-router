use super::*;
use serde::Deserialize;

pub const REASONS: [&str; 16] = [
    "venue_pacing",
    "cooldown",
    "supply_probe",
    "price_or_discount",
    "quality",
    "model_pin",
    "gpu_pin",
    "venue_restricted",
    "credits",
    "no_sellers",
    "local_capacity",
    "cloud_capacity",
    "pending_grant",
    "retry",
    "dispatch_ready",
    "wait_expired",
];

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Pressure {
    pub reasons: BTreeMap<String, usize>,
    pub pending_grants: usize,
    pub p50_ms: u64,
    pub p95_ms: u64,
    pub p99_ms: u64,
    pub oldest_ms: u64,
    pub oldest_ready_ms: u64,
    pub eligible_idle_slots: usize,
}

impl Core {
    fn no_route(&self, now: Millis, req: &Request) -> &'static str {
        if matches!(req.lane, Lane::Pinned(_)) {
            return "gpu_pin";
        }
        if req.lane == Lane::Local {
            return "local_capacity";
        }
        if !Self::cloud_allowed(req) {
            return "retry";
        }
        let mut reason = "no_sellers";
        for &book in Book::for_lane(req.lane) {
            let Some(beat) = self.cloud.heartbeat(book) else {
                continue;
            };
            if req.only.is_none() && reason == "no_sellers" {
                if beat.price_filtered & !req.blocked_venues != 0 {
                    reason = "price_or_discount";
                } else if beat.quality_filtered & !req.blocked_venues != 0 {
                    reason = "quality";
                }
            }
            for m in beat.candidates(now) {
                if req.only.as_ref().is_some_and(|only| only != &m.model) {
                    if reason == "no_sellers" {
                        reason = "model_pin";
                    }
                    continue;
                }
                if req.blocked_venues & m.venue.bit() != 0 {
                    reason = "venue_restricted";
                    continue;
                }
                if req.independent_credits & m.venue.bit() == 0
                    && self.cloud.credits[m.venue.index()] > now
                {
                    reason = "credits";
                    continue;
                }
                let model = key(m);
                if self.cloud.ejected.get(&model).is_some_and(|end| *end > now) {
                    reason = "cooldown";
                    continue;
                }
                if self
                    .cloud
                    .supply
                    .get(&model)
                    .is_some_and(|s| s.for_book(book).is_none())
                {
                    reason = "no_sellers";
                    continue;
                }
                let tried = (book, model);
                if req.models.contains(&tried)
                    && !(req.retry_after.is_some() && req.models.last() == Some(&tried))
                {
                    reason = "retry";
                    continue;
                }
                if self.cloud.pacing[m.venue.index()] > now {
                    return "cooldown";
                }
            }
        }
        reason
    }

    fn wait_reason(&self, now: Millis, req: &Request, ready: u8, probing: u8) -> &'static str {
        let allowed = |mask: u8| self.cloud.choice(now, req, &self.sessions, !mask).is_some();
        if !allowed(u8::MAX) {
            return self.no_route(now, req);
        }
        if self.cloud_busy >= self.cloud_cap() {
            return "cloud_capacity";
        }
        if !allowed(!probing) {
            return "supply_probe";
        }
        if !allowed(!probing & ready) {
            return "venue_pacing";
        }
        if !allowed(!probing & ready & !self.pending_mask()) {
            return "pending_grant";
        }
        "dispatch_ready"
    }

    pub fn pressure(&self, now: Millis, ready: u8) -> Pressure {
        let mut result = Pressure {
            pending_grants: self.pending_count(),
            ..Pressure::default()
        };
        let mut ages = Vec::with_capacity(self.waiting.len());
        let probing = self.probing(now);
        let mut common = BTreeMap::new();
        for id in self.waiting.iter() {
            let Some(req) = self.requests.get(id) else {
                continue;
            };
            let Phase::Waiting {
                since,
                ready: retry_ready,
            } = req.phase
            else {
                continue;
            };
            let age = now.since(since).max(0) as u64;
            ages.push(age);
            let reason = if age >= WAIT_LIMIT_MS as u64 {
                "wait_expired"
            } else if !retry_ready {
                "retry"
            } else if req.only.is_none()
                && req.models.is_empty()
                && req.throttles == [0; Venue::ALL.len()]
                && matches!(req.lane, Lane::Auto | Lane::Main | Lane::Economy)
            {
                let key = (
                    req.lane == Lane::Main,
                    req.blocked_venues,
                    req.independent_credits,
                );
                *common
                    .entry(key)
                    .or_insert_with(|| self.wait_reason(now, req, ready, probing))
            } else {
                self.wait_reason(now, req, ready, probing)
            };
            if let Some(count) = result.reasons.get_mut(reason) {
                *count += 1;
            } else {
                result.reasons.insert(reason.to_owned(), 1);
            }
            if reason == "dispatch_ready" {
                result.oldest_ready_ms = result.oldest_ready_ms.max(age);
            }
        }
        ages.sort_unstable();
        let percentile = |p: usize| {
            ages.get((ages.len() * p).div_ceil(100).saturating_sub(1))
                .copied()
                .unwrap_or_default()
        };
        result.p50_ms = percentile(50);
        result.p95_ms = percentile(95);
        result.p99_ms = percentile(99);
        result.oldest_ms = percentile(100);
        if let Some(&waiting) = result.reasons.get("dispatch_ready") {
            let available = ready & !self.pending_mask() & !probing;
            let grants = Venue::ALL
                .into_iter()
                .filter(|&v| available & v.bit() != 0 && self.venue_backlogged(now, v))
                .count();
            result.eligible_idle_slots = self
                .cloud_cap()
                .saturating_sub(self.cloud_busy)
                .min(waiting)
                .min(grants);
        }
        result
    }
}
