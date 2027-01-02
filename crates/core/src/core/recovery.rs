use super::{Affinity, Book, Core, Effect, MAX_PENALTIES, MAX_SESSIONS, ModelKey, Sessions};
use crate::domain::{Millis, ModelId, SellerId, SessionId, Venue};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

const SESSION_HASH_CONTEXT: &str = "ai-deals-core/session-affinity/v1";
const MAX_SELLER_FAILURES: usize = MAX_PENALTIES * MAX_PENALTIES;

/// Returns the stable, domain-separated identity used for persisted sessions.
pub fn session_hash(session: &SessionId) -> String {
    let mut hasher = blake3::Hasher::new_derive_key(SESSION_HASH_CONTEXT);
    hasher.update(session.as_str().as_bytes());
    hasher.finalize().to_hex().to_string()
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoverySnapshot {
    pub sessions: Vec<SessionAffinity>,
    pub credit_pauses: Vec<CreditPause>,
    pub cooldowns: Vec<Cooldown>,
    pub seller_failures: Vec<SellerFailure>,
    pub model_failures: Vec<ModelFailure>,
}

/// Recovery protocol v1 predates books and remains unchanged for existing supervisors.
/// Only Auto affinity is persisted; Main affinity stays memory-only rather than being
/// reinterpreted as Auto after a mixed-version upgrade.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionAffinity {
    pub session_hash: String,
    pub venue: Venue,
    pub model: ModelId,
    pub seller: Option<SellerId>,
    #[serde(default)]
    pub committed_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreditPause {
    pub venue: Venue,
    pub until_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cooldown {
    pub venue: Venue,
    pub until_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SellerFailure {
    pub venue: Venue,
    pub model: ModelId,
    pub seller: SellerId,
    pub until_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelFailure {
    pub venue: Venue,
    pub model: ModelId,
    pub until_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RecoveryError {
    #[error("too many {record} records: limit is {limit}")]
    TooMany { record: &'static str, limit: usize },
    #[error("invalid session hash: expected 64 lowercase hexadecimal characters")]
    InvalidSessionHash,
    #[error("duplicate {0} record")]
    Duplicate(&'static str),
}

fn check_len(len: usize, limit: usize, record: &'static str) -> Result<(), RecoveryError> {
    (len <= limit)
        .then_some(())
        .ok_or(RecoveryError::TooMany { record, limit })
}

fn valid_session_hash(hash: &str) -> bool {
    hash.len() == 64
        && hash
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn validate_sessions(sessions: &[SessionAffinity]) -> Result<(), RecoveryError> {
    check_len(sessions.len(), MAX_SESSIONS, "session")?;
    let mut unique = BTreeSet::new();
    for session in sessions {
        if !valid_session_hash(&session.session_hash) {
            return Err(RecoveryError::InvalidSessionHash);
        }
        if !unique.insert(session.session_hash.as_str()) {
            return Err(RecoveryError::Duplicate("session"));
        }
    }
    Ok(())
}

fn validate_venues(
    len: usize,
    venues: impl IntoIterator<Item = Venue>,
    record: &'static str,
) -> Result<(), RecoveryError> {
    check_len(len, Venue::ALL.len(), record)?;
    let mut unique = BTreeSet::new();
    for venue in venues {
        if !unique.insert(venue) {
            return Err(RecoveryError::Duplicate(record));
        }
    }
    Ok(())
}

fn validate_model_failures(failures: &[ModelFailure]) -> Result<(), RecoveryError> {
    check_len(failures.len(), MAX_PENALTIES, "model failure")?;
    let mut unique = BTreeSet::new();
    for failure in failures {
        let key = (failure.venue, failure.model.clone());
        if !unique.insert(key) {
            return Err(RecoveryError::Duplicate("model failure"));
        }
    }
    Ok(())
}

fn validate_seller_failures(failures: &[SellerFailure]) -> Result<(), RecoveryError> {
    check_len(failures.len(), MAX_SELLER_FAILURES, "seller failure")?;
    let mut supplies: BTreeMap<ModelKey, BTreeSet<SellerId>> = BTreeMap::new();
    for failure in failures {
        let model = (failure.venue, failure.model.clone());
        let sellers = supplies.entry(model).or_default();
        if !sellers.contains(&failure.seller) && sellers.len() >= MAX_PENALTIES {
            return Err(RecoveryError::TooMany {
                record: "seller failure per model",
                limit: MAX_PENALTIES,
            });
        }
        if !sellers.insert(failure.seller.clone()) {
            return Err(RecoveryError::Duplicate("seller failure"));
        }
        check_len(supplies.len(), MAX_PENALTIES, "seller failure model")?;
    }
    Ok(())
}

fn validate(snapshot: &RecoverySnapshot) -> Result<(), RecoveryError> {
    validate_sessions(&snapshot.sessions)?;
    validate_venues(
        snapshot.credit_pauses.len(),
        snapshot.credit_pauses.iter().map(|r| r.venue),
        "credit pause",
    )?;
    validate_venues(
        snapshot.cooldowns.len(),
        snapshot.cooldowns.iter().map(|r| r.venue),
        "cooldown",
    )?;
    validate_seller_failures(&snapshot.seller_failures)?;
    validate_model_failures(&snapshot.model_failures)
}

fn active(now: Millis, until: Millis) -> bool {
    until > now
}

fn venue_deadlines<T>(
    now: Millis,
    deadlines: &[Millis; Venue::ALL.len()],
    mut record: impl FnMut(Venue, i64) -> T,
) -> Vec<T> {
    Venue::ALL
        .into_iter()
        .filter(|venue| active(now, deadlines[venue.index()]))
        .map(|venue| {
            let until = deadlines[venue.index()];
            record(venue, until.get())
        })
        .collect()
}

impl Core {
    pub fn recovery_snapshot(&self, now: Millis) -> RecoverySnapshot {
        let sessions = self
            .sessions
            .0
            .iter()
            .filter_map(|(hash, affinity)| {
                let (book, (venue, model), seller) = affinity.cloud.as_ref()?;
                if *book != Book::Auto {
                    return None;
                }
                Some(SessionAffinity {
                    session_hash: hash.clone(),
                    venue: *venue,
                    model: model.clone(),
                    seller: seller.clone(),
                    committed_at_ms: affinity.committed_at_ms,
                })
            })
            .collect();
        let seller_failures = self
            .cloud
            .supply
            .iter()
            .flat_map(|((venue, model), supply)| {
                supply
                    .blocked
                    .iter()
                    .filter(move |(_, until)| active(now, **until))
                    .map(move |(seller, until)| SellerFailure {
                        venue: *venue,
                        model: model.clone(),
                        seller: seller.clone(),
                        until_ms: until.get(),
                    })
            })
            .collect();
        let model_failures = self
            .cloud
            .ejected
            .iter()
            .filter(|(_, until)| active(now, **until))
            .map(|((venue, model), until)| ModelFailure {
                venue: *venue,
                model: model.clone(),
                until_ms: until.get(),
            })
            .collect();
        RecoverySnapshot {
            sessions,
            credit_pauses: venue_deadlines(now, &self.cloud.credits, |venue, until_ms| {
                CreditPause { venue, until_ms }
            }),
            cooldowns: venue_deadlines(now, &self.cloud.pacing, |venue, until_ms| Cooldown {
                venue,
                until_ms,
            }),
            seller_failures,
            model_failures,
        }
    }

    fn clear_recovery(&mut self, now: Millis) {
        self.sessions = Sessions::default();
        self.cloud.credits = [now; Venue::ALL.len()];
        self.cloud.pacing = [now; Venue::ALL.len()];
        self.cloud.ejected.clear();
        self.cloud.supply.clear();
    }

    pub fn restore_recovery(
        &mut self,
        now: Millis,
        snapshot: RecoverySnapshot,
        _out: &mut Vec<Effect>,
    ) -> Result<(), RecoveryError> {
        validate(&snapshot)?;
        let RecoverySnapshot {
            sessions,
            credit_pauses,
            cooldowns,
            seller_failures,
            model_failures,
        } = snapshot;
        self.clear_recovery(now);
        for session in sessions {
            let affinity = Affinity {
                cloud: Some((Book::Auto, (session.venue, session.model), session.seller)),
                committed_at_ms: session.committed_at_ms,
                fallback_gpu: None,
            };
            drop(self.sessions.0.insert(session.session_hash, affinity));
        }
        for pause in credit_pauses {
            if pause.until_ms > now.get() {
                self.cloud.credits[pause.venue.index()] = Millis::new(pause.until_ms);
            }
        }
        for cooldown in cooldowns {
            if cooldown.until_ms > now.get() {
                self.cloud.pacing[cooldown.venue.index()] = Millis::new(cooldown.until_ms);
            }
        }
        for failure in seller_failures {
            if failure.until_ms > now.get() {
                let model = (failure.venue, failure.model);
                let supply = self.cloud.supply.entry(model).or_default();
                let _ = supply
                    .blocked
                    .insert(failure.seller, Millis::new(failure.until_ms));
            }
        }
        for failure in model_failures {
            if failure.until_ms > now.get() {
                let model = (failure.venue, failure.model);
                let _ = self
                    .cloud
                    .ejected
                    .insert(model, Millis::new(failure.until_ms));
            }
        }
        self.alarm = self.deadlines().filter(|deadline| *deadline > now).min();
        self.ticked = now;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::Supply;

    fn model(name: &str) -> ModelId {
        name.parse().unwrap()
    }

    fn seller(name: &str) -> SellerId {
        name.parse().unwrap()
    }

    fn populated_core(now: Millis) -> Core {
        let mut core = Core::default();
        let session = "session-a".parse().unwrap();
        let hash = session_hash(&session);
        core.sessions.0.insert(
            hash,
            Affinity {
                cloud: Some((
                    Book::Auto,
                    (Venue::Surplus, model("model-a")),
                    Some(seller("seller-a")),
                )),
                committed_at_ms: 123,
                fallback_gpu: None,
            },
        );
        core.cloud.credits[Venue::Surplus.index()] = Millis::new(2_000);
        core.cloud.pacing[Venue::UnusedMarket.index()] = Millis::new(3_000);
        core.cloud
            .ejected
            .insert((Venue::Surplus, model("model-b")), Millis::new(4_000));
        let mut supply = Supply::default();
        supply
            .blocked
            .insert(seller("seller-b"), Millis::new(5_000));
        core.cloud
            .supply
            .insert((Venue::UnusedMarket, model("model-c")), supply);
        core.cloud.credits[Venue::UnusedMarket.index()] = Millis::new(900);
        assert_eq!(now.get(), 1_000);
        core
    }

    #[test]
    fn session_hash_is_domain_separated_full_lowercase_blake3() {
        let session: SessionId = "session-a".parse().unwrap();
        let hash = session_hash(&session);
        assert_eq!(hash.len(), 64);
        assert!(valid_session_hash(&hash));
        assert_eq!(hash, session_hash(&session));
        assert_ne!(
            hash,
            blake3::hash(session.as_str().as_bytes())
                .to_hex()
                .to_string()
        );
        assert_ne!(hash, session_hash(&"session-b".parse().unwrap()));
    }

    #[test]
    fn snapshot_round_trip_preserves_active_recovery_state() {
        let now = Millis::new(1_000);
        let original = populated_core(now);
        let snapshot = original.recovery_snapshot(now);
        assert_eq!(snapshot.sessions.len(), 1);
        assert_eq!(snapshot.credit_pauses.len(), 1);
        assert_eq!(snapshot.cooldowns.len(), 1);
        assert_eq!(snapshot.seller_failures.len(), 1);
        assert_eq!(snapshot.model_failures.len(), 1);

        let json = serde_json::to_string(&snapshot).unwrap();
        let decoded: RecoverySnapshot = serde_json::from_str(&json).unwrap();
        let mut restored = Core::default();
        let mut out = Vec::new();
        restored.restore_recovery(now, decoded, &mut out).unwrap();
        assert!(out.is_empty());
        assert_eq!(restored.recovery_snapshot(now), snapshot);
        assert_eq!(snapshot.sessions[0].committed_at_ms, 123);
        assert_eq!(
            restored
                .sessions
                .0
                .peek(&snapshot.sessions[0].session_hash)
                .unwrap()
                .committed_at_ms,
            123
        );
        let saved = &snapshot.sessions[0].session_hash;
        assert!(restored.sessions.0.contains_key(saved));
        assert!(
            !restored
                .sessions
                .0
                .contains_key(&session_hash(&saved.parse().unwrap()))
        );
    }

    #[test]
    fn legacy_session_affinity_defaults_committed_at_ms() {
        let session = SessionAffinity {
            session_hash: "ab".repeat(32),
            venue: Venue::Surplus,
            model: model("model-a"),
            seller: None,
            committed_at_ms: 123,
        };
        let mut json = serde_json::to_value(session).unwrap();
        json.as_object_mut().unwrap().remove("committed_at_ms");
        let decoded: SessionAffinity = serde_json::from_value(json).unwrap();
        assert_eq!(decoded.committed_at_ms, 0);

        let mut core = Core::default();
        core.restore_recovery(
            Millis::new(0),
            RecoverySnapshot {
                sessions: vec![decoded],
                ..RecoverySnapshot::default()
            },
            &mut Vec::new(),
        )
        .unwrap();
        let affinity = core.sessions.0.peek(&"ab".repeat(32)).unwrap();
        assert_eq!(
            affinity.cloud.as_ref().map(|(book, ..)| *book),
            Some(Book::Auto)
        );
    }

    #[test]
    fn main_affinity_is_not_persisted_as_auto() {
        let now = Millis::new(1_000);
        let mut core = Core::default();
        let main_hash = session_hash(&"main-session".parse().unwrap());
        let auto_hash = session_hash(&"auto-session".parse().unwrap());
        for (hash, book) in [
            (main_hash.clone(), Book::Main),
            (auto_hash.clone(), Book::Auto),
        ] {
            core.sessions.0.insert(
                hash,
                Affinity {
                    cloud: Some((book, (Venue::Surplus, model("model-a")), None)),
                    committed_at_ms: 123,
                    fallback_gpu: None,
                },
            );
        }

        let snapshot = core.recovery_snapshot(now);
        assert_eq!(snapshot.sessions.len(), 1);
        assert_eq!(snapshot.sessions[0].session_hash, auto_hash);
        let json = serde_json::to_value(&snapshot.sessions[0]).unwrap();
        assert_eq!(
            json.as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect::<BTreeSet<_>>(),
            [
                "committed_at_ms",
                "model",
                "seller",
                "session_hash",
                "venue"
            ]
            .into_iter()
            .collect::<BTreeSet<_>>()
        );

        let mut restored = Core::default();
        restored
            .restore_recovery(now, snapshot, &mut Vec::new())
            .unwrap();
        assert!(restored.sessions.0.peek(&main_hash).is_none());
        assert_eq!(
            restored
                .sessions
                .0
                .peek(&auto_hash)
                .unwrap()
                .cloud
                .as_ref()
                .map(|(book, ..)| *book),
            Some(Book::Auto)
        );
    }

    #[test]
    fn restore_before_books_uses_absolute_deadlines_and_drops_expired_ones() {
        let now = Millis::new(10_000);
        let snapshot = RecoverySnapshot {
            credit_pauses: vec![
                CreditPause {
                    venue: Venue::Surplus,
                    until_ms: 5_000,
                },
                CreditPause {
                    venue: Venue::UnusedMarket,
                    until_ms: 15_000,
                },
            ],
            ..RecoverySnapshot::default()
        };
        let mut core = Core::default();
        core.restore_recovery(now, snapshot, &mut Vec::new())
            .unwrap();
        let restored = core.recovery_snapshot(now);
        assert_eq!(restored.credit_pauses.len(), 1);
        assert_eq!(restored.credit_pauses[0].until_ms, 15_000);
        assert_eq!(core.cloud.credits[Venue::Surplus.index()], now);
    }

    #[test]
    fn invalid_snapshot_is_rejected_without_mutating_core() {
        let now = Millis::new(1_000);
        let mut core = populated_core(now);
        let before = core.recovery_snapshot(now);
        let invalid = RecoverySnapshot {
            sessions: vec![SessionAffinity {
                session_hash: "not-a-digest".into(),
                venue: Venue::Surplus,
                model: model("model-a"),
                seller: None,
                committed_at_ms: 0,
            }],
            ..RecoverySnapshot::default()
        };
        assert_eq!(
            core.restore_recovery(now, invalid, &mut Vec::new()),
            Err(RecoveryError::InvalidSessionHash)
        );
        assert_eq!(core.recovery_snapshot(now), before);
    }

    #[test]
    fn snapshot_rejects_duplicates_and_excess_venue_deadlines() {
        let duplicate = RecoverySnapshot {
            cooldowns: vec![
                Cooldown {
                    venue: Venue::Surplus,
                    until_ms: 2_000,
                },
                Cooldown {
                    venue: Venue::Surplus,
                    until_ms: 3_000,
                },
            ],
            ..RecoverySnapshot::default()
        };
        assert_eq!(
            validate(&duplicate),
            Err(RecoveryError::Duplicate("cooldown"))
        );
        let excessive = RecoverySnapshot {
            credit_pauses: Venue::ALL
                .into_iter()
                .cycle()
                .take(3)
                .map(|venue| CreditPause {
                    venue,
                    until_ms: 2_000,
                })
                .collect(),
            ..RecoverySnapshot::default()
        };
        assert_eq!(
            validate(&excessive),
            Err(RecoveryError::TooMany {
                record: "credit pause",
                limit: Venue::ALL.len(),
            })
        );
    }
}
