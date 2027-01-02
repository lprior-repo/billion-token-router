use crate::policy::{expired, fits, supersedes};

const RETENTION_MS: u64 = 604_800_000;
const TRANSITIONS: usize = 4;

#[kani::proof]
fn expiry_covers_the_full_u64_domain() {
    let at_ms: u64 = kani::any();
    let now: u64 = kani::any();
    let actual = expired(at_ms, now);
    let expected = now
        .checked_sub(at_ms)
        .is_some_and(|age| age >= RETENTION_MS);
    assert_eq!(actual, expected);
    kani::cover!(
        at_ms == 0 && now == RETENTION_MS && actual,
        "exact expiry boundary"
    );
    kani::cover!(
        at_ms == 0 && now == RETENTION_MS - 1 && !actual,
        "immediately before expiry"
    );
    kani::cover!(at_ms > now && !actual, "future timestamp");
    kani::cover!(
        at_ms == 1 && now == u64::MAX && actual,
        "maximum subtraction range"
    );
}

#[kani::proof]
fn budget_fits_the_full_u64_domain_without_overflow() {
    let used: u64 = kani::any();
    let additional: u64 = kani::any();
    let limit: u64 = kani::any();
    let actual = fits(used, additional, limit);
    let expected = used
        .checked_add(additional)
        .is_some_and(|total| total <= limit);
    assert_eq!(actual, expected);
    if actual {
        assert!(used <= limit && additional <= limit - used);
    }
    kani::cover!(
        used == u64::MAX && additional == 0 && limit == u64::MAX && actual,
        "full budget exactly used"
    );
    kani::cover!(
        used == u64::MAX && additional == 1 && limit == u64::MAX && !actual,
        "addition would overflow"
    );
    kani::cover!(
        used == 0 && additional == u64::MAX && limit == u64::MAX && actual,
        "maximum additional amount"
    );
    kani::cover!(used > limit && !actual, "usage above limit");
}

#[kani::proof]
fn supersedes_rejects_stale_writes_and_preserves_terminal_state() {
    let old_at: u64 = kani::any();
    let old_final: bool = kani::any();
    let new_at: u64 = kani::any();
    let new_final: bool = kani::any();
    let actual = supersedes(old_at, old_final, new_at, new_final);
    if new_at < old_at {
        assert!(!actual);
    }
    if new_at == old_at && old_final && !new_final {
        assert!(!actual);
    }
    if new_at > old_at || (new_at == old_at && (!old_final || new_final)) {
        assert!(actual);
    }
    kani::cover!(new_at > old_at && actual, "newer write accepted");
    kani::cover!(new_at < old_at && !actual, "older write rejected");
    kani::cover!(
        new_at == old_at && old_final && !new_final && !actual,
        "equal-time write cannot clear terminal state"
    );
    kani::cover!(
        new_at == old_at && old_final && new_final && actual,
        "equal-time terminal write accepted"
    );
}

#[kani::proof]
#[kani::unwind(6)]
fn supersedes_preserves_invariants_over_four_transitions() {
    let (mut at, mut final_state): (u64, bool) = kani::any();
    let writes: [(u64, bool); TRANSITIONS] = kani::any();
    let mut accepted_newer = 0u8;
    let mut rejected_older = 0u8;
    let mut rejected_terminal_clear = 0u8;
    for &(new_at, new_final) in &writes {
        let old_at = at;
        let old_final = final_state;
        let accepted = supersedes(old_at, old_final, new_at, new_final);
        let older = new_at < old_at;
        let terminal_clear = new_at == old_at && old_final && !new_final;
        if older || terminal_clear {
            assert!(!accepted);
        }
        if accepted {
            at = new_at;
            final_state = new_final;
            if new_at > old_at {
                accepted_newer += 1;
            }
        }
        if older {
            rejected_older += 1;
        }
        if terminal_clear {
            rejected_terminal_clear += 1;
        }
        assert!(at >= old_at);
        if older || terminal_clear {
            assert!(at == old_at && final_state == old_final);
        }
        if old_final && new_at <= old_at {
            assert!(final_state);
        }
    }
    assert!(accepted_newer <= TRANSITIONS as u8);
    assert!(rejected_older <= TRANSITIONS as u8);
    assert!(rejected_terminal_clear <= TRANSITIONS as u8);
    kani::cover!(accepted_newer == TRANSITIONS as u8, "four newer writes");
    kani::cover!(rejected_older == TRANSITIONS as u8, "four older writes");
    kani::cover!(
        rejected_terminal_clear == TRANSITIONS as u8 && final_state,
        "four stale attempts to clear terminal state"
    );
    kani::cover!(
        accepted_newer > 0 && rejected_older > 0 && rejected_terminal_clear > 0,
        "mixed transitions"
    );
}
