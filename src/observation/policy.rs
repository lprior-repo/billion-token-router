pub(crate) fn expired(at_ms: u64, now: u64) -> bool {
    now >= at_ms && now - at_ms >= 604_800_000
}

pub(crate) fn fits(used: u64, additional: u64, limit: u64) -> bool {
    used <= limit && additional <= limit - used
}

pub(crate) fn supersedes(old_at: u64, old_final: bool, new_at: u64, new_final: bool) -> bool {
    new_at > old_at || (new_at == old_at && (!old_final || new_final))
}
