# Target

Implement the independently reviewed sweep-cursor optimization for `Core::wake` in
crates/core/src/core.rs (around lines 832-861) and crates/core/src/core/queue.rs.

# Motivation

`wake` currently calls `Queue::select` once per grant; each call restarts from the first
root and re-evaluates eligibility for waiters already judged ineligible during the same
wake. On a backlog behind an ineligible head this is O(waiters * grants). Independent
adversarial review concluded a wake-local sweep cursor is safe: eligibility is monotone
within a single wake, but must never persist across wakes, must re-evaluate lazily per
candidate, and must be (id, slot-index) based.

# Required design (from the fairness review)

1. Sweep-local state: one `dead_roots: usize` counter starting at 0 per wake.
2. Queue state: a sweep `epoch` counter on `Queue`; per `Bucket`, `swept: u64` (epoch) and
   `resume: usize` (slot index of the next node to consider, `END` means exhausted).
3. Increment the epoch once at the start of each `wake`.
4. Selection: skip the first `dead_roots` roots; in each bucket start at `resume` when
   `swept == epoch`, else at `bucket.first`. A fully skipped root increments `dead_roots`.
5. Grant: before unlinking, record the granted node's `next` as `resume`, set `swept` to
   the current epoch, then perform the existing rotate-and-unlink grant unchanged.
6. `grant_cloud` / `start_cloud` / `can_grant_cloud` keep using a fresh `select` with no
   cursor; the next `wake` bumps the epoch and ignores stale `resume`.

Do NOT cache the chosen `Attempt`, do not rotate skipped roots, do not persist the cursor
beyond one wake. The final queue order must be identical to today's.

# Guardrails (non-negotiable)

- No unsafe code; crates/core forbids unsafe and clippy disallowed APIs deny.
- Do not change `grant`, `push`, `cancel`, `expire`, `select` semantics for other callers.
- Do not alter fairness, root rotation, throttling, WAIT_LIMIT, MAX_WAITING, or cloud
  pacing behavior. `Core::check()` must keep passing everywhere it already runs.
- Keep functions small; follow Holzmann-style structure used in the crate.

# Required tests

Add the differential test from the review: enumerate small queues (up to 3 roots, 3 jobs
each, monotone capacity classes) and compare grant sequence and final `iter()` order of
the sweep versus a reference select+grant loop. Include empty-after-grant buckets and a
granted root that is already last. Also cover: blocked prefix with later eligible jobs,
cloud cap filling mid-sweep, no memory across consecutive wakes, gated mode not spilling
Auto to local, ineligible phases skipped in place. Existing tests in
crates/core/src/core.rs (for example ten_thousand_workers_share_fifteen_root_turns,
shared_throttle_preserves_root_turns_and_skips_cancellations,
grant_rechecks_current_quote_and_preserves_the_next_root_turn) must pass unchanged.

# Acceptance

- cargo fmt --all --check
- cargo clippy --locked --workspace --all-targets -- -D warnings
- cargo test --locked --release -p ai-deals-core
- No benchmark code is added by you; the coordinator measures separately.
