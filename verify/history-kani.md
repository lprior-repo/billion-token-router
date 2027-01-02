# Kani evidence: observation policy history

Scope: `src/observation/policy.rs`, included by path from `verify/src/lib.rs` (`#[path = "../../src/observation/policy.rs"] mod policy;`). No copy of production code. Production unchanged.

Harnesses: `verify/src/history.rs` (new, `#[cfg(kani)]`).

## Environment

- Kani Rust Verifier 0.68.0, CBMC 6.11.0
- rustc 1.101.0 (4fe83d837 2026-12-22); Kani's toolchain nightly-2026-08-21
- Package: `span-proofs` (`verify/`), default features, `-j 1`
- Resource cap: `systemd-run --user --scope --collect -q -p MemoryHigh=20G -p MemoryMax=24G -p MemorySwapMax=0`
- `-Z stubbing` required: existing `src/proofs.rs` uses `#[kani::stub]`, and without the flag the whole crate fails to compile (pre-existing, not introduced here).
- Default CBMC solver, no extra CBMC arguments and no disabled-check flags. Kani emitted crate-wide warnings for unsupported `caller_location (1)` and `foreign function (1)`; no targeted run reported a reachable unsupported construct or failure.

## Commands

All commands ran from `verify/`; every targeted command used this prefix:

```
systemd-run --user --scope --collect -q -p MemoryHigh=20G -p MemoryMax=24G -p MemorySwapMax=0
```

```
cargo kani list -Z stubbing --format json
mv kani-list.json out/kani-list.json
cargo kani list --format json
systemd-run --user --scope --collect -q -p MemoryHigh=20G -p MemoryMax=24G -p MemorySwapMax=0 cargo kani -Z stubbing -j 1 --output-format regular --harness history::expiry_covers_the_full_u64_domain --exact
systemd-run --user --scope --collect -q -p MemoryHigh=20G -p MemoryMax=24G -p MemorySwapMax=0 cargo kani -Z stubbing -j 1 --output-format regular --harness history::budget_fits_the_full_u64_domain_without_overflow --exact
systemd-run --user --scope --collect -q -p MemoryHigh=20G -p MemoryMax=24G -p MemorySwapMax=0 cargo kani -Z stubbing -j 1 --output-format regular --harness history::supersedes_rejects_stale_writes_and_preserves_terminal_state --exact
systemd-run --user --scope --collect -q -p MemoryHigh=20G -p MemoryMax=24G -p MemorySwapMax=0 cargo kani -Z stubbing -j 1 --output-format regular --harness history::supersedes_preserves_invariants_over_four_transitions --exact
```

Inventory and all four targeted commands exited 0. Plain `cargo kani list --format json` exited 1 because existing `proofs.rs` stubs require `-Z stubbing`. Logs: `verify/out/kani-<harness>.log`.

## Inventory

`cargo kani -Z stubbing list`: 15 standard harnesses, 0 contract harnesses. Four in `src/history.rs`:

| Harness | Claim | Input domain | Unwind | Result |
|---|---|---|---|---|
| `history::expiry_covers_the_full_u64_domain` | `expired(at,now)` equals `now - at >= 604_800_000` with no underflow (`now < at` → false) | all `u64` pairs | none (no loops) | SUCCESSFUL, 5 checks, 0 failed, 4/4 covers |
| `history::budget_fits_the_full_u64_domain_without_overflow` | `fits(used,add,limit)` equals `used + add` not overflowing and `<= limit`; the `limit - used` subtraction is safe when true | all `u64` triples | none | SUCCESSFUL, 12 checks, 0 failed, 4/4 covers |
| `history::supersedes_rejects_stale_writes_and_preserves_terminal_state` | Older time rejected; equal time cannot clear a terminal flag; newer or equal-terminal-preserving writes accepted | all `u64`/`bool` quadruples | none | SUCCESSFUL, 3 checks, 0 failed, 4/4 covers |
| `history::supersedes_preserves_invariants_over_four_transitions` | Over 4 symbolic consecutive writes: time never decreases; rejected writes leave `(at, final)` unchanged; once final, a write with `new_at <= old_at` keeps final | `(u64,bool)` initial state and `[(u64,bool); 4]` writes, all values | `#[kani::unwind(6)]` (loop runs 4 iterations) | SUCCESSFUL, 271 checks, 0 failed, 6 unreachable, 4/4 covers |

Unwind: the four-transition loop is bounded at exactly `TRANSITIONS = 4` iterations. The unwind-6 output shows iteration 1–4 and the array `any` unwinding only; no unwinding assertion failure was reported.

## Assumptions, stubs, contracts

- No `kani::assume`, no `any_where`, no stubs, no contracts, no `-Z function-contracts` in the new harnesses.
- Expected values in the harnesses are restated from the spec (`checked_sub`/`checked_add`), not copied production code; the production functions are called directly.
- `#[allow(dead_code)]` on the `policy` module mirrors `span`; the functions are only used under `cfg(kani)`.

## Non-vacuity (`kani::cover!`)

All 4/4 cover properties satisfied in each harness:

- expiry: exact boundary expired; one ms before not expired; future timestamp not expired; `at=1, now=u64::MAX` expired.
- budget: full-range exact fit at `u64::MAX`; `+1` overflow rejected; maximum additional amount accepted; usage above limit rejected.
- supersedes (single): newer accepted; older rejected; equal-time terminal clear rejected; equal-time terminal write accepted.
- four transitions: four newer writes; four older writes; four stale terminal-clear attempts while final; mixed accepted/rejected.

## Checks not claimed

- Bounded to the harness domain: full `u64` for single-step functions; exactly 4 sequential writes for the trace harness. No unbounded-trace claim.
- Does not cover production call sites (`store.rs`, `observation.rs`), storage, or concurrency.
- `fits` overflow safety is proven for the function as written; it is not a claim about callers.

## Verification of the crate

- `cargo test --locked` in `verify/`: exit 0, 1 test passed.
- `rustfmt --edition 2024 --check src/history.rs`: clean.
- `rustfmt --edition 2024 --check --config skip_children=true src/lib.rs`: clean. Checking `lib.rs` without `skip_children` also reports a pre-existing formatting diff in `proofs.rs`; left untouched.

## Blockers / residual

- The existing `src/proofs.rs` harnesses use stubs. `verify/check.sh` passes `-Z stubbing` explicitly. The evidence reported above is for the four targeted `history::` harnesses only.
