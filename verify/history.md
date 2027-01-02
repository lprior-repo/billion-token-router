# Diagnostic history verification

Run `verify/check.sh history` from the repository root for the history-specific Flux, Verus, TLC and Kani checks. `make verify-formal` also runs the older scrubber and queue checks. The executable simulations are separate: `make dst`, `make scrub-dst`, and `make history-dst`. All are local, with no inference requests.

## State model

From `verify/tla` run `tlc -workers 2 -noGenerateSpecTE -lncheck final -metadir ../out/tlc-history -config History.cfg History.tla`. `History.cfg` checks one dispatch per admission, two queued observations, three abstract ticks to expiry, one optional worker handoff at tick two, one optional clock rollback, and a nondeterministic number of delayed stale snapshots, writes and losses. `TypeOK`, `NoRegression`, `NoReplay` and `EventuallyClean` passed: 49,270 generated, 11,317 distinct, depth 22, no states left on queue, deadlock checking enabled. `Prune` allows idle steps at expiry. Eventual cleanup assumes weak fairness for clock advancement and prune, not fairness for writes or an always-available disk. There is no guaranteed delivery property.

Two negative controls use the same command with an alternate config: change only `GuardFinal` to `FALSE` and `NoRegression` fails; change only `GuardReplay` to `FALSE` and `NoReplay` fails. Both returned 12; local traces `verify/out/GuardFinal.log` and `verify/out/GuardReplay.log` respectively. These exercise the model, not mutations of the Rust binary.

| Action | Runtime correspondence | Boundary |
|---|---|---|
| Dispatch, Headers, Finish | `serve::execute`, `telemetry::chat`, `trace::Traces::{response,stream_end}` | Only the committed stream; no scheduler, precommit retries, or seller execution |
| Push, Loss | `observation::transport::Client::submit`, `flush` | One logical FIFO with nondeterministic loss, not actual IPC interleavings |
| Delayed, Write | `Traces::submit`, `Store::prepare_trace`, same-batch coalescing, `policy::supersedes` | Adversarial extra pending snapshot for the same admission; reused PID and request ID with distinct admission times, not simultaneous timestamp collisions or conflicting terminal results |
| Swap | Supervisor changes serving worker without replacing the observation owner | Abstract handoff only, not lifecycle or readiness verification |
| Tick, Back, Prune | `policy::expired`, `Store::prune` | Persisted prune watermark and a single row, not compaction or secure deletion |

## Source checks

`src/observation/policy.rs` is included by path for [Kani](history-kani.md) and used to generate annotated source for [Flux](flux/README.md) and Verus. Verus commands from the root:

```sh
mkdir -p verify/out
rustc --edition 2024 verify/verus/history.rs -o verify/out/history-gen
verify/out/history-gen
(cd verify/out && verus --no-cheating history.rs)
```

Six verified, zero errors: three executable functions and three mathematical lemmas. The generator reverses its contract insertions and compares the result byte for byte against production. The obligations cover the precise seven-day boundary, guarded subtraction and exact read-budget fit, and rejection of older timestamps or same-time terminal-to-pending regressions. They do not establish that every caller passes the correct arguments, prove the clock or queue, or verify the storage engine.

## Executable bridge

`src/observation/store/dst.rs` compares real Fjall operations against an independent ordered map and sample list after every step. The default eight seeds each run 96 steps, including batches, duplicate keys, delayed snapshots, clock jumps, prune, reverse queries and reopen. `DST_SEEDS=N make history-dst` runs seeds 0 through N−1. The workload is deterministic; filesystem scheduling and compaction are not. Simulation reopen is a clean close. A separate test `committed_batch_survives_exit_without_destructors` exits a child process immediately after a successful `SyncAll` batch, then checks the trace, index, sample and accounting after recovery. This is not a mid-commit crash or power failure. Unit tests separately exercise query and size caps, expiry during idle periods, transport loss and replacement of a router with an empty memory cache. The venue integration suite exercises committed stream errors and precommit failover. Core and scrub simulations test their respective state machines, not the complete service.

## Cursor and admission checks

`Pages.cfg` explores a fixed set of traces or metrics with three times and two tie keys per time, count, scan and byte caps of three, and exclusive composite cursors. `TimestampOnly = TRUE` violates `NoOmissionAtRest`. This is not a snapshot-isolation claim for concurrent writers.

`Admission.cfg` samples header and estimate selection, reply limits, refusal, a fresh compacted submission, committed usage and replay. Disabling `GuardNoReplay` or `GuardCompactFresh` violates `NoBilledReplay` or `CompactedFreshOnly`, respectively. Fresh compaction is a client assumption, not router-side truncation. `verify/src/lib.rs` includes the shipped admission arithmetic for Kani over two arbitrary `u32` inputs. `verify/verus/admission.rs` inserts contracts into those production functions. Neither checks the accuracy of the token estimator. Flux checks the three history policy functions, not admission or pacing.
