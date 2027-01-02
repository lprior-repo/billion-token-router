# Observation policy Flux verification

This isolated workspace checks the exact function bodies in `src/observation/policy.rs`. `build.rs` reads that file, requires each expected function signature to occur exactly once, inserts a Flux signature immediately before it, and writes the result to `OUT_DIR/policy.rs`. `src/lib.rs` includes that generated file. There is no separately maintained model and there are no external package dependencies.

## Run

Working directory: `verify/flux`

```sh
cargo flux check --offline
```

Observed result: exit status 0. The library summary was:

```text
summary. 3 functions processed: 3 checked; 0 trusted; 0 ignored. 6 constraints solved.
Finished `flux` profile [unoptimized] target(s)
```

Flux also processed the build script separately, reported by the preceding one-function summary.

## Contracts checked

- `expired` returns true exactly when `now >= at_ms && now - at_ms >= 604_800_000`. This covers the seven-day TTL, the exact boundary, and future timestamps.
- `fits` returns true exactly when `used <= limit && additional <= limit - used`. The guarded subtraction matches the Rust short-circuit arithmetic without unsigned underflow.
- `supersedes` returns true exactly when `new_at > old_at || (new_at == old_at && (!old_final || new_final))`. This covers strictly newer replacement, equal-timestamp replacement, and preservation of an existing terminal value against an equal-timestamp non-terminal value.

Each contract is an exact Boolean postcondition checked against the corresponding production body, not an assumption about a wrapper or model.

## Tool and configuration evidence

- `cargo-flux 4d329f2 (2026-05-23)`
- Active rustup toolchain: `stable-x86_64-unknown-linux-gnu (default)`
- `rustc 1.101.0 (4fe83d837 2026-12-22)`
- Z3: `Z3 version 4.16.0 - 64 bit`
- Liquid Fixpoint: `fixpoint 0.9.6.3.6 (6f214fd7a67c1e61f3f165569b88dfdec2dda0d9)`
- `FLUXFLAGS` was empty; no solver-selection, cache, include, or debug flags were supplied.
- The trusted-boundary scan over `verify/flux/*.rs` and `verify/flux/src/*.rs` found no `trusted`, `trusted_impl`, `extern_spec`, `ignore`, `no_panic`, `no_panic_if`, or `unsafe` items.

The installed `cargo-flux` rejects `--locked` as an unexpected argument, so the evidenced command does not use it. The crate has its own lockfile and `[workspace]` table.

## Limitations

- The checked library is a generated copy with annotations inserted. The build script reads the production file on every relevant rebuild and fails on a missing or duplicate expected signature, but this is not direct path inclusion of the annotated production source.
- Only the three pure policy functions are in scope. Callers, observation storage, clock acquisition, and persistence are not verified here.
- No separate negative/`should_fail` target is provided; the evidence is for the stated positive exact-postcondition checks, not a separate illegal-state rejection claim.
- The scan covers this harness only, not Flux's own compiler, standard-library specifications, or solver trusted base.
- Flux remains version-sensitive research tooling; this result is tied to the versions and command above.

## Hook into `verify/check.sh`

`verify/check.sh` runs this after `cargo test --locked`:

```sh
(cd flux && cargo flux check --offline)
```

The subshell preserves the existing script's working directory for subsequent checks, and `set -e` stops the run if Flux fails.
