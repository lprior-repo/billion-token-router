# Orchestration, identity and recovery design

> **Implementation status:** the private Unix-worker, readiness, durable
> recovery and generation-control paths described below are present in the
> working tree. This is a source-level design description, not certification of
> a live deployment or a substitute for deployment and fault-injection tests.

The supervisor makes router worker replacement independent of the public TCP
listener, and records enough routing state to recover
conservatively after a restart. It does **not** turn third-party inference into
a transactional, exactly-once system.

## Components

```text
                         SIGHUP / SIGUSR2 / SIGTERM
                                  |
                                  v
                    +-----------------------------+
                    | supervisor parent           |
                    |  - public admission         |       private Unix sockets
                    |  - generation lifecycle     |      ---------------------
                    |  - durable broker task      |
                    +--------------+--------------+
                                   |
                    public TCP     |      +-------------------+
        client <------------------>+----->| Axum streaming    |
        127.0.0.1:11400            |      | proxy             |
                                   |      +--------+----------+
                                   |               |
                                   |               | current ready generation
                                   |               v
                                   |      +-------------------+     upstream
                                   |      | router worker     |------------->
                                   |      | --serve           |     Surplus,
                                   |      +---------+---------+     unused.market
                                   |                |               or local GPU
                                   |                |
                                   |      durable intent/settlement/checkpoint
                                   |                |
                                   v                v
                    +-----------------------------+
                    | durable broker              |
                    | broker.sock -> Fjall store  |
                    | orchestration-v1/           |
                    +-----------------------------+

        A second worker generation can exist during an upgrade.
        Each generation has its own generation-N.sock socket.
```

The parent owns the public listener, the broker and worker processes. Workers
own routing policy, market books, request execution and response streams. The
proxy pins each admitted connection to a generation so an upgrade does not
move an existing byte stream between processes.

The broker socket and generation sockets are private implementation details,
not additional public API endpoints. The public proxy rejects `/internal` and
`/internal/...` paths rather than exposing worker readiness controls.

## Request and stream lifecycle

1. The parent starts the durable broker and waits for its private socket. Broker
   startup has a five-second timeout.
2. The parent spawns `current_exe` with `--serve`, preserving `--no-local` and
   `--redact-pii` when supplied. It supplies private worker and broker socket
   paths through `BTR_WORKER_SOCKET` and `BTR_BROKER_SOCKET`.
3. A worker recovers its snapshot before seeded/live books are installed. Its
   `/internal/ready` endpoint reports readiness after the initial books poll
   and configured local-fallback check. Catalog failures can produce an empty
   heartbeat, so readiness does not guarantee a usable seller. The parent probes
   readiness every 50 ms; each probe has a 250 ms timeout and activation has a
   45-second overall deadline.
4. The proxy admits a public request only when a current, ready, non-draining
   generation exists. Admission and generation swap are serialized, and a
   generation guard remains attached to the connection and its streaming body.
5. The worker applies the current policy and market books and acquires a
   durable permit immediately before the upstream send. It checkpoints routing
   mutations at commitment, failure and stream settlement. The intent contains
   the request ID, optional hashed session, target and maximum tokens; it does
   not contain the prompt or response body.
6. A proven successful reply settles the permit as completed with available
   usage and cost. A proven failure settles it as a known failure. A disconnect,
   timeout or other uncertain outcome settles it as **unknown**, or drops the
   permit so the broker records it as unknown.
7. A settlement or checkpoint error is a durable-error outcome. It must not be
   converted into another dispatch of the same uncertain attempt.
8. On a planned upgrade, new admissions move to the ready candidate while old
   connections remain pinned to their original generation.

These steps describe the implemented control flow. They are not a promise that
every client disconnect can be detected, or that an upstream seller will
honestly report usage.

## Full BLAKE3-256 identities

All three identity schemes below use **unkeyed, domain-separated BLAKE3-256**.
`blake3::Hasher::new_derive_key(context)` supplies domain separation; it does
not supply a secret key. The result is the full 32-byte digest encoded as 64
lowercase hexadecimal characters, not a truncated hash. These identifiers are
**not encryption**, do not redact prompts, and do not make an untrusted seller
trusted.

| Purpose | Derive-key context | Input framing | External form |
|---|---|---|---|
| Opening-derived conversation ID | `ai-deals-core.Body::opening/v1` | Each raw JSON message before the first assistant message: `u64_le(raw_len) || raw_message_bytes` | `opening-` plus 64 hex characters |
| Durable session-affinity key | `ai-deals-core/session-affinity/v1` | `session_id_bytes`, with no length prefix | 64 hex characters, no prefix |
| unused.market marketplace session | `billion-token-router/unused-market/session/v1` | `u64_le(model_len) || model || u64_le(session_len) || session` | 64 hex characters, no prefix |

### Opening ID

Conversation selection is header `x-ai-deals-session`, then the body session,
then the opening-derived ID. Opening derivation requires at least one user
message and stops at the first assistant message. Later turns therefore reuse
the same opening as long as those earlier raw JSON messages remain unchanged.
Changing their raw representation or content changes the ID. If there is no
usable opening, no opening-derived identity is invented.

### Durable session ID

Before an intent or recovery snapshot persists a session, the worker applies
the durable session-affinity hash to the selected session ID. Thus arbitrary or
short client session IDs and `opening-...` IDs have one fixed-width persistence
format, and the raw client session is not needed in the recovery snapshot.
Session affinity records the venue, model and optional seller against this
hash. It is a routing hint, not proof that the seller still has capacity or a
warm cache.

### Marketplace session ID

For unused.market, the marketplace session is scoped by both the selected
conversation identity and the **dispatched model**. A model change therefore
produces a different marketplace session even within one conversation. The
full digest is sent as `x-session-id`; `reuse=false` disables it. Surplus does
not use this header: its previous-seller preference is represented by session
affinity instead.

Domain separation prevents these three uses from intentionally sharing an
identity space. It is not access control. The state directory is private, but a
hash of predictable content can still be guessed by someone who obtains the
relevant input, so these values should not be treated as anonymous credentials.

## Configuration and reload

On Linux the state directory is `$XDG_STATE_HOME/billion-token-router`, or
normally `~/.local/state/billion-token-router` when that variable is unset. It
is the state directory, not the XDG configuration directory. The supervisor's
`prepare_private_dir` creates the directory and sets its permissions to `0700`.
The durable broker separately checks an existing private directory and rejects
it when `mode & 0077 != 0`; the supervisor does not perform that existing-mode
rejection. Important files are:

- `policy.toml`: optional routing policy; [examples/policy.toml](../examples/policy.toml)
  documents every supported key. A missing file publishes defaults.
- `benchmarks.json`: validated benchmark scores and tracked targets.
- `broker.sock`: private durable-broker socket.
- `generation-N.sock`: private worker sockets.
- `orchestration-v1/`: Fjall attempt ledger and recovery snapshot.

Policy parsing rejects unknown fields, invalid model IDs, non-finite or
out-of-range values, prices above the hard cap, and `text_only=false`.
Temporary scores are exact-ID routing hints and never override a real AA
measurement. A syntactically valid model absent from the current catalog can be
configured, but has no route until it is scored and listed.

`SIGHUP` is forwarded by the parent to every live worker. Each worker attempts
policy reload first and benchmark reload second. A valid policy is published by
an atomic snapshot swap with a new revision; an invalid or unreadable policy
leaves the previous policy and revision intact. Benchmark validation similarly
keeps the prior routing table on failure.

The atomic swap is **within one worker process**. Forwarding signals to multiple
workers is not a distributed transaction or a cross-generation revision
barrier, and the parent does not acknowledge that every worker reloaded.

The daily refresh timer remains separate. It runs `--refresh`, then asks
systemd to reload the router. Its shipped schedule is 03:30 with up to 15
minutes of randomized delay and `Persistent=true`.

## Durability and reconciliation

### Attempt ledger

The broker stores data under `orchestration-v1` in three Fjall keyspaces:

- `meta`: schema `orchestration-store-v1`, cumulative high-water ID, summary,
  history count and the JSON recovery snapshot.
- `pending`: attempts whose settlement is not yet known, keyed by big-endian
  `u64` attempt ID.
- `history`: settled attempts under the same key format, with intent and
  settlement JSON.

Begin atomically inserts the pending attempt and advances the high-water ID and
summary. Settle atomically moves the attempt to history and updates accounting.
Batch commits request `PersistMode::SyncAll`. Identical duplicate settlements
are no-ops; conflicting duplicate settlements fail.

History is bounded (4,096 settled attempts), while the high-water ID and
summary remain cumulative. Pending attempts are bounded by configured cloud
plus GPU capacity. Consequently, history is operational recovery state, not an
unbounded audit log.

When the store opens, every interrupted pending attempt is atomically moved to
history as `Failed { unknown: true, usage: None }`. It is **not replayed**.
Permit-connection EOF, a broker error, or an invalid next request likewise
records an unknown failure. There is no automatic upstream replay path.

### Recovery snapshot

The snapshot contains:

- hashed session affinity (venue, model and optional seller);
- venue credit pauses and pacing cooldowns;
- seller failures and model failures, with absolute deadlines.

Restore validates record shapes, uniqueness and bounds, clears prior recovery
state, and reinstates only deadlines still in the future. Snapshot checkpoints
merge records by their natural session/venue/model/seller keys, filter expired
deadlines and enforce bounds. Snapshot capture occurs while holding the core
state lock; the potentially slow broker I/O is serialized separately rather
than holding that core lock across the write.

“Reconciliation” here means **preserving and restoring what is known while
keeping uncertainty explicit**. It does not mean querying a seller to resolve
an unknown attempt. An unknown upstream outcome may still have consumed tokens
or money, and available usage or cost can be missing.

### Boundaries

The design does **not** guarantee:

- exactly-once upstream delivery or billing;
- automatic resolution of an unknown attempt;
- preservation or resumption of an in-flight HTTP stream after its worker or
  parent crashes;
- persistence of prompt/response bytes or a replayable conversation;
- retention of every historical attempt after the bounded history prunes it;
- correct behavior after a user deletes or edits the private state files.

A client that needs financial or delivery certainty must reconcile that attempt
with the relevant market and its own records rather than blindly retrying it.

## Restart, reload and upgrade

| Operation | Implemented behavior |
|---|---|
| `systemctl --user reload billion-token-router.service` | Sends SIGHUP to the parent; policy/score reload without intentionally replacing workers. |
| `systemctl --user restart billion-token-router.service` | Stops admission and drains on a planned stop, then starts a fresh parent. Existing public connections are not preserved across the full restart. |
| Atomic binary replacement plus SIGUSR2 to the main PID | Starts a candidate from the same stable executable path and activates it only after readiness. |
| Worker/candidate failure | Keeps or reactivates a usable prior generation when possible; otherwise uses capped respawn backoff. |

A graceful parent stop allows up to 29 minutes for draining. Workers are sent
SIGTERM as they drain; non-graceful termination has a two-second grace before
SIGKILL. The unit's longer `TimeoutStopSec=30min` is an outer systemd bound, not
a promise that every stream receives 30 minutes. Unexpected broker or public-server
failure takes the non-graceful cleanup path and is eligible for systemd's
`Restart=on-failure`.

For upgrade, the parent resolves the installed executable at startup and spawns
the candidate with the same routing flags and environment plus fresh private
socket settings. Readiness must succeed within 45 seconds. Activation is an
atomic current-generation swap. At most two worker generations exist.

The previous generation starts draining at the swap. A two-second retirement
window delays normal retirement; it is **not** a two-second deadline for active
streams and should not be treated as the complete rollback protocol. If a
current generation exits, the supervisor tries a still-usable prior generation;
otherwise, when no current generation exists, respawn backoff starts at 100 ms,
doubles, and caps at five seconds. Upgrade signals received while another start
or retry is pending, during termination, or at the generation limit are not
queued as a guaranteed sequence of upgrades.

### Live binary upgrade procedure

The implemented supervised Linux upgrade procedure is:

1. Install the new binary at a temporary path on the same filesystem, verify
   it, and atomically rename it over `~/.local/bin/billion-token-router`.
2. Signal only the supervisor main process:

   ```sh
   systemctl --user kill --kill-whom=main --signal=USR2 billion-token-router.service
   ```

3. Inspect `journalctl --user -u billion-token-router.service` for the ready
   and swap messages, then request `http://127.0.0.1:11400/status` to confirm
   that the public service responds. The response includes the answering
   worker's PID and policy revision for upgrade verification, but no socket
   paths, credentials, or explicit generation identifier.
4. To roll back, atomically restore the known-good binary at the same path and
   repeat the SIGUSR2 step. A candidate that never becomes ready should leave
   the old generation current.

This differs from `make install`: the current installer moves the binary into
place and performs an ordinary `systemctl --user restart`. The installer is
therefore not, by itself, a hitless upgrade procedure.

## Deployment and fault model

The shipped Linux unit runs `--supervise --no-local` with `KillMode=mixed`, so
systemd signals the parent rather than automatically broadcasting a stop to all
workers. Local unit overrides that used `--serve` directly must move to
`--supervise`; leave `--no-local` unset when local GPU fallback is wanted.
Other platforms retain their existing launchd or Task Scheduler deployment and
should not be assumed to have this Linux generation topology.

| Fault | Expected design response | Remaining limit |
|---|---|---|
| Invalid policy or benchmark reload | Keep the previous valid snapshot/table. | Reload is per worker, not a fleet-wide atomic barrier. |
| Candidate fails readiness | Stop the candidate; retain the old current generation. | Readiness is not proof of a usable seller; catalog failure can yield an empty heartbeat. |
| Current worker crashes | Remove it from admission; try a prior generation or respawn with backoff. | Its active streams fail; uncertain attempts become/remain unknown. |
| Client disconnects mid-stream | Settle what is known; record uncertainty rather than replaying blindly. | The upstream may already have accepted or completed work. |
| Broker fails or settlement cannot be committed | Surface a durable error and stop automatic retry/replay. | Availability depends on broker recovery; no exactly-once claim. |
| Parent crashes | Public proxy and its active proxied streams are lost; systemd can restart the parent. | A parent SIGKILL can orphan workers; clean worker cleanup and rebinding are not guaranteed. |
| Machine/power loss | Sync-all ledger batches and startup pending recovery preserve conservative state. | Filesystem/hardware guarantees and in-flight streams are outside the router's control. |
| Malicious or dishonest seller | Existing price, score, redaction and session-affinity rules still apply. | Hashing and durability cannot detect every false reply or charge; see the README warning. |

Do not put API keys, tokens or connection strings in policy files, this document,
or command lines. Credential handling remains as described in the README.

## Operational observation

Use the existing public status and logging surfaces:

```sh
curl http://127.0.0.1:11400/status
curl http://127.0.0.1:11400/status.json
journalctl --user -u billion-token-router -f
systemctl --user status billion-token-router.service billion-token-router-refresh.timer
```

The durable summary distinguishes all attempts, completed attempts, all failed
attempts, the unknown subset of failures, and cost totals for observed usage.
`/status` and `/status.json` expose those counters when the supervised broker
returns a summary within 300 ms. They report `standalone` when no broker is
configured and `unavailable` when the broker summary cannot be retrieved; these
states are distinct from a successful `ready` response. The status response also
includes the answering worker's PID and current policy revision, without socket
paths, credentials, or generation/session identifiers. Unknown outcomes can still have
observed usage and contribute to the cost total. Pruned history and missing
usage mean the durable summary is not a complete financial ledger in any case.

### Request diagnostics

Unused integration scope is `/api/v1/marketplace` plus per-model
`/api/v1/marketplace/{model}` discovery, with `/v1/chat/completions` for
downstream inference. The router's `/v1/models` is its own tier catalog, not an
Unused passthrough. Its entries advertise `context_window`, `max_input_tokens`
and `max_output_tokens`; these are client configuration limits, not a guarantee
of seller capacity or an exact tokenizer count. `/v1/messages`, `count_tokens`
and `/v1/responses` are not proxied.

After a chat response, copy its numeric `x-ai-deals-worker-pid` and
`x-ai-deals-request-id` headers into these lookups:

```sh
curl http://127.0.0.1:11400/diagnostics/requests/$WORKER_PID/$REQUEST_ID
curl http://127.0.0.1:11400/metrics
```

Each worker retains up to 1,024 request IDs in memory, with up to 32 attempts
per request. When full, eviction prefers finished requests over active streams;
this is best-effort retention, not a promise to keep the latest 1,024 IDs. On a
miss supervised workers query shared history, including previous workers. A
404 means no retained match; a 503 means history could not be queried. PID and
request number are not permanent global IDs: if reused, the later admission
wins. Check `at_ms` when correlating old reports. The lookup records metadata,
not prompts, credentials, tool arguments or raw upstream errors. Keep the
listener private: routing, model and cost metadata are visible to local clients.

Traces can identify the client as `omp`, `rig`, `jcode` or `unknown` through
`x-ai-deals-client`, and the role as `primary`, `subagent`, `side_turn`,
`compaction` or `unknown` through `x-ai-deals-role`. Missing and unrecognized
values become `unknown`. These are advisory diagnostic labels only: they do not
authenticate a request, grant a role or alter routing. Rig's summarizer can
reject the reasoning option on `ai-deals/auto` before HTTP. The jcode
125,952-token threshold is not verified.

`committed` describes the dispatch, not completion. Check `response_status`
and `stream_completed` separately; null is not confirmation. `elapsed_ms`
measures time to response headers. `first_dispatch_delay_ms` estimates time
from admission to first attempt, not first token. `stream_duration_ms` is
elapsed wall time from headers to relay settlement and can be zero for a
buffered stream. Unknown (`uncertain`) outcomes are not automatically retried.

When the core actually rejects a request and the router returns that refusal,
rather than relaying an upstream error, the trace can include optional
`refusal`, `context_tokens` and `context_source` fields; `--explain` renders
them when present. Context admission has an effective threshold of **125,952
tokens**: the 131,072-token window minus 4,096 reserved for the template and
1,024 for the minimum reply. A valid `x-ai-deals-context` integer supplies the
count and `context_source` is `header`. Otherwise `context_source` is
`estimate`: the router uses a structured, JSON-aware heuristic that accounts
for message, template, tool, escape and Unicode overhead, falling back to the
scrubbed request-body length divided by three when structured accounting is
unavailable.

Traces and `--explain` can also include `context_estimate`,
`actual_prompt_tokens`, `context_limit` and `remaining_context` when observed.
The estimate and the admission count are heuristics or client-supplied values,
not exact tokenizer counts; either can understate actual usage.
`actual_prompt_tokens` is the upstream-reported count when available, and the
context report uses `actual - estimate` to show calibration error. Absent
fields mean no value was recorded. Compact messages rather than relying on an
understated estimate or remaining-context value.

Each venue can hold one pending cloud grant. It counts against the 500 cloud
slots but is reported separately from waiting work. The router checks the
quote and gates again before starting. A blocked grant on one venue does not
reserve the other. Cloud slots bound concurrency, not requests per second.

HTTP 429 feedback cuts that venue's rate by 20% after at least 60 healthy
commits since the previous slowdown, otherwise by half, down to 5% of nominal.
Repeated limits within one cooldown do not compound the reduction. Explicit
upstream error codes distinguish request, token and concurrency limits;
unclassified 429s still count toward the total. At the default 20 starts/s,
recovery below nominal takes five commits with eligible venue backlog, or
10 without (60 without below 2 starts/s). Each step adds 2 starts/s, or 0.2
below 2. At or above nominal, the default single-token bucket adds 2 starts/s
per 20 commits with eligible backlog up to 1,000 starts/s per venue. This is
a safety ceiling, not a prediction. The aggregate rate shows the slower venue.

`/status.json` reports one primary reason per waiter under `queue.reasons`.
`dispatch_ready` is a snapshot, not a promise of a start. `eligible_idle_slots`
bounds immediate grants by free slots, ready waiters and available venues.
Queue ages describe current waiters. `dispatch_delay_ms` gives p50/p95/p99
from entry into scheduling through the first authorized attempt for the last
1,024 starts, excluding initial book readiness and requests that never start.
Arrival and successful completion rates average the last ten complete seconds,
including zeros. All windows reset on worker replacement.

A supply failure starts a separate recovery period for that venue. The router
waits up to two seconds for each probe before allowing another. Any successful
commit from a probe started since the latest supply failure ends that wait,
even if a later probe has already started. A success from before that failure
cannot release the new gate. Seller exclusions, price limits and venue
cooldowns still apply. `venue_pacing_available` reports only the rate limiter,
not whether the recovery gate or request-specific eligibility permits a start.

### Seven-day diagnostic history

```sh
billion-token-router --doctor
billion-token-router --explain "$WORKER_PID:$REQUEST_ID"
billion-token-router --history health
billion-token-router --history requests
billion-token-router --history metrics
billion-token-router --issues
billion-token-router --context-report
billion-token-router --venue-report
curl 'http://127.0.0.1:11400/diagnostics/history/requests'
curl 'http://127.0.0.1:11400/diagnostics/history/metrics?before_ms=1800000000000'
curl 'http://127.0.0.1:11400/diagnostics/history/health'
```

The supervisor owns `observations-v1` in the private state directory and
`observations.sock`. A worker-only upgrade cannot install or upgrade this
service in an older supervisor; start the updated supervisor once after
draining. The new report fields do not require a supervisor upgrade when the
existing supervisor already runs `observations-v1`, because the data is generic.
Standalone workers have only in-memory request
lookups. No external database is needed.

Workers submit response, cancellation and stream-end snapshots without waiting
for disk. Metrics are sampled at startup and once a minute per worker; counters
can reset on replacement, so group by worker before comparing samples. History
lists return newest first, up to 100 entries and 768 KiB of data. `before_ms`
is an exclusive epoch-millisecond cutoff, not a unique pagination cursor:
rows sharing a timestamp may straddle a page.

Requests and metrics history also accept opt-in `?cursor=start` and
`?cursor=<hex>` pagination, requiring an updated supervisor. When present,
`x-ai-deals-next-cursor` supplies the next cursor; the last request can yield
an empty page.

`--issues` reports current queue pressure plus retained-sample dispatch delays,
HTTP 429 throttles and client/role calibration. `--context-report` reports
estimate/actual calibration, field coverage, minimum remaining context and
context refusals. `--venue-report` reports per-venue retained attempts,
outcomes, throttles, mean attempt time and current pacing. All three commands
read only the newest retained request-history page (at most 100 entries), so
they are bounded recent samples, not complete audit reports.

Fjall commits grouped records, indexes and byte accounting atomically. Records
expire on reads at seven days measured by the host wall clock. Clock rollback
can delay expiry until the clock catches up; a forward jump can prune early.
Bounded cleanup runs on writes and every second while idle. Oldest records may be evicted earlier at 224 MiB of trace data or
160 MiB of metric data (logical primary keys and values). Indexes, journals,
tombstones and compaction take extra disk space; expiry is not secure erasure.
This does not purge the separate accounting ledger, cumulative totals or the
system journal. Diagnostics are best effort: a full 1,024-record queue, client
exit, oversized record, unavailable storage or IPC failure can lose updates.
Check `ai_deals_diagnostics_dropped_total` and health `write_errors` on the
current worker. They are not a durable completeness guarantee.

### OpenMetrics and Prometheus

`/metrics` serves OpenMetrics. For Prometheus on the same host or network
namespace, a minimal scrape job is:

```yaml
scrape_configs:
  - job_name: billion-token-router
    static_configs:
      - targets: ["127.0.0.1:11400"]
```

Useful queries:

```promql
sum by (venue, outcome) (rate(ai_deals_dispatches_total[5m]))
histogram_quantile(0.95, sum by (venue, le) (rate(ai_deals_dispatch_seconds_bucket[5m])))
ai_deals_venue_cooldown_milliseconds
ai_deals_durable_configured != ai_deals_durable_ready
increase(ai_deals_durable_unknown_total[1h])
```

Dispatch outcomes are `committed`, `failed`, `revoked`, `uncertain` and
`durable_error`. Venue labels are only `local`, `unused_market` and `surplus`;
metrics contain no raw model, seller, request or session IDs. The durable
comparison exposes a configured broker that is not ready, while the final
query counts newly unknown durable attempts.

## Verification boundaries

The ordinary `serve::run` path consumes `BTR_WORKER_SOCKET` and
`BTR_BROKER_SOCKET`, binds the private worker socket, loads recovery state
before constructing the application, and serves `/internal/ready`. The
supervisor sets both variables and activates a generation only after a
successful readiness probe. These are implementation facts, not a claim that a
release has been deployed or that its tests have passed.

Release verification must still exercise the focused store/supervisor tests
and end-to-end success, failure, disconnect and checkpoint-error paths. In
particular, retired-generation draining, rollback timing, parent SIGKILL
cleanup and broker failure behavior require fault-injection evidence. Reload
is per worker rather than a cross-generation transaction, and unknown upstream
outcomes are never automatically replayed.
