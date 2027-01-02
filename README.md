# Billion Token Router

A **5-cent** router for [Surplus AI](https://www.surplusintelligence.ai) and [unused.market](https://unused.market). It targets sellers asking at most **$0.05 per 1M output tokens**.

> [!WARNING]
> **This router is untrusted.** The sellers on both markets are third parties you don't know.
> Assume a seller can read and keep everything you send, and can reply with wrong or malicious content.
> In an agent such as OMP, a malicious reply can include tool calls that **run on your machine**.
> Don't send secrets, credentials, private code or personal data. Run agents in a sandbox or VM.

It serves an OpenAI-compatible API on `http://127.0.0.1:11400/v1`. The model `auto` picks the best deal. The binary and services are named `billion-token-router`; the OMP provider is `ai-deals`.

- **Apple silicon, Intel Mac, Windows x64, and Linux x64** are supported. The router hot path uses the same async Rust implementation across platforms.
- **Prompts can go to either authorized market.** On unused.market, the router sets `x-max-input-price` and `x-max-output-price` to cap rates at the quoted prices. It estimates missing charges.
- **5 cents is a target, not a guarantee.** Surplus picks the seller, limited only by a minimum-discount filter. Input tokens are billed at the seller's own price, which isn't capped. Check your real spend in your Surplus account.
- Automatic discovery excludes dedicated vision and vision-language (VL) models, but allows text and coding models with optional image support.
- Cloud models need a routing score of at least 25 and strictly above the local Qwen baseline. The router uses the highest [Artificial Analysis](https://artificialanalysis.ai) (AA) measurement for the matching model slug. The benchmark effort may differ from the effort used at runtime.
- Only when an exact AA score is missing, the router uses temporary, manually supplied ratings for `claude-sonnet-5` (40) and `qwen3-coder-next` (25). These ratings are not part of the AA dataset. An exact AA score always overrides the fallback, even below the eligibility threshold.
- At or below $0.05/M output, `auto` prefers eligible `gpt-6.3-astra` even when another model scores higher. It ranks the remaining eligible models by highest routing score. For equal scores, it tries unused.market before Surplus, even if Surplus is cheaper. Within a market, it breaks ties by lower output price, then higher speed.

## Requirements

- A Surplus AI or unused.market API key for cloud inference.
- Linux x64: systemd user services and a desktop notification service on the session bus.
- Apple silicon or Intel macOS: launchd and Notification Center.
- Windows 10/11 x64: PowerShell, Windows Script Host and Task Scheduler.

## Install

The installers download the latest GitHub release and verify its SHA-256 checksum before replacing the binary. Set `BTR_VERSION` to select a release tag. A failed download or checksum check stops the install without switching to a source build.

### Linux and macOS

```sh
git clone https://github.com/lprior-repo/billion-token-router.git
cd billion-token-router
make install
```

`make install-macos` runs the same installer. It installs `~/.local/bin/billion-token-router` and starts one user service. On macOS, stop it with `launchctl bootout gui/$(id -u)/com.surplus.billion-token-router`.

### Windows

From the repository root in PowerShell:

```powershell
.\scripts\install-windows.ps1
```

The installer puts the CLI in `%USERPROFILE%\.local\bin` and starts one hidden logon task. To stop and remove it:

```powershell
Stop-ScheduledTask BillionTokenRouter
Unregister-ScheduledTask BillionTokenRouter -Confirm:$false
```

### Building from source

Use `make install SOURCE=1` or `.\scripts\install-windows.ps1 -FromSource` to build the checked-out code instead. This requires stable Rust and a native compiler, not CMake. On Linux, install the OpenSSL development package and pkg-config. Subsequent builds reuse Cargo's release cache.

### Scans and alerts

The router scans at startup and every five minutes. New scores trigger a live market refresh immediately. The router still checks market prices every 30 seconds and rejects scores older than seven days. Public price lists used for alerts receive no prompts.

Use `billion-token-router --status` to read the last saved scan, `billion-token-router --notify` for a manual scan with native desktop alerts, or `billion-token-router --refresh` to force a benchmark and text-only model-list refresh. On Linux, `billion-token-router-refresh.timer` runs `--refresh` once a day and sends `SIGHUP` (`systemctl --user reload billion-token-router.service`) to live-reload validated targets and scores without restarting or interrupting active requests. Upgrades remove the old scheduled scan.

### Optional Artificial Analysis API key (Linux)

Rotate any exposed key at Artificial Analysis first. In an interactive terminal, run this command and enter the new key at the hidden prompt, not on the command line or in shell history:

```sh
secret-tool store --label='Artificial Analysis — Billion Token Router' client billion-token-router service artificial-analysis
```

Only `--refresh` looks up this key, including the nightly run by `billion-token-router-refresh.timer`. It requires one unlocked Secret Service entry with exactly those two attributes (optional `xdg:schema` is allowed). The lookup times out after two seconds and never prompts to unlock. The daemon does not load this key for inference.

The nightly refresh checks the official Artificial Analysis `/api/v2/language/models/free` endpoint first. It supplements missing rows using the public AA leaderboard and sitemap, with a bounded number of lookups for exact model releases. Official API measurements take precedence over public data. The router never substitutes a Surplus score or a different release's score for a missing AA measurement.

Without a usable key or if the API fails, the refresh falls back to public AA data. If the public refresh also fails, cached scores are usable for less than seven days.

## Market credentials

The router sends your client's bearer key only to its own market: `unsd_` keys go to unused.market and other keys go to Surplus. To enable both markets, set `SURPLUS_API_KEY` and `UNUSED_MARKET_API_KEY` in the **daemon's environment** and restart it. Only a client presenting one of those exact keys can also route through the other market, using that market's configured key.

On Linux, for each missing or blank environment variable, the daemon also checks the session’s Secret Service at startup. It accepts a single unlocked entry with `client=omp` and `service=surplus-intelligence` or `service=unused-market`. Only `xdg:schema` is permitted as an additional attribute. It never unlocks or creates entries. Locked, ambiguous or unavailable entries and lookups that take more than two seconds leave that market unconfigured. Configured keys must match their market and contain at least eight printable, non-space ASCII characters so literal redaction covers them. Restart after changing credentials. The startup log reports only whether each configured key fits its market, not whether the market has accepted it.

An HTTP 402 on a daemon-configured key pauses routing to that market for five minutes. For other client keys, the router tries an eligible fallback without starting a shared pause.

## Use with OMP

The extension checks `unused-market` first for a key beginning with `unsd_`, then falls back to `surplus`. For example, to use Surplus:

1. Add your Surplus key to `~/.omp/agent/models.yml`:

   ```yaml
   providers:
     surplus:
       baseUrl: https://api.surplusintelligence.ai/min90/v1
       api: openai-completions
       apiKey: SURPLUS_API_KEY    # an env var name, or "!command that prints the key"
       authHeader: true
       disableStrictTools: true
       discovery:
         type: proxy
   ```

2. From the repo root, link the extension, then restart OMP:

   ```sh
   mkdir -p ~/.omp/agent/extensions
   ln -s "$PWD/omp" ~/.omp/agent/extensions/ai-deals
   ```

3. Pick the model `ai-deals/auto`.

## Use with any OpenAI-compatible client

Set the base URL to `http://127.0.0.1:11400/v1`, the model to `auto` and the API key to either market's key. This example uses Surplus:

```sh
curl http://127.0.0.1:11400/v1/chat/completions \
  -H "Authorization: Bearer $SURPLUS_API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"model":"auto","messages":[{"role":"user","content":"hi"}]}'
```

To use one model and nothing else, prefix it with `only/`, for example `only/gpt-6-luna`. The same price and score limits apply, and the request fails if that model has no eligible seller. Any other model name except `local` works like `auto`.

Model priority, score and market take precedence over seller affinity. On Surplus, the router sets the conversation's previous seller as the preferred seller if still eligible, ahead of cheaper or faster sellers. For unused.market, the router sends an opaque `x-session-id` that stays stable for each conversation within one router process to encourage cache reuse. This does not guarantee the same seller, price or capacity. A client that sends no `x-ai-deals-session` header is recognized by the messages before the first reply. Clients that send no `x-ai-deals-root` header share one place in the queue.

### Secrets in prompts and replies

The router replaces credentials it recognizes with `**redacted**` in prompts, replies and its own logs: common API key formats, private keys, `password=` style fields, the values of environment variables with names like `*_KEY`, `*_TOKEN`, `*_SECRET`, `*_PASS` or `*_CREDENTIAL`, passwords in URLs, and the key your client sends. Code such as `token: Token` and example passwords such as `postgres:password@localhost` are left alone. Values shorter than eight characters are left alone. A response carries `x-ai-deals-redacted: request` when your prompt was changed, `response` when the reply was, and `request, response` for both. A streamed reply is only marked for the prompt, because its headers are sent first. Token probabilities are dropped from a choice that had a secret in it. Base64 images, audio, video and PDFs of 1 KiB or more are only checked for the exact values the router knows, not for key formats, so that they are not damaged by chance. This catches accidents. It is not a reason to send secrets.

Emails, phone numbers, IP addresses and card numbers are left as they are. Start the router with `--serve --redact-pii` to redact them too.

Request bodies with a `Content-Encoding` such as gzip are refused with status 415, because they can't be checked.

### jcode

Add a profile. The command reads your market key from stdin:

```sh
jcode provider add router --base-url http://127.0.0.1:11400/v1 --model auto \
  --context-window 125952 --auth bearer --api-key-stdin --overwrite
```

Then start `jcode --provider-profile router`, or pick the model `router:auto`. jcode refuses to spawn a swarm worker once 32 are active. To run more, raise the limit in `~/.jcode/config.toml`:

```toml
[agents]
swarm_max_concurrent_agents = 100
```

The router's effective admission maximum is 125,952 tokens. This is not a
verified safe jcode threshold for every release or configuration; use a lower
static window when needed and compact before the remaining context is
exhausted. A value of `131072` uses the full upstream window and exceeds that
router maximum.

### Client identity, context and model limits

Clients can send `x-ai-deals-client` with `omp`, `rig`, `jcode`, or `unknown`.
They can send `x-ai-deals-role` with `primary`, `subagent`, `side_turn`,
`compaction`, or `unknown`. Missing or unrecognized values are reported as
`unknown`. Both headers are advisory diagnostic labels: they do not
authenticate a client, grant a role, or change routing. Rig's summarizer can
reject the reasoning option on `ai-deals/auto` before HTTP. The jcode
125,952-token threshold is not verified.

`/v1/models` advertises `context_window`, `max_input_tokens` and
`max_output_tokens` with the catalog entries. Use these limits when configuring
a client instead of assuming that every request has the full upstream window.
The advertised values do not guarantee seller capacity or an exact token count.

Retained request traces and `--explain` output can include `context_tokens` and
`context_source` for the count used at admission, `context_estimate` for the
heuristic estimate, `actual_prompt_tokens` when the upstream reports it,
`context_limit`, and `remaining_context`. Fields can be absent when no value was
observed. In particular, the estimate is not an exact tokenizer count and can
understate actual usage; compact messages rather than relying on an understated
count.

### Recent diagnostic reports

```sh
billion-token-router --issues
billion-token-router --context-report
billion-token-router --venue-report
```

`--issues` summarizes current queue pressure, dispatch delays, HTTP 429
throttles and client/role calibration. `--context-report` summarizes estimate
versus actual-prompt calibration, field coverage, minimum remaining context and
context refusals. `--venue-report` summarizes per-venue attempts, outcomes,
throttles, mean attempt time and current pacing. Each command uses only the
newest retained request-history page, so these are bounded recent samples, not
a complete audit log. The new report fields do not require a supervisor upgrade
when the existing supervisor already runs `observations-v1`, because the data is
generic.

`--doctor` and `/status.json` distinguish current queue ages from time to first dispatch. A pending grant reserves one cloud slot and blocks only its venue. The other venue can still start eligible work. The default 500 slots bound concurrency, not throughput. See [orchestration](docs/orchestration.md) for pacing and queue reasons.

`make soak` exercises a simulated day with 500 sessions, an outage and full queue, streaming tails, tool continuations, connection reuse and rolling upgrades against fixtures. It sends no paid requests and does not measure market capacity.

## Operate

```sh
curl http://127.0.0.1:11400/status        # current plan and estimated spend
journalctl --user -u billion-token-router -f   # Linux logs
make install                              # latest Linux release
systemctl --user disable --now billion-token-router.service    # Linux stop
loginctl enable-linger                    # optional: keep running after you log out
```

### Linux supervisor mode

The shipped `systemd/user/billion-token-router.service` runs
`billion-token-router --supervise --no-local` with `KillMode=mixed`. The
supervisor parent owns the public listener and spawns `--serve` workers, so
systemd signals the parent rather than broadcasting them to every worker. If
you override the unit locally and currently run `--serve` directly, change it
to `--supervise`; leave `--no-local` unset if you want GPU fallback and
explicit local requests. The daily `billion-token-router-refresh.timer` is
unchanged and still reloads the running router with `SIGHUP`.

- **Policy and score reload:** `systemctl --user reload billion-token-router.service`
  sends `SIGHUP` to the parent, which forwards it to live workers. The routing
  policy (`policy.toml` in the state directory, normally
  `~/.local/state/billion-token-router` or `$XDG_STATE_HOME/billion-token-router`
  on Linux; see `examples/policy.toml`) is reloaded before benchmark scores.
  Each valid policy atomically replaces that worker's policy snapshot; a
  malformed, unreadable or invalid file is rejected and the previous policy and
  revision stay active. Benchmark reload is separate and keeps the prior scores
  on failure. Neither reload is atomic across workers. Unknown TOML fields are
  rejected. Syntactically valid model IDs that
  are not in the current catalog are accepted in exclusions and temporary
  scores but have no route until scored and listed.
- **Binary upgrade:** replace the installed binary atomically at its stable
  path, then signal only the parent:

  ```sh
  systemctl --user kill --kill-whom=main --signal=USR2 billion-token-router.service
  ```

  This is not an ordinary `systemctl restart`: the parent spawns a new worker
  generation from the same executable path with the same flags, and it becomes
  current only after its readiness check succeeds. New streams then use the new
  generation while existing streams finish on the old one. A failed candidate
  is stopped and the previous generation stays current. At most two
  generations run at once.
- **Crash boundaries:** a planned parent stop stops new admission and drains
  existing streams within a bounded grace period before forcing termination.
  A worker process crash does not preserve or resume its in-flight streams;
  the supervisor rolls back to a still-running prior generation when possible,
  otherwise it respawns with capped backoff. A parent crash is handled by
  systemd's `Restart=on-failure`.
- **Durable dispatch state:** dispatch bookkeeping survives restart in the
  private Fjall ledger. Startup records interrupted pending attempts as
  **unknown** instead of blindly replaying them; an outcome that cannot be
  confirmed is not retried as if it never happened. This is not exactly-once
  upstream delivery, and it does not make in-flight streams durable.
