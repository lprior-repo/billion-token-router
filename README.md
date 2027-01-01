# Billion Token Router

A **5-cent** router for [Surplus AI](https://www.surplusintelligence.ai). It targets sellers asking at most **$0.05 per 1M output tokens**.

> [!WARNING]
> **This router is untrusted.** The sellers behind Surplus AI are third parties you don't know.
> Assume a seller can read and keep everything you send, and can reply with wrong or malicious content.
> In an agent such as OMP, a malicious reply can include tool calls that **run on your machine**.
> Don't send secrets, credentials, private code or personal data. Run agents in a sandbox or VM.

It serves an OpenAI-compatible API on `http://127.0.0.1:11400/v1`. The model `auto` picks the best deal. The binary and services are named `billion-token-router`; the OMP provider is `ai-deals`.

- **Apple silicon, Intel Mac, Windows x64, and Linux x64** are supported. The router hot path uses the same async Rust implementation across platforms.
- **Surplus AI only.** Your prompts go nowhere else.
- **5 cents is a target, not a guarantee.** Surplus picks the seller, limited only by a minimum-discount filter. Input tokens are billed at the seller's own price, which isn't capped. Check your real spend in your Surplus account.
- A model is used only if its max-effort [Artificial Analysis](https://artificialanalysis.ai) score clears 25 and beats the local Qwen baseline. Eligible models within $0.05/M output are ranked by highest AA score per output dollar.

## Requirements

- A Surplus AI API key for inference.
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

`--serve` scans at startup and every five minutes. New scores trigger a live market refresh immediately. The router still checks market prices every 30 seconds and rejects scores older than seven days. Public price lists used for alerts receive no prompts.

Use `billion-token-router --status` to read the last saved scan, `billion-token-router --notify` for a manual scan with native desktop alerts, or `billion-token-router --refresh` to force a benchmark and text-only model-list refresh. On Linux, `billion-token-router-refresh.timer` runs `--refresh` once a day and sends `SIGHUP` (`systemctl --user reload billion-token-router.service`) to live-reload validated targets and scores without restarting or interrupting active requests. Upgrades remove the old scheduled scan.

## Use with OMP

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

Set the base URL to `http://127.0.0.1:11400/v1`, the model to `auto` and the API key to your Surplus key. The router forwards the key to Surplus.

```sh
curl http://127.0.0.1:11400/v1/chat/completions \
  -H "Authorization: Bearer $SURPLUS_API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"model":"auto","messages":[{"role":"user","content":"hi"}]}'
```

To use one model and nothing else, prefix it with `only/`, for example `only/gpt-6-luna`. The same price and score limits apply, and the request fails if that model has no eligible seller. Any other model name except `local` works like `auto`.

The router keeps each conversation on the seller that already holds its cache. A client that sends no `x-ai-deals-session` header is recognized by the messages before the first reply. Clients that send no `x-ai-deals-root` header share one place in the queue.

### Secrets in prompts and replies

The router replaces credentials it recognizes with `**redacted**` in prompts, replies and its own logs: common API key formats, private keys, `password=` style fields, the values of environment variables with names like `*_KEY`, `*_TOKEN`, `*_SECRET`, `*_PASS` or `*_CREDENTIAL`, passwords in URLs, and the key your client sends. Code such as `token: Token` and example passwords such as `postgres:password@localhost` are left alone. Values shorter than eight characters are left alone. A response carries `x-ai-deals-redacted: request` when your prompt was changed, `response` when the reply was, and `request, response` for both. A streamed reply is only marked for the prompt, because its headers are sent first. Token probabilities are dropped from a choice that had a secret in it. Base64 images, audio, video and PDFs of 1 KiB or more are only checked for the exact values the router knows, not for key formats, so that they are not damaged by chance. This catches accidents. It is not a reason to send secrets.

Emails, phone numbers, IP addresses and card numbers are left as they are. Start the router with `--serve --redact-pii` to redact them too.

Request bodies with a `Content-Encoding` such as gzip are refused with status 415, because they can't be checked.

### jcode

Add a profile. The command reads your Surplus key from stdin:

```sh
jcode provider add router --base-url http://127.0.0.1:11400/v1 --model auto \
  --context-window 131072 --auth bearer --api-key-stdin --overwrite
```

Then start `jcode --provider-profile router`, or pick the model `router:auto`. jcode refuses to spawn a swarm worker once 32 are active. To run more, raise the limit in `~/.jcode/config.toml`:

```toml
[agents]
swarm_max_concurrent_agents = 100
```

## Operate

```sh
curl http://127.0.0.1:11400/status        # current plan and estimated spend
journalctl --user -u billion-token-router -f   # Linux logs
make install                              # latest Linux release
systemctl --user disable --now billion-token-router.service    # Linux stop
loginctl enable-linger                    # optional: keep running after you log out
```
