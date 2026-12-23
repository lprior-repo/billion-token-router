# Billion Token Router

A **2-cent** router for [Surplus AI](https://www.surplusintelligence.ai). It targets sellers asking at most **$0.02 per 1M output tokens**.

> [!WARNING]
> **This router is untrusted.** The sellers behind Surplus AI are third parties you don't know.
> Assume a seller can read and keep everything you send, and can reply with wrong or malicious content.
> In an agent such as OMP, a malicious reply can include tool calls that **run on your machine**.
> Don't send secrets, credentials, private code or personal data. Run agents in a sandbox or VM.

It serves an OpenAI-compatible API on `http://127.0.0.1:11400/v1`. The model `auto` picks the best deal. The binary and services are named `billion-token-router`; the OMP provider is `ai-deals`.

- **Apple silicon, Intel Mac, Windows x64, and Linux x64** are supported. The router hot path uses the same async Rust implementation across platforms.
- **Surplus AI only.** Your prompts go nowhere else.
- **2 cents is a target, not a guarantee.** Surplus picks the seller, limited only by a minimum-discount filter. Input tokens are billed at the seller's own price, which isn't capped. Check your real spend in your Surplus account.
- A model is used only if its max-effort [Artificial Analysis](https://artificialanalysis.ai) score beats the baseline, a local Qwen model.

## Requirements

- A current stable Rust toolchain, a C compiler and CMake
- A Surplus AI API key
- Linux: systemd user services; `notify-send` (libnotify) for desktop deal alerts
- macOS: `launchd` (built in); `osascript` notifications (built in)
- Windows 10/11: PowerShell and Task Scheduler (built in); PowerShell toast notifications

## Install

### Linux

```sh
git clone https://gitlab.com/blueberrychickens/billion-token-router.git
cd billion-token-router
make install
```

This builds `~/.local/bin/billion-token-router`, starts the router and enables `billion-token-router-scan.timer`, which fetches model scores every five minutes. Without scores from the last 7 days, the router routes nothing. The first fetch runs during the install, and the router picks it up within 30 s.

### macOS

```sh
git clone https://gitlab.com/blueberrychickens/billion-token-router.git
cd billion-token-router
make install-macos
```

This installs the binary to `~/.local/bin`, starts it at login using a per-user LaunchAgent, and serves the API on `127.0.0.1:11400`. A second LaunchAgent runs `billion-token-router --notify` at login and every five minutes to refresh benchmark scores and deal snapshots, so a clean install can route as soon as fresh scores are fetched. Use `launchctl bootout gui/$(id -u) ~/Library/LaunchAgents/com.surplus.billion-token-router.plist` to stop the router, and `launchctl bootout gui/$(id -u) ~/Library/LaunchAgents/com.surplus.billion-token-router-scan.plist` to stop the scheduled scan.

### Windows

In PowerShell from the repository root:

```powershell
.\scripts\install-windows.ps1
```

This installs the binary under `%USERPROFILE%\.local\bin`, runs the router at logon, and refreshes scores every five minutes through Task Scheduler. API is `http://127.0.0.1:11400/v1`. Stop/remove the scheduled tasks with:

```powershell
Stop-ScheduledTask BillionTokenRouter, BillionTokenRouterScan
Unregister-ScheduledTask BillionTokenRouter, BillionTokenRouterScan -Confirm:$false
```

The scan also reads other sites' public price lists for deal alerts, but sends them no prompts.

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
git pull && make install                  # Linux update
systemctl --user disable --now billion-token-router.service billion-token-router-scan.timer    # Linux stop
loginctl enable-linger                    # optional: keep running after you log out
```
