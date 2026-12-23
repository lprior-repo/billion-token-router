# Billion Token Router

A **2-cent** router for [Surplus AI](https://www.surplusintelligence.ai). It targets sellers asking at most **$0.02 per 1M output tokens**.

> [!WARNING]
> **This router is untrusted.** The sellers behind Surplus AI are third parties you don't know.
> Assume a seller can read and keep everything you send, and can reply with wrong or malicious content.
> In an agent such as OMP, a malicious reply can include tool calls that **run on your machine**.
> Don't send secrets, credentials, private code or personal data. Run agents in a sandbox or VM.

It serves an OpenAI-compatible API on `http://127.0.0.1:11400/v1` with one model, `auto`. The binary, services and OMP provider are all named `ai-deals`.

- **Surplus AI only.** Your prompts go nowhere else.
- **2 cents is a target, not a guarantee.** Surplus picks the seller, limited only by a minimum-discount filter. Input tokens are billed at the seller's own price, which isn't capped. Check your real spend in your Surplus account.
- A model is used only if its max-effort [Artificial Analysis](https://artificialanalysis.ai) score beats the baseline, a local Qwen model.

## Requirements

- Linux with systemd user services
- A current stable Rust toolchain, a C compiler and CMake
- A Surplus AI API key
- `notify-send` (libnotify), for desktop deal alerts

## Install

```sh
git clone git@gitlab.com:blueberrychickens/billion-token-router.git
cd billion-token-router
make install    # builds, installs ~/.local/bin/ai-deals, starts the router service
```

Then start the model-score timer. **Don't skip this:** with no scores from the last 7 days, the router routes nothing.

```sh
install -Dm644 -t ~/.config/systemd/user systemd/user/ai-deals.service systemd/user/ai-deals.timer
systemctl --user daemon-reload
systemctl --user enable --now ai-deals.timer
systemctl --user start ai-deals.service    # first fetch; the router picks it up within 30 s
```

The timer runs every five minutes. It also reads other sites' public price lists for the deal alerts, but sends them no prompts.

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

## Operate

```sh
curl http://127.0.0.1:11400/status        # current plan and estimated spend
journalctl --user -u ai-deals-router -f   # logs
git pull && make install                  # update
systemctl --user disable --now ai-deals-router.service ai-deals.timer    # stop
loginctl enable-linger                    # optional: keep running after you log out
```
