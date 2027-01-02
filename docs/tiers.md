# Routing tiers

## Behavior

| Selection | Current routing behavior |
| --- | --- |
| `main` or `ai-deals/main` | Opt-in privileged lane. Eligible Main routes cost at most **$0.40/M output tokens** and have a minimum routing score of **40**. If no Main route is available, routing tries **Auto**, then **Local**. |
| `auto` | Ordinary cloud routing with at most **$0.05/M output tokens**, then Local fallback when local routing is enabled. |
| `economy` | Local GPU first, then Auto. |
| `local` | Explicit local GPU routing. |

Main and Economy session identities are domain-separated from Auto. The v1 durable broker recovery format persists Auto affinity only: **Main affinity is memory-only** and is not restored after restart or broker recovery. It is never reinterpreted as Auto affinity.

## Credential boundary

On Linux, both the router and rig look up the Main capability in Secret Service with attributes `service=billion-token-router` and `client=main-tier`. The router also requires its configured market credential for upstream cloud requests.

The Main bearer is reserved for the router's exact capability check. **Never give it to workers, put it in an environment variable, or add it to a public provider configuration.** Ordinary and reserved bearers cannot be interchanged: Main rejects ordinary credentials, and other lanes reject reserved credentials. Claimed role or capability headers do not grant access.

Main activation requires explicit operator provisioning of the privileged key and a worker reload. Never assume same-UID isolation: root-only rig routing is not a security boundary against malicious code running as the same OS user; no such isolation is promised.

## Client catalogs

- **rig:** `~/.rig/plugins/custom_provider/src/main_agent.rs` installs the private Main connector. It is attached only to a newly admitted root main-agent `TurnCall` whose model choice is exactly `ai-deals/main`. Workers and other calls keep their public connection. The public `Main` choice maps to `auto` on the wire, so an inherited worker selection does not gain Main access. After changing rig provider configuration, use `/reload` to restart the process and reload it.
- **OMP:** keep using the existing `ai-deals` symlink extension from `~/.omp/agent/extensions/ai-deals` to this repository's `omp/` directory. Its public tier catalog is Auto, Economy, and Local when available.
- **JCode:** in the native `[providers.router]` configuration, register only the `auto`, `economy`, and `local` tier entries. Do not register `main` in OMP or JCode: Main requires the reserved bearer and rig's private root-only connector, not an ordinary public catalog credential.

This document describes existing behavior only. It does not provision credentials, change catalogs, or perform paid operations.
