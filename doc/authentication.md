# Authentication modes

Artalized drives an underlying Anthropic AI tool, and the **credentials** that tool uses are
chosen once, at server startup. Pick the mode that fits your situation **before** you run
Artalized — the choice has direct cost and collaboration consequences, and changing it later
requires a server restart.

Set it with `auth_mode` in `.artalized/server.json`, or with the `ARTALIZED_AUTH_MODE`
environment variable, which takes precedence. There is no CLI flag. The default is
`oauth-personal`. Any value other than `oauth-personal` or `api-key` makes the server refuse
to start.

| Mode | Credentials used | Billing | Collaboration |
|------|------------------|---------|---------------|
| `oauth-personal` (default) | Your existing Claude subscription (Pro / Max / Team / Enterprise) via OAuth | No additional cost — the AI usage is covered by the subscription you already pay for | Single-user write — only you, the workspace owner, can prompt the agent |
| `api-key` | An Anthropic API key | Pay-per-token, billed to a **separate** Anthropic API account | Multi-user write can be enabled, letting allowlisted teammates prompt the agent |

This setting governs the *AI tool's* credentials only. It is independent of how clients
authenticate to the server (Google OAuth plus a session token) and of the sandbox OAuth-session
grant described in [doc/configuration.md](configuration.md#extension-sandbox).

## `oauth-personal`

The AI tool reuses the Claude Pro / Max / Team / Enterprise subscription you already hold.
There is **no additional cost** beyond that subscription — Artalized adds no usage charges of
its own. This mode also permits an offline loopback owner sign-in, so the server is usable with
no network access.

This mode is **single-user write**. Only the workspace owner can author prompts to the agent.
The multi-user-write toggle can still be set, but has no effect: the server persists it and
returns a warning that it is unenforced, and every non-owner prompt is refused.

## `api-key`

The AI tool authenticates with an Anthropic API key. This requires a **separate** Anthropic API
billing account, created at [console.anthropic.com](https://console.anthropic.com). API usage is
charged **pay-per-token**, independently of any Claude.ai subscription. A Claude Pro or Max
subscription does **not** grant API key access — the two are billed and provisioned separately.

`api-key` is the only mode in which **multi-user write access** takes effect. Multi-user write
is a runtime, server-instance-wide toggle rather than a config-file key:

```bash
artalized workspace multi-user-write enable     # also: disable, status
```

With it enabled, allowlisted teammates holding read-write access on the owning project can
author prompts directly to the agent thread. The workspace owner accepts the pay-per-token cost
for **every prompt any granted participant sends**.

## Estimating cost

Before adopting `api-key` mode, review [Anthropic pricing](https://www.anthropic.com/pricing)
so you can estimate per-token cost for your expected usage.
