# Artalized Demo Project

The `demo/` directory is the canonical end-to-end validation workspace for the Artalized
platform. It exercises every node type, trigger mechanism, and UI interaction path supported
by the framework.

This is a **standalone project** that consumes Artalized packs via `install-packs` — it is
not itself a pack. The demo cannot be installed via `artalized-engine install-packs`.

## Prerequisites

- **bubblewrap** (`bwrap`) plus a kernel permitting unprivileged user namespaces —
  `sudo apt install bubblewrap` (Debian/Ubuntu) or `sudo dnf install bubblewrap`
  (Fedora/RHEL). Nearly every demo pipeline starts with a script node, and every script
  node runs inside the sandbox, so the demo fails at its first node without it.
  `demo/setup.sh` probes for it and refuses to run if it is unusable; check it directly
  with `./scripts/check-sandbox.py`.
- Artalized server running (provides `.artalized/dev.json` with workspace path)
- `artalized` CLI available (from the unified dev venv — run `./scripts/dev-setup.sh`,
  then `source .venv/bin/activate`)
- A valid session token (obtained by logging in via the Flutter UI), or `--no-auth`, which needs
  none (see [No-auth mode](#no-auth-mode--no-login-required))

## Deployment Steps

### 1. Deploy the Artalized workspace framework

```bash
artalized-engine deploy <workspace_path>
```

### 2. Declare and resolve packs

The demo's `reference`, `noop` and `artalized` packs are first-party: they ship with the platform
and resolve from its own `packs/` at run time, so there is nothing to install for them, and naming
one on `--packs` is an error. `git-ops` and `github-ops` are released from their own repositories
(REQ-PACK-024): the demo declares the signed block of each release, kept in
[released-packs.json](released-packs.json), and trusts the Artalized publisher key from
[trusted-publishers.json](trusted-publishers.json). `install-packs` then fetches both artifacts
over HTTPS (network access is needed) and verifies their digest and signature before installing.

```bash
cp demo/trusted-publishers.json <workspace_path>/.artalized/trusted-publishers.json
python3 -c 'import json; released = json.load(open("demo/released-packs.json"))["packs"]; print(json.dumps({"packs": ["reference", "noop", "artalized", *released]}, indent=4))' \
    > <workspace_path>/.artalized/dependencies.json

artalized-engine install-packs <workspace_path>
```

### 3. Register pipelines

```bash
./demo/register.sh
```

## One-Step Setup

For convenience, `init.sh` combines workspace deployment, pack installation, and pipeline
registration into a single command:

```bash
./demo/init.sh
```

Options:

- `--clean` — removes the existing workspace before recreating it
- `--token <token>` — provide the session token directly (skips keyring lookup)
- `--strict` — exit non-zero if registration cannot complete (server not running or no token)

## Full Demo Launch

`launch.sh` starts the server, initializes the workspace, registers pipelines, and launches
the Flutter client from a client checkout (`ARTALIZED_CLIENT_DIR`, default `../artalized-ui`
next to the main checkout) of [Artalized/artalized-ui](https://github.com/Artalized/artalized-ui):

```bash
./demo/launch.sh [--clean] [--no-flutter] [--no-auth]
```

Without a checkout, start the server and register the demo project
with no login, then drive the pipelines from the command line:

```bash
./demo/launch.sh --no-auth --no-flutter
```

### Offline UI-only demo (no server)

For a quick UI walkthrough without a backend, run the offline demo entrypoint from a client
checkout. It boots the Flutter UI against the in-memory demo fakes (the client repository's
`lib/src/demo/`) — a seeded project,
pipelines, and the unified launcher form (REQ-UI-034) — and authenticates instantly when you
tap **Sign in**:

```bash
cd ../artalized-ui && flutter run -d linux -t lib/main_demo.dart
```

## Directory Contents

| Path | Purpose |
|------|---------|
| `config.json` | Project-level model alias configuration |
| `llm_model_mapping.json` | Reference copy of the tier ids; `setup.sh` does not copy it (the engine ships the same defaults) |
| `pipelines/` | Pipeline YAML configs deployed into the demo workspace |
| `bindings/` | Binding configurations for pipeline nodes |
| `contracts/` | Node contracts (input/output metadata) |
| `mock-workflows/` | Mock workflow definitions for testing without real LLM calls |
| `scripts/` | Python utility scripts (build, validate, HITL client, etc.) |
| `init.sh` | One-step workspace setup + registration |
| `setup.sh` | Workspace deployment and pack installation |
| `register.sh` | Pipeline registration against the running server |
| `launch.sh` | Full-stack demo launcher (server + workspace + UI) |

## Autonomous E2E Test Runner

`demo/run-tests.sh` is a headless test runner that discovers scenario YAMLs across the
configured roots — the demo tree (`demo/pipelines/<pipeline>/tests/`) and the
reference-pack tree (`packs/reference/tests/`) — drives the running server over
WebSocket, and asserts the observed pipeline state matches expectations. It requires no
manual UI interaction. Demo scenarios infer their bound pipeline from the `<pipeline>`
directory name; reference-pack scenarios name it explicitly via a `pipeline:` field. See
[doc/demo.md → Autonomous e2e runner (CLI)](../doc/demo.md#autonomous-e2e-runner-cli) for the
discovery model and the reference-pack scenarios.

### Prerequisites

- Artalized server running (`demo/launch.sh`)
- Demo workspace initialized (`./demo/init.sh`)
- Demo pipelines registered (`./demo/register.sh`)
- `mock` binding profile active for the development pipeline nodes
- Pipeline CLI available (`cd pipeline && uv sync`)

### Running the tests

```bash
./demo/run-tests.sh
```

Against a server started in no-auth mode (no UI login, loopback only), run
`./demo/run-tests.sh --no-auth`.

#### No-auth mode — no login required

Both VS Code e2e tasks run in **no-auth mode** (sign-in optional), so no prior UI login is needed —
ideal for autonomous runs (CI, fresh checkout). The equivalent from the shell:

```bash
./demo/launch.sh --no-auth --no-flutter   # starts a no-auth server + registers, no login
./demo/run-tests.sh --no-auth             # runs the suite with no session token
```
`--no-auth` works on `launch.sh`, `init.sh`, `register.sh`, and `run-tests.sh`; the server reads it
from `--no-auth` or `.artalized/server.json` (`"no_auth": true`). No-auth mode binds loopback only
and refuses a non-loopback `--host`. **Never enable no-auth mode in production** — it accepts
anonymous connections. Because anonymous connections carry no verified identity, `allowed_accounts`
is bypassed in no-auth mode and the anonymous session cannot use admin lifecycle endpoints
(`artalized server reload|restart`).

#### Pinning the always-on service to the demo workspace

`artalized server install --workspace <demo workspace>` registers the background service against
the demo workspace, so it serves the same `.artalized/dev.json` port and state database that
`launch.sh` uses and the CLI and UI resolve it from any directory (see
[doc/configuration.md](../doc/configuration.md#pinning-the-registered-service-to-a-workspace)).

#### Auth mode — `oauth-personal` vs `api-key`

Separate from sign-in (above), the server runs the underlying AI tool in one of two credential
modes, fixed at startup: `oauth-personal` (an OAuth subscription) or `api-key` (an Anthropic API
key). Switch it by setting `auth_mode` in `.artalized/server.json` and restarting the server, or
override per launch with the `ARTALIZED_AUTH_MODE` environment variable
(`ARTALIZED_AUTH_MODE=api-key ./demo/launch.sh --no-auth --no-flutter`). The mode cannot be changed
at runtime — a switch is a config change plus a restart. The startup banner, the
`auth_mode.startup` audit event (`artalized audit`), and the read-only `server.info` reply all report the
active mode. See [doc/demo.md](../doc/demo.md) ("Switching the auth mode") for the full walkthrough.

#### Inspecting configuration and the audit trail — `artalized config` / `artalized audit`

Two read-only admin verbs inspect the running server over the same WebSocket
channel. `artalized config show` prints the active auth mode, bind address,
registration policy, and per-project allowlist counts. `artalized audit list`
(optionally `--since <ts>` or `--type <event-type>`) queries the audit trail and
`artalized audit show <event-id>` prints one event's full payload; every audit command
is read-only. Each command accepts `--json` for machine-readable output. See
[doc/demo.md](../doc/demo.md) ("Inspecting server configuration and the audit
trail") for the full walkthrough.

Run a single scenario by name:

```bash
./demo/run-tests.sh --scenario happy_path
```

Pass a session token directly (skips keyring lookup):

```bash
./demo/run-tests.sh --token <session-token>
```

### Example output

```text
Running 3 scenario(s) against ws://127.0.0.1:8765

  Running: happy_path (development)
  Running: review_reject (development)
  Running: validation_fail (development)

Results:
  [PASS] Happy Path (14.2s)
  [PASS] Review Rejection (11.5s)
  [PASS] Validation Failure (8.3s)

3/3 scenarios passed.
```

A failing scenario reports the step, expected state, observed state, and elapsed time:

```text
  [FAIL] Happy Path (30.3s)
         step=wait_state, node=describe, expected='hitl_needed', observed=None, elapsed=30.1s
```

Exit code is `0` when all scenarios pass and non-zero when any scenario fails, making the
runner suitable for CI invocation.

## Related Documentation

- [doc/demo.md](../doc/demo.md) — detailed per-pipeline documentation (purpose, topology, nodes)
- [doc/configuration.md](../doc/configuration.md) — model alias configuration reference
