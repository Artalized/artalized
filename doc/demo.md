# Demo Pipelines

This document is the discoverable index for every pipeline shipped under
[demo/pipelines/](../demo/pipelines/). Each section explains what the pipeline
demonstrates, its topology, what each node is doing, and how to read its
runtime behavior.

For per-construct minimal references (one node construct per pipeline), see the
[Reference Pack](#reference-pack) section at the bottom — that pack is
installed and registered as part of the demo, so every node construct is
selectable and runnable in the demo workspace alongside the end-to-end scenarios.

---

## Developer quickstart

### Prerequisite: the extension sandbox

Every `script`, `agent`, and `agent_router` node runs inside a
[bubblewrap](https://github.com/containers/bubblewrap) sandbox, and nearly every demo
pipeline starts with a script node — so the demo fails at its first node on a host
without one:

```bash
sudo apt install bubblewrap      # Debian / Ubuntu
sudo dnf install bubblewrap      # Fedora / RHEL

./scripts/check-sandbox.py       # verify the host can build a namespace
```

`demo/setup.sh` runs that same probe and refuses to provision the workspace if it fails.
See [configuration](configuration.md#extension-sandbox) for the limits you can set and
the escape hatch for hosts that cannot provide unprivileged user namespaces.

New to the repo? Start the server with one command from the repo root:

```bash
./scripts/start-server.sh
```

This launches the Artalized server for the current worktree. Port, state database path, workspace path, and demo mode are resolved from `.artalized/dev.json` — the per-worktree config file created automatically on first start (see REQ-SERVER-023). No flags needed for a standard dev session.

To stop the server, press `Ctrl+C` in the terminal.

### The client's demo surface

The first-party Flutter client lives in its own repository,
[Artalized/artalized-ui](https://github.com/Artalized/artalized-ui). Its half of the demo lives there
too: the in-memory demo fake services under
`lib/src/demo/`, the offline demo entry point `lib/main_demo.dart`, the through-the-UI scenario
suite `run_scenario_tests.sh` and the MCP-driven UI verification rig under `tools/mcp/`. This
repository keeps the server half: the demo pipelines, scripts and packs, and
`demo/launch.sh`, which starts a server that any client connects to.

The client sections below name client files relative to the client repository and assume a
checkout of [Artalized/artalized-ui](https://github.com/Artalized/artalized-ui) next to this one at
`../artalized-ui`. Without a checkout, run the demo with
`./demo/launch.sh --no-auth --no-flutter`: no-auth mode registers the project without the session
token that the client writes at login, and the `artalized` CLI and `./demo/run-tests.sh --no-auth`
drive the pipelines. The offline demo mode needs a checkout.

---

## Three-artifact model

After REQ-PIPELINE-039, every demo pipeline is composed of three distinct
artifact types. The pipeline declares what each node needs; the binding
declares which implementation provides it; the workflow is the
implementation itself.

| Artifact | Responsibility | Lives at | Deployed to |
|----------|---------------|----------|-------------|
| **Pipeline** | DAG structure: nodes, edges, HITL gates, variables. Declares `contract:` on each agent/agent_router node — never an implementation. | `packs/<pack>/pipelines/<name>.yaml` | `.artalized/pipelines/<name>.yaml` |
| **Workflow** | Execution logic for a contract. Either a real LLM-instruction file (canonical name `agent.md`) or a scripted mock workflow. | Real: `packs/<pack>/workflows/<name>/agent.md`. Mock: `packs/<pack>/mock-workflows/<name>.yaml`. | Real: AI tool's own dir (e.g. `.claude/workflows/`). Mock: `.artalized/mock-workflows/<name>.yaml`. |
| **Binding** | Wires a pipeline's contracts to concrete workflow implementations for a given profile (`default`, `mock`, or user-defined). Selects the `ai_tool` for the run. Optional: a contract with no entry resolves to the pipeline's own pack. | `packs/<pack>/bindings/<pipeline>.<profile>.binding.yaml` | `.artalized/bindings/<pipeline>.<profile>.binding.yaml` |

The dependency direction is strictly one-way:
**Pipeline → Contract ← Workflow**, with the **Binding** as the resolver.
Pipelines never reference workflows directly; workflows never reference
pipelines.

### How the binding layer resolves at startup

When the pipeline engine starts a run it:

1. Picks the run's profile, once (trigger-time `binding_profile` argument wins;
   otherwise the top-level pipeline's YAML `binding_profile:` default; otherwise
   `"default"`); every pipeline the run reaches uses it.
2. Loads `.artalized/bindings/<pipeline>.<profile>.binding.yaml` when the
   pipeline ships any binding profile at all.
3. For every workflow/agent_router node, resolves `node.contract` to a
   `<pack>:<workflow>` reference via `binding.resolve`.
4. Sets the run's executable from `binding.ai_tool` (the field is not
   accepted at the pipeline level).
5. Fails fast at startup if a resolved workflow is missing.

### When there is no binding entry

A binding file is only worth writing where the mapping is not the identity.
A contract with no entry — because the pipeline ships no binding profile at all,
or because the loaded profile omits that one contract — resolves to
`<the pipeline's own pack>:<contract name>`, and the run's executable comes from
the pack's `manifest.json` `ai_tool`. A pack whose pipelines each have exactly
one implementation therefore ships no `bindings/` directory; a generated pack is
the example.

Four rules keep that fallback from being silent:

- An explicit entry always wins, so a pack offering real alternatives (a
  `default` profile and a `mock` profile) behaves exactly as it always has.
- Requesting a profile the pipeline does not ship is still refused, naming the
  requested profile. Implicit resolution applies only to a pipeline that ships
  no profile at all — one shipping `default` and `mock` triggered with
  `binding_profile: staging` fails at startup rather than falling back.
- A pipeline outside any pack (`.artalized/pipelines/` or
  `.artalized/extended/pipelines/`) has no pack identity to resolve into, so an
  unbound contract there is refused with an error saying an explicit binding is
  required — it never resolves into an invented namespace.
- Startup emits one line per implicitly resolved contract, naming the node id,
  the contract and the resolved `<pack>:<workflow>`:

  ```text
  binding: node 'run' contract 'acme-review' has no binding entry; resolved implicitly to 'acme:acme-review'
  ```

A `mock` profile stays explicit and complete: an implicit reference is
`<pack>:<name>`, never `mock:<name>`, so a mock profile that omits a contract is
refused at startup rather than failing at the agent node.

A pipeline *outside* a pack that ships a binding omitting one contract is told
exactly that, naming the binding file to add the entry to — the "requires an
explicit binding" advice above is reserved for the pipeline that ships no
binding at all, which is the only case where that advice is actionable.

The same rule covers the other thing a contract can hang off: a pack
**capability** with an `agent` handler. The capability's binding
(`bindings/<capability>.default.binding.yaml`) is optional in exactly the same
way — ship it where the pack offers alternatives, omit it where the mapping
would be the identity, and the handler contract resolves to
`<own pack>:<contract name>` with the executable from the pack manifest. Install
still refuses the two cases that leave nothing to run: a handler contract the
pack does not ship, and an implicit resolution with no `ai_tool` in
`manifest.json`. A pack author therefore learns one `<pack>:<contract>`
resolution rule, not one for pipelines and an opposite one for capabilities.

Invoking the capability applies that same resolution, so a pack install accepts
is a pack clients can call. Install and invocation ask one shared question --
which profiles does this capability ship, and what does the requested one
resolve the contract to -- rather than two probes that can disagree, so a pack
cannot be accepted at install and then refused at first call. Concretely:

- A shipped binding that is silent about the handler contract still resolves it
  implicitly, so a binding carrying only `ai_tool` (or `streaming`, or
  `thinking_budget_tokens`) never has to spell out the identity mapping the rule
  above removes for pipelines. Where the binding does map the contract, that
  entry wins, and the binding always supplies the executable.
- A capability that ships *no* binding profile at all resolves implicitly and
  takes `ai_tool` from `manifest.json`.
- A capability that ships profiles but not the `default` one an invocation takes
  is refused at install, naming the profiles it does ship. It is never told to
  ship a binding it can see it already ships.

A run has one binding profile, resolved once at trigger (the `binding_profile`
option, else the entry pipeline's declared profile, else `default`), and it applies
to the **whole run tree**, not just the entry pipeline: a subpipeline invoked by a
`pipeline` node resolves its bindings under the same profile, so an agent node
inside a subpipeline runs on the same workflows as the entry pipeline's agents —
mock when the run is on `mock`, real when it is not. A subpipeline's own declared
profile never applies.

That makes a subpipeline's runnability depend on a binding file the *run's*
profile names, so the check is pulled forward: the entry pipeline's startup
validation resolves the binding of every subpipeline reachable from it under the
run's profile. A subpipeline that ships profiles but not that one refuses the run
at startup, naming the subpipeline, the profile and the profiles it offers — it
never surfaces halfway through the parent's work.

The demo does not exercise the propagation itself: `sub-validate` declares only
a `script` node, so it needs no binding under any profile. Triggering
`development` with `binding_profile: mock` selects the `development.mock`
binding for the parent's agent nodes, and `sub-validate` simply has nothing to
resolve.

### Mock workflows vs real workflows

`packs/<pack>/mock-workflows/<name>.yaml` files (formerly the
`scenarios/` directory) carry scripted behavior for deterministic
demo/CI execution by `artalized-mock-agent`. They live at the pack
package level — a single mock workflow can back any pipeline whose node
declares the same contract. Real workflows are LLM-instruction files
that ship through the configured AI tool (typically `claude`).

Both implement the same contract. Switching between them is a binding
change, never a pipeline change.

### Custom bindings

A user in a target project can create a custom binding without modifying
the upstream pipeline:

```yaml
# .artalized/bindings/development.custom.binding.yaml
binding:
  pipeline: development
  profile: custom
  ai_tool: claude
  resolve:
    analyse: myproject:analyse
    review: acme:review
    decide: acme:decide
```

Trigger the run with `binding_profile: "custom"` and the engine loads
this file. Redeploying the demo pack leaves user-authored profiles
untouched; only the pack-shipped `default` and `mock` profiles are
overwritten.

The `pipeline.bindings.list` WebSocket command returns every profile
available for a pipeline (used by the test runner's mock/real toggle and
any future profile-picker UI).

### Pack-scoped contracts, mock workflows and bindings

Contracts, mock workflows and bindings resolve through **one pack-scoped
namespace per pack** (REQ-PLATFORM-046), exactly like a pipeline's `nodes/`,
`pipelines/` and `scripts/`: each pack keeps its own copy under its own
namespace, and a pipeline node addresses a specific pack's copy with a
`<pack>:<name>` reference on either the node's `contract:` field or a binding
file's `resolve:` key.

```text
Installed packs into /tmp/artalized-demo: reference, noop
```

Installing `reference` and `noop` writes each pack's own `contracts/`,
`mock-workflows/` and `bindings/` under its own deploy-managed namespace --
`.artalized/packs-fetched/reference/contracts/example-analyse.json`,
`.artalized/packs-fetched/noop/contracts/echo.json`, and so on. Nothing is
copied into a shared flat directory, so the install prints no per-artifact
report: there is nothing to release, disown or decline any more.

**Two packs may ship the same filename.** A contract named `review.json` in
`packs/community-review/contracts/` and one in the generated `acme` pack's
`.artalized/packs-generated/acme/<key>/contracts/` install side by side -- `community-review`
resolves its own copy as `community-review:review`, `acme` keeps
resolving its own as `acme:review`. Neither install is refused, and
neither is recorded anywhere: the pack's own namespace is the only record of
what it ships.

**An unqualified `contract: review`** resolves implicitly to the *declaring
pipeline's own pack* -- a pipeline that ships from a single pack needs no
`<pack>:` prefix anywhere, exactly as before this requirement. A node that
needs a contract from a *different* pack (a pack sharing an interface another
pack implements) names it explicitly: `contract: git-ops:rebase`.

**Removing a pack removes its artifacts with it.** Deleting
`.artalized/packs-fetched/<pack>/` -- how a fetched pack is uninstalled --
deletes that pack's contracts, mock workflows and bindings along with
everything else in its namespace. There is no separate release pass to run,
because there is no separate record to update.

**The flat `.artalized/contracts/`, `.artalized/mock-workflows/` and
`.artalized/bindings/` directories still exist**, but only as a workspace-level
**operator override**: an install never writes to them and never reads from
them. A file you place there yourself by bare filename -- the custom binding
profile above, for instance -- overrides the pack-shipped artifact of that name
for *every* pack that ships one. It is the one deliberate way a workspace-level
file shadows a pack artifact, and it is never claimed, never pruned, and never
overwritten by any install.

### Which revision of a pack a workspace holds

Every pack manifest declares a `version` of its own, and it is mandatory for
any pack installed from an `origin` or `git` declaration -- an install that
finds it missing is refused before anything is written. It is reported by both
installed-pack listings and by the Packs screen, beside (never in place of) the
`supported_artalized_version` range the pack runs on.

Alongside it, a workspace records what it actually installed in
`.artalized/pack-installs.json`: per pack, the version it holds and the
identity of the bytes it came from -- the artifact `sha256` or the git commit
SHA.

```json
{
  "version": 1,
  "packs": {
    "branch-ops": {
      "version": "1.0.0",
      "source": "sha256:6b1f…"
    }
  }
}
```

That record is what lets an install tell an upgrade from an already-satisfied
dependency. Bump the origin and digest in `.artalized/dependencies.json` and
run the install with no `--packs`:

```bash
artalized-engine install-packs /tmp/artalized-demo
```

In the walkthrough's workspace (a sketch, not a runnable example) it prints:

```text
Declared revisions differ from what is installed:
  branch-ops: upgrade available 1.0.0 -> 1.2.0. Apply with: artalized-engine install-packs /tmp/artalized-demo --packs branch-ops
```

Nothing was changed. The pass installs a declared pack that is not installed at
all, and only *reports* one whose pinned bytes have moved -- an upgrade and a
downgrade are both changes to code that executes on the host, so both wait for
you to name the pack:

```bash
artalized-engine install-packs /tmp/artalized-demo --packs branch-ops
```

In the walkthrough's workspace (a sketch, not a runnable example) it prints:

```text
Installed packs into /tmp/artalized-demo: branch-ops
  branch-ops: upgraded 1.0.0 -> 1.2.0
```

Three things follow from the digest being the authority and the version being
the explanation:

- **A declaration that moved behind is a downgrade, and it is said out loud.**
  `downgrade declared 2.0.0 -> 1.5.0` rather than silence, so a rolled-back
  `dependencies.json` is visible; applying it still means naming the pack.
- **Changed bytes reinstall even at an unchanged version.** The report reads
  `revision changed at 1.0.0 (same version, different bytes)`. A pack author's
  version is self-asserted, so it never gets to suppress an install of code
  that runs on the host.
- **An unchanged digest never reinstalls.** Naming a pack already at the
  declared bytes prints `already installed at the declared revision (1.0.0);
  not reinstalled.` and fetches nothing.

A workspace installed before revisions were recorded has nothing to compare,
and says so (`installed revision not recorded`) instead of reporting nothing to
do; reinstalling the pack from its declaration records it.

### When an update would break the pipelines that use the pack

Naming the pack is deliberate, but it is not informed. A pack can move from
1.0.0 to 2.0.0, stay perfectly inside the `supported_artalized_version` range,
and still delete an output field that half the workspace's pipelines read.
`supported_artalized_version` guards the platform boundary; nothing guarded the
contracts your own pipelines resolve against.

So when the recorded version and the incoming one differ, the install diffs the
node contracts of both revisions before it writes anything. Six differences
break a consumer, and each is named by kind:

| Kind | What changed |
|---|---|
| `node_removed` | The pack no longer declares a contract for a node |
| `output_field_removed` | A declared output key is gone |
| `output_type_narrowed` | An output key accepts less than it did |
| `output_field_newly_required` | An output key may no longer be omitted |
| `input_declaration_changed` | A node's `input` label changed |
| `contract_unreadable` | A node's contract changed and could not be parsed, so nothing about it could be compared |

Every other difference is compatible and installs with no ceremony: a reworded
description, an output field that arrives *optional*, an enum relaxed into a
type that still admits every value it permitted or given an extra permitted
value, a node that was added, a file that is not a contract at all.

The last kind is the fail-closed case rather than a difference of its own. The
engine will not call a replacement safe when it cannot read what is being
replaced, so it refuses. Fix the malformed `contract.json` in the pack source
and republish, or install it as it stands with `--allow-breaking-update`. A
contract that is equally unparseable before and after did not change and refuses
nothing.

A breaking update is refused **before the pack namespace is touched**, so the
workspace is byte-identical afterward -- there is no snapshot to restore and no
half-applied install to reason about:

```bash
artalized-engine install-packs /tmp/artalized-demo --packs branch-ops
```

In the walkthrough's workspace (a sketch, not a runnable example) it prints:

```text
artalized-engine install-packs: Cannot update pack 'branch-ops' from 1.0.0 to
2.0.0: the incoming pack changes node contracts the workspace's pipelines
resolve against.
  review: output_field_removed -- output 'score' is no longer declared
  summarize: node_removed -- the pack no longer declares a contract for this node
The workspace is unchanged. Update the pipelines that consume these nodes
first, or install anyway with --allow-breaking-update, which applies only to
the packs named in that invocation.
```

The command exits **non-zero**. That matters beyond the terminal: the server
installs packs by running this CLI as a subprocess, and it logs a successful
command's stderr as a *warning*. A refusal that exited zero would reach a
server-driven or UI-driven install as a line in a log nobody reads, so the
refusal is an exit code instead.

When the breakage is expected -- you are updating the pipelines in the same
change, or nothing in this workspace consumes the affected nodes -- opt in:

```bash
artalized-engine install-packs /tmp/artalized-demo --packs branch-ops --allow-breaking-update
```

In the walkthrough's workspace (a sketch, not a runnable example) it prints:

```text
Installed packs into /tmp/artalized-demo: branch-ops
  branch-ops: upgraded 1.0.0 -> 2.0.0
```

```text
  branch-ops was updated 1.0.0 -> 2.0.0 with contract-breaking changes, because --allow-breaking-update was given:
  review: output_field_removed -- output 'score' is no longer declared
  summarize: node_removed -- the pack no longer declares a contract for this node
  Pipelines resolving against these nodes may no longer start. Re-check every pipeline that uses branch-ops.
```

The opted-in path reports the identical summary the refusal carried, on stderr
-- the flag was a decision about this install, not a request to be told nothing.

Three properties are worth naming, because each is a decision rather than an
accident:

- **The opt-in is per pack, never workspace-wide.** It applies to the packs that
  invocation installs. A second pack in the same workspace with its own breaking
  update keeps its guard and is still refused on the next install that names it.
- **The version is the trigger, not the verdict.** A version that did not move
  is the author saying the revision did not move, so nothing is diffed. A
  version that did move is diffed whichever direction it went and however small
  the bump -- a breaking change hidden behind a patch bump is caught exactly as
  a major one is, and a major bump that changed no contract installs silently.
- **The platform gate still fires first.** `supported_artalized_version` is a
  separate and earlier refusal. A pack the running platform cannot host is
  rejected with the same message it always was, whether or not its contracts
  changed, and `--allow-breaking-update` does not reach it.

---

## How to run the demos

All scenario pipelines in this document are bundled into the canonical demo
workflow:

```bash
./demo/setup.sh              # probes the sandbox, then provisions /tmp/artalized-demo
./demo/register.sh           # registers every pipeline with the server
```

`setup.sh` copies the scenario pipeline YAMLs (`development`, `sub-validate`,
`hitl-dialogue`, `agent-dialogue`, `inline-prompt-agent`, `agent-streaming`,
`agent-credentials`, `node-usage`, `terminal-context`, `fan-out-item-runs`)
into `/tmp/artalized-demo/.artalized/pipelines/` and declares the demo's
packs — `reference`, `noop`, `git-ops`, `github-ops` and `artalized` — in
`.artalized/dependencies.json`. `reference`, `noop` and `artalized` are first-party, so
`install-packs` installs nothing for them: their pipelines, nodes, contracts, mock workflows and
bindings resolve from the platform's own `packs/`, addressed as `<pack>:<relative>` exactly as an
authored or fetched pack's file would be, and an edit to `packs/<pack>/` in the repository takes
effect on the next run with no reinstall. `git-ops` and `github-ops` are not part of the platform
(REQ-PACK-024): each is released from its own repository as a signed `.tar.gz`, and the demo
declares the block each release publishes (kept in `demo/released-packs.json`) and trusts the
Artalized publisher key (`demo/trusted-publishers.json`). `install-packs` therefore fetches both
artifacts from their released origin over HTTPS, so `setup.sh` needs network access, checks each
sha256 and publisher signature before unpacking, and installs them under
`.artalized/packs-fetched/` with the signature recorded as verified. See
[git-ops Pack](#git-ops-pack).
`register.sh` registers the scenario pipelines, then asks the server for the
demo's packs. A pack's pipelines register whether it was installed or resolves
from the platform, so the reference, noop, git-ops, github-ops and artalized pipelines
arrive without the script naming any of their pipelines — a pack that gains or drops a
pipeline is reflected in the demo with no script change. Everything lands under
the `Artalized Demo` project in the UI.

The "what to look for" subsection of each pipeline below names the specific
runtime artifacts to inspect — node states, instance rows, or doc references
that prove the construct is behaving as advertised.

### Switching the auth mode

The server runs the underlying AI tool in one of two credential modes, fixed at
startup: `oauth-personal` (an OAuth subscription) or `api-key` (an Anthropic API
key). This is the *AI-tool credential mode*, distinct from the client connection
auth (Google sign-in) the UI uses to connect; both operate at once. The mode
cannot be changed while the server is running — switching it is a configuration
change plus a server restart.

To switch the active mode, set `auth_mode` in the workspace's
`.artalized/server.json` and restart the server:

```json
{
  "auth_mode": "api-key"
}
```

Equivalently, the `ARTALIZED_AUTH_MODE` environment variable overrides the file
for a single launch (handy when scripting):

```bash
ARTALIZED_AUTH_MODE=api-key ./demo/launch.sh --no-auth --no-flutter
```

Precedence is `ARTALIZED_AUTH_MODE` env > `server.json` `auth_mode` > the
built-in default `oauth-personal`. An unrecognized value (anything other than
`oauth-personal` or `api-key`) makes the server refuse to start with a clear
error — the mode is validated at startup, never mid-run.

After a restart, observe the active mode three ways:

- the `Auth mode: <mode>` banner the server prints at startup;
- the `auth_mode.startup` audit event recorded for that process start
  (surfaced by `artalized audit`);
- the read-only `server.info` WebSocket reply
  (`{"type": "server.info", "auth_mode": "<mode>"}`), which authenticated
  clients use to adapt their UI.

Sending an `auth_mode.set` message to a running server never changes the mode —
the server replies with `{"type": "error", "code": "restart_required", ...}`,
reaffirming that a restart is the only way to switch.

### Client sign-in on a no-auth server

`--no-auth` makes client sign-in *optional*, and the UI honors that rather than
assuming it. At startup, when no session is restored from secure storage, the
Flutter client sends a `resume` carrying no `session_token`. A no-auth server
binds its shared anonymous session and answers `auth_ok`, so the client adopts
that session and lands straight in the workbench (REQ-UI-120) — no Google sign-in, and
none needed, since `./demo/launch.sh --no-auth` already registered the workspace
under the same anonymous identity.

An authenticating server answers the same probe with `auth_error` (the token
field is required there), and the client falls through to the normal sign-in
screen. The auth mode therefore stays a server-owned fact: the client only ever
skips sign-in against a server it has observed accepting an anonymous session,
so a client pointed at an authenticating server can never talk its way past the
login screen. An unreachable server is treated the same as a refusal.

The adopted anonymous session is deliberately never written to secure storage —
it belongs to that server run, so persisting it would strand a stale token once
the same server is restarted under authentication.

### Gating pipeline registration (registration policy)

Registering a workspace/pipeline hands the server a filesystem path on the host,
so the `register_pipeline` path is gated by a configurable **registration
policy**, set in `.artalized/server.json` and fixed at startup:

```json
{
  "registration_policy": "allowlisted",
  "registration_allowlist": ["dev@example.com"]
}
```

Three modes: `owner-only` (default — only the workspace owner, resolved by the
same localhost-trust / `owner_subject` rule as the owner gate below, may
register), `allowlisted` (the owner plus any identity in `registration_allowlist`
may register), and `open` (any authenticated caller may register). The owner may
always register in every mode. `registration_allowlist` is a dedicated
server-level list, separate from `allowed_accounts` (authentication) and from the
per-project participant allowlist (multi-user write). A rejected registration
returns `{"code": "not_authorized"}` and creates no pipeline record.

Like the auth mode, the policy is validated at startup — an unrecognized value
makes the server refuse to start with a clear error naming the value — and is
reported read-only via `server.info` (`{"type": "server.info", ...,
"registration_policy": "<mode>"}`). Per-run branch/worktree selection against an
already-registered workspace is unaffected by this policy.

On restart the server re-validates every registered pipeline against the active
policy using the identity captured at registration time. A pipeline whose
registrant no longer satisfies a tightened policy is **quarantined** — kept in
the store, flagged, and refused execution — until the owner re-authorizes it by
adjusting the policy/allowlist and restarting.

The policy governs every path that creates a pipeline record, not just
`register_pipeline`. Installing a pack registers the pipelines it ships, so
`add_project` and `install_packs` are gated identically: a caller the policy
forbids is refused before any pack reaches the workspace, leaving neither a
project row nor a deployed pack behind. Run `demo/register.sh` against a server
started with a tightened policy and a non-owner identity to observe it — the
script's project step fails with `not_authorized` and nothing is registered.

### Pack-install failures reach the client

Installing a pack registers each pipeline it ships independently: one pipeline
that fails validation is skipped while the rest of its pack still registers. The
skipped pipelines are reported per pipeline (pack, pipeline, reason) on the reply
to the request that asked for the install, so they reach whoever triggered it
rather than only the server log.

Both first-party surfaces show them. `demo/register.sh` prints one
`WARNING: pack '<pack>' pipeline '<file>' was not registered: <reason>` line per
failure and continues. The Flutter client surfaces the same report as a
non-blocking warning after **Add project** succeeds — the project is created, but
a pipeline from one of its declared packs did not register, and without the
warning the operator would just find it missing from the list. The offline demo
mode seeds one such failure in
the client repository's `lib/src/demo/demo_services.dart`, so
adding a project in demo mode shows the warning with no server running.

### Keeping a project's configuration outside the repository (config root)

The Add project dialog has an optional **Config root** field. An absolute path sends
`add_project` with `config_root`, and the project registers with `ignore_mode: external`: its
`VERSION`, `schemas/`, pipelines and installed packs live at that path and no `.artalized/` is
created in the repository. `demo/register.sh` does the same when `ARTALIZED_DEMO_CONFIG_ROOT`
is set to an absolute path (it then omits `ignore_mode`, which the server defaults), and prints
the recorded `config_root`. Demo mode's fake services accept and echo the field with no server.
See [Config root](configuration.md#config-root-config_root).

#### The demo with an external config root

Set `ARTALIZED_DEMO_CONFIG_ROOT` to an absolute path for **both** scripts, so the setup and the
registration agree on one root:

```bash
export ARTALIZED_DEMO_CONFIG_ROOT="$HOME/artalized-demo-config"
./demo/setup.sh --clean
./demo/register.sh
```

- `demo/setup.sh` runs `artalized-engine --config-root <root> deploy` and `install-packs`, and
  copies the demo pipelines, mock workflows, bindings, contracts, nodes and `config.json` into
  `<root>`, and writes `<root>/dependencies.json`. It copies no `llm_model_mapping.json`: the engine
  ships platform default model ids for `haiku`, `sonnet` and `opus`, so the demo resolves every tier
  without a mapping file. It creates no
  `.artalized/` directory in the demo workspace, so it also skips the in-workspace `dev.json` copy
  that lets the CLI discover the server from there; use `ARTALIZED_SERVER_URL` or the
  registered-service record instead. `--clean` removes the workspace but never the root. A
  relative path is refused.
- `demo/register.sh` registers the project with `config_root` set to `<root>` and then registers
  each pipeline from it by its logical `.artalized/pipelines/<name>.yaml` address, which the server
  resolves under the root.
- The repository's own `.artalized/dev.json` (the server's state) is the one `.artalized/` the demo
  keeps; it is outside any project's config root.
- Editor saves, new pipelines and the "copy into workspace" action on a pack pipeline (with its
  bindings) land under `<root>/pipelines/` and `<root>/bindings/`; the workspace stays free of
  `.artalized/`.
- Confirm it from the workspace: `ls -a <workspace>` shows no `.artalized`, and `artalized doctor`
  reports `config-root` as passed with the root and its source (see
  [doctor](doctor.md#config-root)).

Leave the variable unset and the demo behaves as before, with everything under
`<workspace>/.artalized/`.

### Listing a project's registrations (`artalized project pipelines`)

**Purpose**: Shows whether each registration of the demo project can run (`registration`), apart from the
state of its latest run (`status`). No node construct changes.

**Commands**:

```bash
artalized project pipelines <demo-workspace>          # table of name, status, registration, message
artalized project pipelines --json <demo-workspace>   # name, pipeline_config, status and registration of each entry
```

**Expected**: every demo pipeline lists `registration` `ready`; a pipeline run to `failed` still lists `ready`,
and one whose file you move away lists `unresolved` until it is back. See
[Listing a project's registrations](configuration.md#listing-a-projects-registrations-artalized-project-pipelines).

### Registering a repository from the CLI (`artalized project add`, `ai --register`)

**Purpose**: Shows that a git repository can be registered from the terminal, and that `ai` offers
that registration on first use, without a UI step and without writing anything into the
repository. The configuration lives in an external config root,
`~/.artalized/projects/<slug>-<hash>/`. See
[Registering a repository from the CLI](configuration.md#registering-a-repository-from-the-cli).

**Commands**:

```bash
artalized project add [<path>]   # register the git toplevel of <path> (default: the cwd); no pack
artalized project list           # the registered projects: name, id and workspace
ai commit                        # in an unregistered repository: names the repo and packs, asks [y/N]
ai --register commit             # no terminal (scripts, CI): register without asking
```

- **Project ids.** `artalized project list` runs from any directory and prints the name, id and
  workspace of each project (`--json` for scripts). The id is what `artalized allowlist` takes as
  `--project`.
- **User alias.** A user alias makes `ai commit` run in a repository that has no project
  config at all. With this in `~/.artalized/config.toml`, the first `ai commit` in a fresh
  repository registers it, installs the `git-ops` pack and runs `git-ops:commit`. git-ops is
  not bundled with the platform (REQ-PACK-024), so the repository's `.artalized/dependencies.json`
  declares the signed block of a git-ops release (and its `trusted-publishers.json` trusts the
  Artalized publisher) for that install to have an origin to fetch:

  ```toml
  [aliases]
  commit = "git-ops:commit"
  ```

  A project alias of the same name wins silently.
- **Declining.** Answering anything but `y`, or running without a terminal and without
  `--register`, exits with `error[no_project]` and registers nothing.
- **Outside worktree.** `git worktree add ../feature` from a registered repository, then `ai <name>`
  from `../feature`: the server accepts the directory only because its own `git worktree list` of the
  registered repository names it. The run executes in that worktree (`exec_cwd`), the sandbox gains
  read-write access to that worktree alone, and a directory git does not list is refused with
  `invocation_context_unresolved` even when the client claims the repository as its `repo_root`.
- **Sandbox `HOME`.** For a project with an external root the sandbox `HOME` is
  `<config_root>/home/`, so hook caches such as `~/.cache/pre-commit` persist there and never land in
  the repository. The git-ops commit node declares `capabilities.network: true` for hooks that fetch
  on first install, and a commit refused by a hook fails with
  `refused by hook '<name>' (exit code <n>)`.

**Pipelines used**: the first-use run executes the `noop` pack's `noop:test` pipeline, which needs no
LLM. The outside-worktree run executes a two-node context-reporting pipeline the script writes into
the scratch project's config root: its script records the directory and `HOME` it ran with. An
existing demo pipeline is not reused because [terminal-context](../demo/pipelines/terminal-context.yaml)
resolves its script file from the workspace's `.artalized/`, which an externally rooted project does
not have. No pipeline file is added under `demo/pipelines/`.

**No other demo surface changes**: the `add_project` payload is unchanged (the `config_root` field it
already carries is echoed by the Flutter fake services in the client repository's `lib/src/demo/`), so no fake-service
change is needed. `capabilities.network` is an existing node field, so there is no new reference
pipeline in `packs/reference/pipelines/`, and no `NodeType` changed, so `doc/nodes/` is untouched.

**Scripted check**: [demo/scripts/first_use_registration_demo.py](../demo/scripts/first_use_registration_demo.py),
exiting non-zero on any mismatch. It runs the real `artalized` and `ai` console scripts against a
running server, inside scratch repositories and a scratch `HOME` under a temporary directory that it
removes afterward, and it removes the projects it registered. It selects projects by workspace path,
because the server always creates a `home` project. It needs the server's state database, which the
CLI reads to map a worktree back to its repository; `--state-db` defaults to
`~/.artalized/state.db`.

```bash
python3 demo/scripts/first_use_registration_demo.py \
    [--url ws://127.0.0.1:8765] [--session-token <token>] [--state-db ~/.artalized/state.db]
```

1. `artalized project add <repo>` registers the repository; the config root exists; `git status
   --porcelain`, `.git/info/exclude` and `git config --local --list` are unchanged; a path outside
   any repository is refused with an error naming it.
2. With a user alias in the scratch `config.toml`, `ai` without a terminal and without `--register`
   exits with `no_project` and registers nothing; `ai --register noop` registers the repository,
   installs the pack and the run completes.
3. From a `git worktree add` directory outside that repository, the context-reporting run completes
   in the worktree with sandbox `HOME` under the config root, and an unlisted directory is refused.

### Adding a project without tracking .artalized (anonymous registration)

The Add project dialog offers a **Keep .artalized out of version control** checkbox. Ticking it
sends `add_project` with `ignore_mode: local-exclude`, which adds `.artalized/` to the
repository-local git exclude file. Nothing in `.gitignore` or any tracked file changes.
`demo/register.sh` registers the scratch demo workspace this way by default; set
`ARTALIZED_DEMO_IGNORE_MODE=tracked` to opt out. It prints the recorded `ignore_mode` and any
warnings.

Verify from the workspace:

```bash
git rev-parse --git-path info/exclude   # the file that now lists .artalized/
git check-ignore .artalized/            # prints the path when ignored
git status                              # .artalized/ no longer appears
```

- In the offline demo, a workspace path ending in `/already-tracked` simulates a repository that
  already tracks `.artalized/` files, so registration shows the warning.
- If the exclude entry is deleted, `artalized doctor` fails `project-ignore-mode` and
  `artalized doctor --fix` restores it. See [doctor](doctor.md#project-ignore-mode).
- Scope: only `.artalized/` is covered. files such as `.claude/` written by pack deployment
  are not excluded.
- The mode is fixed at registration; no verb switches it afterward. See
  [add project](server-websocket-api.md#add-project).

### Renaming a project

A project's display name can be corrected after registration without touching its workspace path
or any registered pipeline. Each project on the client's Projects page
has a **Rename** button, for the project's owner only — a non-owner caller never sees the
action, and the server refuses a non-owner's `rename_project` request the same way it refuses `add_project`.

- **Rename** (`rename_project`, new): submits a new display name for one project. The server
  persists it through the same `ON CONFLICT(id) DO UPDATE` upsert `add_project` already uses,
  leaving `id`, `workspace_path`, `created_at`, and `owner_id` untouched — only `name` and
  `updated_at` change. Registered pipelines, installed packs, in-flight runs, and allowlist
  entries stay associated with the project: they key on `project.id` / `workspace_path`, never on
  `name`. Renaming to a name already held by another project (`projects.name` is `NOT NULL
  UNIQUE`) is rejected inline, in the dialog's name field, rather than as a generic failure toast.

Try it against the live demo server:

```bash
./demo/launch.sh --no-auth
```

Click **Projects** in the rail, press **Rename** on the demo project, enter a new name, and confirm —
the card updates immediately with no page refresh.

The offline demo (`flutter run -d linux -t lib/main_demo.dart`) exercises the same dialog against
`DemoProjectApiService.renameProject` (client repository: `lib/src/demo/demo_services.dart`): it returns the
demo project with only its name changed, so the rename flow works identically with no server
running.

### Removing a project

A project registered by mistake — wrong folder, abandoned experiment, duplicate entry — can be
withdrawn from Artalized. Each project on the client's Projects page has a
**Remove** button beside **Rename**, for the project's owner only; the server refuses a non-owner's
`remove_project` request the same way it refuses `rename_project`, and `remove_project` sits in
`OWNER_ONLY_VERBS`, so no add-on grant can unlock it.

- **Remove** (`remove_project`, new): deregisters one project. The server deletes the project row
  together with its `allowlist_entries` and every pipeline registered against its workspace path,
  in one transaction, and reports what it cleared — the client states the counts rather than
  merely confirming success.
- **Deregistration, not deletion**: the workspace folder and its files on disk are left untouched,
  and the confirmation dialog says so explicitly so the action cannot be mistaken for a delete.
  Run history (`runs` / `node_runs`) is left in place too: it is audit state, and removing a
  project revokes reach rather than the record of what already happened.
- **Refused while runs are in flight**: a project with any run in `pending`, `running`, or
  `paused` cannot be removed. The refusal names the blocking run(s) so the operator knows what to
  wait for or cancel, and the dialog stays open with the project still listed.

Try it against the live demo server:

```bash
./demo/launch.sh --no-auth
```

Click **Projects** in the rail, press **Remove** on the demo project, read the confirmation (it names the
project and the workspace folder it will leave alone), and confirm — the card disappears immediately with no
page refresh and a snackbar reports what was cleared. Trigger a pipeline first and try again
mid-run to see the refusal path.

The offline demo (`flutter run -d linux -t lib/main_demo.dart`) exercises the same dialog against
`DemoProjectApiService.removeProject` (client repository: `lib/src/demo/demo_services.dart`): the project
leaves the in-memory list and the call reports the same `pipelines_removed` /
`allowlist_entries_removed` shape the live server sends, so the flow works identically with no
server running.

### Repairing a corrupt or outdated workspace

Adding a project whose `.artalized/` directory is missing is handled automatically — the server
deploys it — but a directory that is corrupt (a required generated file is missing) or outdated
(a stale `VERSION` file) used to fail the add outright with a dead-end validation error, leaving
the operator to discover and run the right deploy command themselves. **Add project** now offers
to repair it instead.

- The server rejects such a workspace with `{"type": "error", "code": "invalid_config", "kind":
  "corrupt"|"outdated", "details": ...}` (unchanged — this is a client-only gap). The dialog shows
  the server's `details` reason alongside a **Repair** action rather than a plain error.
- Accepting sends `repair_project_config` for the same workspace path — the same idempotent
  `base_deploy` the missing-directory case already runs — then automatically retries the original
  `add_project` with the name/path the operator already entered, with no re-entry.
- Declining sends neither request: the workspace on disk and the project registry are left
  untouched, and the create-project form stays open.
- If the repair itself fails, that failure is shown; `add_project` is not retried against a
  workspace that is still invalid.

The offline demo (`flutter run -d linux -t lib/main_demo.dart`) simulates a corrupt workspace for
any workspace path ending in `/needs-repair` — enter one as the workspace path (e.g.
`/home/demo/needs-repair`) when adding a project to see the repair prompt, then accept it to watch
the retry complete with no server running (`DemoProjectApiService` in
the client repository's `lib/src/demo/demo_services.dart`).

### Managing packs from the project UI

Before this feature, adding a workflow pack to an existing project meant
hand-editing `.artalized/dependencies.json` or running
`artalized-engine install-packs` from a terminal. The Flutter client now
carries a Packs screen (the Packs destination in the workbench rail) that
lists, installs and removes packs directly -- the CLI path documented above
remains fully supported; the UI is an additional surface, not a replacement.

The screen has two labeled sections, each with the number of entries it
shows in its heading, and one search field above both:

- **Installed (N)** -- the packs the project has in use: at least one pipeline
  registered, or a held pack that ships no pipelines (`state: installed` in
  `list_installed_packs`). Each row shows the pack's own `version` -- which
  revision of the pack this project holds -- the `supported_artalized_version`
  range it runs on, its `description` when its manifest declares one, and how
  many of its pipelines are registered ("N of M pipelines registered"). Only
  an Installed row carries a remove action.
- **Available (N)** -- the packs the project can install or register: bundled
  packs not yet registered, and held packs reported `unregistered`. There is
  no "Unregistered" badge: the section itself carries that state. Every row
  has its own **Install** action, and the section's heading carries the
  labeled **Install third-party pack** action. No pack is in both sections.
- **Install a bundled pack** (`install_packs`, already existed): the Install
  action on an Available row registers the pack's pipelines; the pack moves
  to Installed and its pipelines appear in the project's pipeline list with no
  reload and no server restart. There is no dropdown, bottom sheet or floating
  add button.
- **Install a third-party pack** (`install_third_party_pack`): the labeled
  action in the Available heading opens a form for either an HTTPS artifact
  origin + sha256 digest, or a git URL + a full 40-character pinned ref. The
  server declares the entry to `.artalized/dependencies.json` first, then
  installs it through the same fetch-and-verify path `install-packs` already
  uses for declared dependencies; a failed fetch (unreachable origin, digest
  mismatch, unsupported platform version) rolls the declaration back and
  reports the engine's exact reason in the form rather than a generic
  failure message.
- **Search**: the field filters both sections as you type, case-insensitively,
  by pack name and description, and each heading's count follows the entries
  that match. A pack whose whole name equals the query is the first row, ahead
  of names that merely contain it, so `pack-1` leads `pack-10` and `pack-100`.
  Both sections are lazy lists that build only the rows on screen, so the
  screen stays responsive with thousands of available packs.
- **Remove a pack** (`remove_pack`): the confirmation names the pipelines the
  removal unregisters. The server *retires* them -- never deletes them -- and
  stops their schedules, so they leave the pipeline list but keep their run
  history, and installing the pack again restores the same pipeline ids. A
  bundled (first-party) pack resolves from the platform, so nothing is deleted
  and it moves back to Available; a pack the project installed from a
  third-party origin is deleted from the project and leaves both sections.
  Removal is never refused because a pipeline is registered.

Try it against the live demo server:

```bash
./demo/launch.sh --no-auth
```

Open the demo project's Packs destination: `reference` is registered (it is
first-party and ships the demo's fan-out pipelines) so it is under Installed;
`git-ops` and `github-ops` are Installed packs with a **Verified** signature
from the Artalized publisher (installed from their signed releases,
REQ-PACK-024); the third-party form is ready to declare a local HTTPS or git
origin (stand up a loopback origin to install from, such as
`python3 -m http.server --bind 127.0.0.1`, or a local `git init --bare` repository, without
publishing anything).
Removing `reference` sends it to Available and takes its pipelines out of the
Pipelines list; its row's Install action brings both back. Declaring and
installing a third-party pack, then removing it, shows it leave both sections.

The offline demo (`flutter run -d linux -t lib/main_demo.dart`) exercises the
same screen against
`DemoPacksApiService` (client repository: `lib/src/demo/demo_services.dart`): it seeds
`reference`, `git-ops`, `github-ops`, `acme-tools` and `branch-ops` as
Installed, the first-party `noop` as present but unregistered (so it is
Available -- see *Distinguishing a resolvable-but-unregistered pack* below),
and each pack with a `description`. Removing `reference` or `noop` moves it
back to Available and takes its pipelines out of Demo Project's pipeline list
(installing it brings them back), removing `branch-ops` deletes it, and an
install whose digest/ref does not look plausible is rejected with the same
specific-reason shape a real fetch failure reports. The service accepts a
seeded list of extra available packs
(`DemoPacksApiService(additionalAvailablePacks: ...)`); the integration test
`integration_test/packs_sections_test.dart` (client repository)
seeds 1,000 of them to cover the two sections, a row install, removal and
search, and a second group of its cases reads the server's own captured
frames (`fixtures/packs_sections_wire.json`) through the real WebSocket
client.

### Distinguishing a resolvable-but-unregistered pack

A first-party pack resolves with no install of its bytes at all
(REQ-PLATFORM-031), but its pipelines still have to be registered before any
of them can run -- the two are distinct concerns, and before REQ-BUG-008
conflating them made a resolvable-but-unregistered first-party pack read as
plainly installed. The Packs screen now tells the two states apart by
section: a pack with at least one pipeline shipped and none registered is
listed under Available (REQ-UI-123 replaced the earlier "Unregistered"
badge), and its Install action registers its pipelines in place.

In the offline demo (`flutter run -d linux -t lib/main_demo.dart`), the
seeded `noop` pack starts in this state: open the Packs screen to find it
under Available, then use its Install action to watch it move to Installed
with no server attached.

The same outcome is reachable headlessly, without a UI session, using the
CLI verb this feature also adds:

```bash
artalized pack register --project <project-id> --pack <pack-name>
```

The command returns the server's acknowledgment at once and follows the background registration;
`artalized pack deploy` also moves a git-checkout pack to a commit first (REQ-CLI-038).

See [doc/configuration.md](configuration.md#registering-a-resolvable-packs-pipelines-headlessly)
for the full command reference. No `demo/pipelines/` or `demo/scripts/`
addition accompanies this feature: it introduces no new node construct, and
`demo/register.sh` already registers the demo's packs through the same
`install_packs` call this verb and the row Install action both reach --
there is nothing left for a demo script to add.

### Vendor a fetched pack

A fetched third-party pack (the previous section) is wiped and re-copied on
every `install-packs` run, so a fix applied directly to
`.artalized/packs-fetched/<pack>/` does not survive the next install and
cannot be reviewed or sent back to the pack's origin. Vendoring
(REQ-PLATFORM-037) is the single explicit action that ends that: it moves
the pack into the workspace's authored namespace, drops its origin pin, and
keeps a pristine snapshot of the bytes it was forked from so the divergence
is diffable and a later origin update can be reconciled rather than silently
discarding either side.

Three new CLI commands carry this:

```bash
artalized-engine vendor-pack <workspace> <pack>          # AC-001
artalized-engine pack-diff <workspace> <pack>             # AC-002
artalized-engine pack-vendor-update <workspace> <pack>    # AC-003
```

Run the full walkthrough end to end:

```bash
.venv/bin/python demo/scripts/vendor_pack_demo.py --clean
```

It stands up a scratch workspace and a **local-only** git origin (a
`git init --bare` repository under `.temp/`, never a real remote),
then: publishes a tiny pack, installs it as an ordinary fetched pack, vendors
it, applies a local fix and recovers it with `pack-diff`, then pushes an
upstream fix and reconciles with `pack-vendor-update`. In the shipped
scenario the local fix and the upstream fix touch the same line, so the
reconcile step produces a genuine three-way-merge conflict -- reported with
the same `<<<<<<<`/`=======`/`>>>>>>>` markers `git merge` itself uses, for
the operator to resolve by hand, rather than silently preferring one side.
A file the two sides did not both touch (`manifest.json`'s version bump)
merges cleanly on its own in the same run, so the walkthrough shows both
outcomes.

The script's own docstring explains why steps 2 and 5 (the two steps that
actually fetch from the origin) call the pipeline engine's Python API
directly instead of the `artalized-engine` CLI subprocess: fetching is
deliberately HTTPS-only in production (REQ-PLATFORM-025), with the
local-origin override that the test suite's own `local_git_origins` fixture
uses reproduced here for the same reason and scoped to this process only --
no real network resource is ever touched. `vendor-pack` and `pack-diff` need
no such override and run the unmodified CLI, so what those two steps print
is exactly what an operator would type and see.

No `demo/pipelines/` addition accompanies this feature: vendoring is a
workspace/CLI action with no node construct of its own, the same shape
REQ-PLATFORM-036 (the pack authored/fetched split this depends on) took for
its own neighboring third-party-pack-install section above.

The Packs screen also renders a vendored pack's "Modified" badge
(`PacksScreen.vendoredBadgeKey`, AC-004): the offline demo's `branch-ops`
entry in
`DemoPacksApiService` (client repository: `lib/src/demo/demo_services.dart`) carries
`vendored: true` for exactly this reason, so the badge is visible with no
server attached.

### Shared pack fetch cache

Every workspace that installs a third-party pack fetches, digest-verifies,
and unpacks its own copy -- even when another workspace on the same machine
already fetched and verified the exact same pinned `sha256` or commit SHA a
moment earlier. Measured directly before this feature existed: five simulated worktrees installing one pinned pack
each paid the full fetch, whether over HTTPS or `git clone` through the
extension sandbox. REQ-PLATFORM-040 (`pipeline/artalized_pipeline/pack_cache.
py`) removes the repeat cost with a machine-wide, content-addressed cache
consulted by `pack_sources.fetch_pack` -- the one function every install-time
caller (`install-packs`, `pack-vendor-update`, `vendor-pack`'s status check)
already goes through. A pack whose pinned digest or commit is already cached
is installed from the local copy; a cache miss, a corrupted entry, or an
unwritable cache location all fall back to fetching from the origin exactly
as if the cache did not exist (AC-004) -- populating the cache is a courtesy
to whichever install runs next, never a precondition of the current one.

The cache is consulted at install time only. Pipeline execution reads an
already-installed pack through `pack_resolution.py`, which never imports
`pack_cache` -- no pack file resolves from the cache at run time, preserving
the "Untrusted by Default" boundary between what a workspace was scoped to
and what a fetch is allowed to read (AC-003).

Two new CLI commands make the cache's location discoverable and safe to clear
at any time (AC-005) -- clearing never breaks a workspace, since every
workspace already holds its own installed copy of every pack it uses:

```bash
artalized-engine pack-cache-path     # print the resolved cache location
artalized-engine pack-cache-clear    # delete the entire cache
```

The location resolves from `ARTALIZED_PACK_CACHE` if set, else
`$XDG_CACHE_HOME/artalized/packs`, else `~/.cache/artalized/packs`.

Run the full walkthrough end to end:

```bash
.venv/bin/python demo/scripts/pack_cache_demo.py --clean
```

It stands up a scratch workspace and a **local-only** git origin (a
`git init --bare` repository under `.temp/`, never a real remote), publishes
a tiny pack, then installs the identical pinned commit into three separate
scratch workspaces, recording every `git` subprocess each install dispatches
to prove the cache's effect rather than eyeballing a timing number: workspace
A's install (cold cache) dispatches `git clone` + `git checkout` (2
subprocesses); workspace B's install of the same commit dispatches none --
answered entirely from the cache populated by workspace A. The walkthrough
then runs the real `pack-cache-path` / `pack-cache-clear` CLI commands and
installs a third workspace afterward, which dispatches `git clone` +
`git checkout` again (2 subprocesses) and still succeeds -- proving a cleared
cache falls back to a fetch rather than breaking anything.

No `demo/pipelines/` addition and no Flutter UI change accompany this
feature: it changes no pipeline node construct, and a cache hit is
byte-identical to a fetch, so nothing about installing a pack looks different
from the Packs screen's perspective -- only the CLI's two new discoverability
commands and the install path's speed change, neither of which the offline
demo's `DemoPacksApiService` fake (a scripted fixture, not a real fetch) has
any way to represent.

### Publisher signing

A pack declaration and an add-on manifest can each carry a detached Ed25519
signature attributing it to a named publisher, verified offline against an
operator-managed trust file -- REQ-SECURITY-005's answer to "who published
this, and do I trust them?" for both extension surfaces. Pack verification
runs in `pack_sources.fetch_declared_packs` before any origin is fetched or
unpacked; add-on verification runs in the server's `addon_register` handler
before a manifest is stored. Both call the same
`pipeline/artalized_pipeline/publisher_signing.py` module (mirrored verbatim
into `server/artalized_server/publisher_signing.py`, byte-identity tested,
the same pattern `pack_capabilities.py` already uses), so a pack and an
add-on are refused for exactly the same reasons.

The workspace's own `.artalized/trusted-publishers.json` (absent means accept
unsigned, no trusted publishers) carries the policy:

```json
{
  "version": 1,
  "require_signatures": false,
  "publishers": {
    "acme": {
      "name": "Acme Packs",
      "public_key": "ed25519:<base64 raw 32-byte key>"
    }
  }
}
```

Every origin-bearing pack declaration entry may add `"publisher"` and
`"signature"` (both or neither); an add-on manifest may add a top-level
`"publisher_signature": {"publisher": ..., "signature": ...}`. Verification
resolves to one of three display states, surfaced on every identity surface
(`install-packs` output, `artalized addon list`, the Flutter Packs screen, the
catalog's trust signals):

- **verified** -- a present signature that checks out against a trusted
  publisher's key; shown with the publisher's id and display name.
- **unsigned** -- no signature declared, in a workspace that does not require
  one. Never rendered with a passed-check mark: absence is not a claim.
- **first_party** -- a pack resolved from the platform's own bundled install,
  not a signature claim at all.

A refusal -- before anything is fetched or stored -- carries one of four
stable reason codes: `signature_invalid` (the signature does not verify),
`publisher_not_trusted` (a signature names a publisher the workspace's trust
file does not list), `signature_missing` (the workspace's
`require_signatures` policy demands one and none is present), and
`signature_malformed` (the declared `publisher`/`signature` pair itself is
not well-formed).

Publisher-side tooling lives in `artalized-engine`:

```bash
artalized-engine publisher-keygen --out publisher.key   # generate an Ed25519 keypair
artalized-engine sign-pack --key publisher.key --publisher acme \
  --name sample-pack --git https://github.com/example/sample-pack.git --ref <sha>
artalized-engine sign-addon --key publisher.key --publisher acme \
  --manifest manifest.json --out manifest.signed.json
```

Run the full walkthrough end to end:

```bash
.venv/bin/python demo/scripts/publisher_signing_demo.py --clean
```

It generates a publisher keypair, publishes a tiny pack from a **local-only**
git origin (a `git init --bare` repository under `.temp/`, never a real
remote) and signs its declaration, then installs it into a workspace that
trusts the publisher (verified), installs the same pack unsigned into an
accepting workspace (installs, unsigned) and into a workspace that requires
signatures (refused, `signature_missing`), shows a tampered signature and a
signature from an untrusted publisher both refused before the git origin is
ever reached, and finally signs a demo add-on manifest and shows
`publisher_signing.verify` accepting the genuine manifest and rejecting a
copy with one capability changed after signing.

No `demo/pipelines/` addition and no reference-pack pipeline accompany this
feature: signing is an install/registration-time gate, not a pipeline
construct or a new `NodeType` -- nothing about a pipeline's node graph or
runtime behavior changes.

The Packs screen's verified/unsigned/first-party badges are visible in the
offline demo with no server attached: `DemoPacksApiService` in
`demo_services.dart` (client repository: `lib/src/demo/demo_services.dart`) fixtures one
pack of each status (an `acme-labs`-verified pack, an unsigned fetched pack,
and the always-first-party bundled packs). Launch it directly:

```bash
cd ../artalized-ui && flutter run -d linux -t lib/main_demo.dart
```

### Multi-user write access (mode-gated)

Write access to the agent thread — who may author prompts to the agent — is
enforced server-side and gated by the active auth mode. In `oauth-personal`
mode multi-user write is hardcoded off: only the workspace owner may author,
with no override. In `api-key` mode it is opt-in per server instance, and when
enabled, allowlisted participants with `read-write` access may author prompts.

Three controls make up the feature:

- **Owner identification.** A loopback (localhost) connection is implicitly the
  workspace owner. A non-localhost connection is the owner only when its
  authenticated Google subject matches the server's configured `owner_subject`
  (set in `.artalized/server.json` or via `--owner-subject`). Mutations to the
  allowlist and the multi-user-write toggle are rejected with
  `{"code": "not_authorized"}` for any caller that is neither.

- **Per-project allowlist access level.** Each allowlist entry carries an
  `access` field (`read-only` | `read-write`). New entries default to
  `read-only`. Promote a participant with:

  ```bash
  artalized allowlist set-access participant@example.com --project <pid> --access read-write
  ```

  The access level is surfaced in `artalized allowlist list` (and the
  `list_allowlist` response). Setting access on an absent entry returns
  `{"code": "not_in_allowlist"}`; an invalid level returns
  `{"code": "invalid_access_value"}`.

- **Server-instance-wide multi-user-write toggle.** Controlled with:

  ```bash
  artalized workspace multi-user-write enable
  artalized workspace multi-user-write disable
  artalized workspace multi-user-write status
  ```

  `status` reports `{enabled, active_mode, effective}` where
  `effective = enabled && active_mode == "api-key"`. The toggle carries no
  project id — it is one server-wide setting, distinct from the per-project
  `access` field. In `oauth-personal` mode `enable` still succeeds and persists,
  but the response carries a `warning` that the toggle is unenforced, and
  `status` reports `effective: false` (the mode overrides the toggle).

To exercise the flow end-to-end, run the control-surface demo client and then
drive an actual write as the participant:

```bash
# As the owner: allowlist, enable the toggle, promote to read-write
python demo/scripts/multi_user_write_demo.py \
    --session-token <owner-token> \
    --project <pid> \
    --participant participant@example.com

# As the participant: author a prompt to a paused HITL node and observe the
# acceptance (api-key mode, toggle on, read-write) — then disable the toggle
# and observe the rejection.
python demo/scripts/hitl_client.py \
    --session-token <participant-token> \
    --message "Adding context as a read-write participant."
```

Switching the server to `oauth-personal` and repeating confirms the mode gate:
the toggle calls still succeed (with a warning), but a non-owner's
`hitl.respond.message` is rejected with `not_authorized` regardless of the
allowlist state.

### Governed add-on access (`artalized addon`)

An **add-on** is a third-party client — a separate application, developed in its
own repository — that drives Artalized through the same public WebSocket API the
first-party client uses. Add-ons execute no code on the platform host, so they
are confined not by a sandbox but by what the API will do for them: an
authenticated identity on an allowlist, plus deny-by-default capability grants
scoping which verb classes it may use and on which workspaces.

Admitting an add-on is therefore a data operation on a running server, never a
code change:

```bash
# 1. Admit the identity. It can now connect -- and nothing else.
artalized addon register atlas@addons.example --label "Example Add-on"
artalized addon list

# 2. Scope it. Grants are deny-by-default, so this is the only thing that
#    makes any verb reachable.
artalized addon grant atlas@addons.example --capability read --scope <project-id>
artalized addon grants atlas@addons.example

# 3. Narrow, widen, or cut it off at any time.
artalized addon revoke atlas@addons.example --capability read --scope <project-id>
artalized addon revoke atlas@addons.example            # kill switch: revoke everything
artalized addon unregister atlas@addons.example        # withdraw: drops all grants,
                                                #   terminates its live sessions
                                                #   and stops it connecting at all
artalized addon release atlas@addons.example           # (later, deliberately) hand the
                                                #   identity back to first-party use
```

These properties are worth observing directly:

- **Deny-by-default.** A freshly registered add-on connects successfully and is
  refused every scoped verb with
  `{"code": "not_authorized", "reason": "capability_not_granted"}`. Only
  `logout` and `server.info`, which expose no workspace state, stay reachable.

- **Live revocation.** Grants are read from the store on every request, so a
  revocation lands on the add-on's very next request over the same open
  connection. The session token carries identity only — it encodes no
  capability, verb, or workspace — so there is nothing cached to outlive the
  change and no reconnect or token expiry to wait for. The same holds for the
  allowlist itself: `artalized addon register` confines an identity's already-open
  sessions, and `artalized addon unregister` ends every session of the identity,
  also when the add-on is not connected: open connections lose their subscriptions
  and are closed, and an old session token never works again.

- **Withdrawal only ever reduces reach, across reconnects too.** An add-on
  identity is necessarily also on the account allowlist, so simply forgetting a
  withdrawn add-on would hand it back one reconnect later as an *unconfined*
  first-party user. Instead the server keeps the identity in its add-on
  namespace, marked withdrawn, and refuses it at connect with
  `{"code": "addon_withdrawn"}` — as an add-on and as a user. Re-run the demo
  client after step 9 to see the refusal. Only two explicit operator actions end
  that state: `artalized addon register` (back as a confined add-on, with no grants)
  or `artalized addon release` (back as an ordinary user). The same rule holds inside
  one connection: a socket ever bound to an add-on cannot re-authenticate as a
  first-party principal, so `logout` is not a way out of confinement.

- **Confinement covers events, not only requests.** Server-pushed events reach
  an add-on only while it holds `read` on the event's workspace, so a zero-grant
  add-on observes nothing and revoking a grant stops an established
  `runs.subscribe` stream instead of muting it at disconnect. Ending the session
  with `logout` unregisters those subscriptions outright.

- **A granted workspace is also a filesystem boundary.** The verbs that take a
  path inside a workspace (`pipeline.read`, `pipeline.write`, `review_pipeline`,
  `workspace.browse`) resolve it and refuse anything landing outside the
  workspace root with `{"code": "path_outside_workspace"}`, whether the escape is
  a `..`, an absolute path or a symlink.

- **A grant may also be qualified to one pack (REQ-SERVER-033).** `trigger` on a
  project normally reaches every pipeline registered there, including ones from
  a pack the add-on has nothing to do with. Adding a `pack` to
  `addon_grant_add` narrows it: it then admits only a pipeline installed from
  that pack, and denies both a same-workspace pipeline installed from a
  different pack and a workspace-local pipeline with no pack provenance at
  all — with a distinct `pack_not_covered` reason naming both packs, so the
  operator can tell it apart from a missing capability or a wrong workspace.
  An unqualified grant is unaffected: it still reaches every pipeline in scope,
  exactly as before this qualifier existed. Step 4a demonstrates this against
  the `reference` and `noop` packs both already installed in the demo
  workspace.

- **Parity, not a side door.** Enforcement runs on the same dispatch table the
  first-party client uses, between resolving the handler and invoking it. An
  add-on reaches exactly the handlers a first-party client reaches, and the
  platform-governance verbs (`admin_restart`, `auth_mode.set`, `allowlist_*`,
  `config_show`, `audit_list`, and the `addon_*` verbs themselves) are not
  grantable at all — no grant can unlock them.

Every admitted and rejected add-on request is recorded in the audit trail as
`addon.request_allowed` / `addon.request_denied`, attributable to the acting
identity and naming the verb (`code`), the target workspace
(`requested_resource`), and the decision code (`reason`):

```bash
artalized audit list --json | jq '.entries[] | select(.event_type | startswith("addon."))'

# The decision code has its own field, so the trail filters by reason alone.
artalized audit list --json | jq '.entries[] | select(.reason == "capability_not_granted")'
```

To watch all of it in one pass, run the scripted operator client. It opens an
owner connection and an add-on connection side by side and walks the full
lifecycle — refused connect, deny-by-default, scoped allow, out-of-scope denial,
reading a pack-provided capability over `pack.query` and `pack.subscribe`, live
revocation, ungrantable governance verbs, and the resulting audit rows:

Every gate it shows is derived from the identity the server verified, so it needs
**two distinct verified identities** — one owner, one add-on — present at the
same time. A `--no-auth` server cannot supply them: it issues one shared
anonymous session with no email claim, which can never be classified as an
add-on, so no gate would engage. The client reads `server.info` before its first
step and refuses to run against such a server rather than narrating refusals
that are not happening.

To avoid needing two production accounts, start the server on the **dev
credential path**: authentication stays on, but ID tokens are verified against a
local fixture instead of the real identity provider. `demo/addon-identities.json`
ships two identities for exactly this:

```bash
# Server, workspace and pipelines, all on the fixture identities:
./demo/launch.sh --dev-identities --no-flutter

# Then walk the full lifecycle:
python demo/scripts/addon_capability_demo.py \
    --owner-id-token demo-owner-token \
    --addon-id-token demo-addon-token \
    --addon-identity atlas@addons.example
```

`--project` is optional and defaults to the first registered project. The client
asserts each step's observable and exits non-zero naming the mismatch if the
server did not produce it, so a run that prints all seventeen sections (sixteen
numbered steps plus 4a, the pack-qualified grant) is a run in which every gate
actually engaged.

Sections 5 and 6 are the ecosystem's central claim executed end to end: a
governed add-on reading a capability the **pack** provides — the reference
pack's `branch-graph` and `branch-graph-live` — over the live authenticated
connection, admitted by the very grant that admitted the platform verbs. They are
described in full under
[the reference pack's client-facing capabilities](#client-facing-capabilities-shipped-by-the-reference-pack).
They need the `reference` pack installed in the workspace and that workspace to
be a git repository; `demo/setup.sh` does both, so no step beyond the two commands
above is required.

Sections 13 and 14 walk the public-contract onboarding path from the
[add-on developer guide](addon-developer-guide.md): registering with a manifest
(stored as a request that grants nothing, readable next to the actual grants as
a declared-versus-granted diff) and the registration-issued credential — a
non-interactive, scope-free token presented as `{"type": "auth", "addon_token":
...}` with no identity-provider account behind it. Revoking it
(`artalized addon credential-revoke <identity>`) terminates its sessions and
refuses its next presentation while the registration, manifest and grants stay
intact; re-registering issues a fresh credential.

`--dev-identities` is development-only and guarded accordingly: it is a CLI flag
only (never read from `server.json`), it refuses to bind a non-loopback host, it
refuses to be combined with `--no-auth`, and it is reported in `server.info` as
`dev_identities` so a client can tell that the identities behind a connection
came from a fixture. Against a real deployment, pass two genuine ID tokens with
`--owner-id-token` / `--addon-id-token` instead; nothing else about the run
changes.

#### Declared pack dependencies (sections 15 and 16)

An add-on and the pack serving it are two halves of one product: an add-on that
renders a branch graph is inert without a pack providing `branch-graph`. A
manifest says so in a second, separate array — `pack_dependencies`, in the *pack
capability* vocabulary rather than the grant vocabulary — and the platform
resolves it against the packs actually installed in the workspaces the add-on
is scoped to. The demo's declaring add-on names two: `branch-graph`, which the
`reference` pack serves, and `release-notes`, which nothing installed serves.

What to look for:

- **Section 15 reports on the declaration and grants nothing.** The
  `addon_registered` reply carries a `pack_dependency_report`, and
  `list_addon_grants` immediately after shows zero grants. A declared dependency
  is a prerequisite the platform reports on, never a request it fulfills — no
  authorization path reads the field.
- **Section 15's report evaluates zero workspaces, and says so.** Scope comes
  from the grants the identity holds, and a brand-new add-on holds none, so
  there is no workspace to check yet. The report names the dependencies with an
  empty per-workspace result rather than an empty report, which is why the check
  is re-runnable at all.
- **Section 16 answers the operator's real question.** After a single `read`
  grant on the demo project, `list_addon_pack_dependencies` re-runs the identical
  check and names `reference` as the pack serving `branch-graph`, and reports
  `release-notes` as served by no installed pack — the cue to install one that
  does. No re-registration happens and no credential is minted or rotated.

The same two outcomes are reachable from the CLI against a registered add-on:

```bash
artalized addon pack-dependencies atlas@addons.example
artalized addon pack-dependencies atlas@addons.example --json
```

### Inspecting server configuration and the audit trail (`artalized config` / `artalized audit`)

Two read-only admin verbs let the workspace owner inspect the running server
without mutating anything. Both ride the single `ws://127.0.0.1:8765` channel the
rest of the CLI uses, and each command takes a `--json` flag emitting a
machine-readable form equivalent to its human output — so audit data can be
scripted against without a later migration.

Show the active configuration:

```bash
artalized config show
artalized config show --json
```

`config show` reports the active AI-tool auth mode, the bind address, the
registration policy, the no-auth flag, and one allowlist-count line per project
(the allowlist is per-project, so counts are reported per-project, not as a
single workspace total).

Query the audit trail:

```bash
# All events, oldest first
artalized audit list

# Only events at or after an ISO-8601 instant (backfill bound, not a live tail)
artalized audit list --since 2026-07-01T00:00:00+00:00

# Only events of a given type (e.g. the per-process auth-mode startup marker)
artalized audit list --type auth_mode.startup

# The full payload of one event by id
artalized audit show <event-id>
```

`audit list` is a point-in-time query: `--since` bounds the backfill window and
`--type` filters by exact event type; there is no follow/tail mode in this cut.
The trail is append-only and unbounded, so `audit list` returns the most recent
500 matching events; when older matches are dropped the text mode prints a
truncation notice to stderr (`showing the most recent 500 of N ...`) so the
capped view is never mistaken for the complete set, while `--json` carries the
same signal machine-readably on stdout — the object wraps the entries with
`total`, `limit`, and `truncated` fields so a script can detect the cap without
parsing prose. Narrow the window with `--since`/`--type` to reach older entries.
`audit show` prints every field of a single event. Every `artalized audit` command is
read-only — none mutates the audit trail. The audit store is the single source
of truth: privileged actions such as the `auth_mode.startup` marker and the
agent-thread `write_allowed` / `write_denied` decisions are recorded there, while
human/agent chat lives in its own tables (the earlier two-thread side-channel
model was retired), so `artalized audit` surfaces the security-relevant trail rather
than conversation content.

### Triggering pipelines from the CLI (`artalized run`)

Once the demo workspace is registered, a pipeline can be triggered by name from the
terminal with `artalized run <name>`. The demo's [config.json](../demo/config.json) ships three
project aliases under its `aliases` section as a shortcut:

| Alias | Resolves to |
|-------|-------------|
| `dev` | `example-script` |
| `hitl` | `hitl-dialogue` |
| `c` | `git-ops:commit` |

Aliases are only one of three resolution tiers — see
[Resolving pipeline names](#resolving-pipeline-names-bare-qualified-and-aliased) below for the
bare and qualified forms, which need no configuration at all.

[`cli/pyproject.toml`](../cli/pyproject.toml) registers two console scripts under
`[project.scripts]`: **`artalized`** (the full CLI) and **`ai`**, which is sugar for
`artalized run` — so `ai dev` and `artalized run dev` are equivalent. Neither is on `PATH`
from an activated repo-root virtualenv.

Two things must be true at once, and they pull in different directions:

- **`uv` needs the `cli` project** to resolve the console script.
- **The CLI resolves pipeline names against the current project workspace** (see below), so
  the working directory must be inside the registered workspace — not `cli/`.

Use `uv run --project` to satisfy both, keeping the cwd in the workspace:

```bash
cd "$(python3 -c "import json;print(json.load(open('.artalized/dev.json'))['workspace_path'])")"

uv run --project <repo>/cli artalized run dev             # resolves dev -> reference:example-script, then triggers it
uv run --project <repo>/cli artalized run example-script  # equivalent — the bare name reaches the same pack pipeline
uv run --project <repo>/cli ai dev                        # same thing via the `ai` shorthand
```

The CLI resolves the server endpoint automatically: run from inside the workspace
`demo/launch.sh` started, it discovers the port recorded in that workspace's
`.artalized/dev.json` (see [CLI server URL](configuration.md#cli-server-url)) — no
`~/.artalized/config.toml` entry or other manual wiring step is needed.

The remaining examples in this section abbreviate the invocation to `artalized run <name>` for
readability; each requires the same `uv run --project <repo>/cli` prefix and workspace cwd (or an
`artalized` binary otherwise placed on `PATH`).

`artalized run` resolves the name against the pipelines registered for the **current project
workspace** the connected server has registered. Inside a git repository that is neither
registered nor holds an in-repo `.artalized/`, `ai` first offers to register it and otherwise fails
with `error[no_project]: no Artalized project at <cwd>`; with no server reachable it reports
`error[connection_failed]` (see
[Registering a repository from the CLI](#registering-a-repository-from-the-cli-artalized-project-add-ai---register)).
A name that is not registered in that workspace fails with the available pipeline names listed.

After triggering, the command **blocks until the run reaches a terminal state** by default
(*attached* mode — see [Detaching a run](#detaching-a-run---detach-and-the-runs-verb) for the
alternative): it subscribes to the triggered run's event stream at **run scope** (using the
returned run id), prints each node-run transition as it arrives, and prints the final
`run <id> <status>` line. Run scope is the tier that emits node-run transitions, and the
server replays the run's current run-level and node-level state the moment the
subscription lands — so a fast pipeline that already reached its terminal state before the
subscription was established is still reported correctly instead of hanging. The exit code
mirrors the terminal status — `0` for `completed`, non-zero for `failed`, `cancelled` or `incomplete` —
so `artalized run` composes in shell scripts and CI:

```bash
artalized run dev && echo "pipeline succeeded"
```

Each progress line uses the node's display label (its `label:`, not the internal id). A
node may additionally emit concise **headlines** — either a declarative `headline:` field
on the node (interpolated like `input:` values and emitted when the node starts) or lines
the running process appends to the file the engine exposes via `ARTALIZED_HEADLINE_FILE`.
Headlines travel as a distinct `headline` stream on the node output chunk channel, so the
CLI renders them inline with the node's status transitions:

```bash
artalized run example-headline
# resolved example-headline -> example-headline
# triggered example-headline (run <id>)
#   Announce start: running
#   Announce start: Preparing reference-demo
#   Announce start: completed
#   Stepwise work: running
#   Stepwise work: step 1 of 2
#   Stepwise work: step 2 of 2
#   Stepwise work: completed
# run <id> completed
```

The **run result** is the output of the node(s) marked `result: true` that the run actually
traversed, falling back to the traversed sink nodes when no node is marked (so existing
pipelines need no editing). It is read back from the run's already-persisted state
(`runs.get`), not from a new server stream; `artalized run` ends with the run's status and
`artalized runs output` prints the result:

```bash
artalized run example-result
# ...node progress...
# run <id> completed
artalized runs output <id>
# [example-result] run result — one concise summary line
```

A run whose pipeline declares a deciding node (`delivery_verdict:`, REQ-PIPELINE-112) and whose
verdict fails ends in the terminal `incomplete` status instead of `completed`: every node ran
without an error, but the node that decides delivery reported that the work did not meet its bar.
`artalized run` exits non-zero, `artalized runs status <run_id>` prints the node and its reason,
and `--json` carries them as `status` and `failure_reason` (`failure_kind` is `verdict_failed`):

```bash
artalized run example-delivery-verdict
# ...node progress...
# run <id> incomplete (gate: open-feedback: 2 open findings remain)

artalized runs status <run_id>
# run <id> incomplete (gate: open-feedback: 2 open findings remain)
#   Definition-of-done gate: completed
#   Report: completed
```

A failed or cancelled run prints a **failure block** instead, assembled in a fixed
precedence that is never blank: the failing node's recorded failure reason, else its
captured output, else the run-level failure reason with its configuration-versus-runtime
classification, else an explicit statement that no output was captured naming the failing
node, its status, and the run id. A cancelled run also states whether the cancellation
came from a signal (this terminal's Ctrl-C) or a server-side `runs.cancel`.

Real-time forwarding of node subprocess stdout/stderr (as opposed to node *state*
transitions, headlines, and the final result block) is not yet wired up; it depends on
server-side subprocess streaming which is still pending.

#### Answering HITL prompts inline (`artalized run hitl`)

When the blocking run reaches an interactive node (`interactive: true` on a script or agent
node), the terminal becomes the interaction surface — no browser or separate client needed.
`artalized run` detects the pause over its run subscription (the `hitl.pending` broadcast), fetches
the full prompt, prints it to stdout, and reads the human's reply from stdin:

```bash
artalized run hitl
# resolved hitl -> hitl-dialogue (project alias)
# triggered hitl-dialogue (run <id>)
#   Gathering trip destination: waiting for you
# [Gathering trip destination] Where would you like to go this weekend? (mountains, beach, city, countryside, etc.)
mountains
#   Gathering trip destination: running
#   Gathering activity preferences: waiting for you
# [Gathering activity preferences] What activities do you enjoy? (hiking, food, museums, relaxation, nightlife, etc.)
hiking
# run <id> completed
```

Each prompt is printed and awaited in turn. The typed line is submitted under the two-message
HITL contract — sent as `hitl.respond.message` (the conversational turn) and then finalized
with `hitl.respond.accept`, which resumes the node and the run continues downstream. Because
the dialogue is driven over stdin, `artalized run` composes with piped input for scripted runs:

```bash
printf 'mountains\nhiking\n' | artalized run hitl
```

This is the terminal-native counterpart to [`hitl_client.py`](#hitl-demo-client-demoscriptshitl_clientpy),
which drives the same contract over its own WebSocket connection (useful for simulating a
second participant or an unattended responder).

#### Cancelling a blocking run (Ctrl-C)

If you interrupt `artalized run` with Ctrl-C (SIGINT) — or the process receives SIGTERM — while it is
blocking on a run, the CLI sends the server's `runs.cancel` message for that run rather than
leaving it orphaned:

```bash
artalized run hitl
# [Gathering trip destination] Where would you like to go this weekend? ...
# ^C
# run <id> cancelled
```

`runs.cancel` (a verb in the `runs.*` namespace taking `run_id` + `project_id`) tears the run
down completely: it terminates the spawned pipeline subprocess so no orphaned engine keeps
polling and minting fresh prompts, transitions the run to the terminal `cancelled` status, and
closes any open HITL turn — so nothing is left dangling — then acks with `runs.cancel_ok`.
`artalized run` exits non-zero after the ack. The cancel is honored even when the CLI is parked
mid-prompt awaiting input: the blocking stdin read is interrupted, so the late keystrokes are
never submitted. An unknown run id returns `not_found`; an already-terminal run is a no-op
success, so a Ctrl-C that races the natural completion still exits cleanly.

#### Detaching a run (`--detach` and the `runs` verb)

A long pipeline does not need your terminal. `--detach` (`-d`) submits the run, prints its id,
and returns immediately; the engine runs server-side regardless of whether a client is attached,
so nothing is abandoned:

```bash
artalized run dev --detach
# resolved dev -> example-script
# triggered example-script (run <id>)
# run <id> detached; re-attach with: artalized runs attach <id>
```

Come back to it whenever you like, through the `runs` verb:

```bash
artalized runs status <id>          # where is it right now? returns immediately
artalized runs status <id> --json   # the same answer as the full runs.get record
artalized runs attach <id>          # block until it ends, printing node progress
artalized runs attach <id> --quiet  # block without the per-node progress lines
```

`runs status --json` follows the same machine-readable convention as `config show --json` and
`audit list --json`: it prints the run record — run status, failure reason, and every node
run with its status, timestamps, and output — so a detached run can be polled from a script.

A node the Agent Watchdog recovered with a proven repair also gets an `integration:` line beneath
it (`started run <id> (<pipeline>)`, `starting (<pipeline>)` or `not started (<pipeline>) - <reason>`)
when its watchdog block names an integration pipeline (REQ-PIPELINE-123).

`runs attach` behaves exactly as attached mode does — same progress output, same inline HITL
handling, same exit codes — because both run the same attachment code. That is what makes
detaching an interactive pipeline safe: the run pauses at its gate and waits, and you answer it
either in the UI or from a re-attached terminal.

```bash
artalized run hitl --detach
# warning: pipeline 'hitl-dialogue' is interactive; a detached run will pause
# server-side at its human-input gate and must be answered in the UI or via
# `artalized runs attach <run-id>`
# triggered hitl-dialogue (run <id>)

artalized runs attach <id>
# [Gathering trip destination] Where would you like to go this weekend? ...
```

The warning informs; it never blocks the run and never changes the exit code. The server derives
the `interactive` trait from the pipeline's own nodes (including any it invokes as a subpipeline)
and reports it on the `pipeline.scan_inputs` response the CLI already fetches before triggering.

The exit codes differ by mode, deliberately. Attached mode and `runs attach` map the run's
terminal state to the exit code; detached mode exits `0` once the submission is acknowledged, and
non-zero only when the submission itself failed — a detached run that later fails still exited
`0`, because submitting it is what succeeded.

The default mode is attached, and is configurable per project (`.artalized/config.json`,
`cli.default_run_mode`) and per user (`~/.artalized/config.toml`, `[cli] default_run_mode`), with
the flag always winning. See
[doc/configuration.md](configuration.md#run-mode-default_run_mode) for the resolution order.

Alias configuration is validated when the CLI loads the config (fail-fast): an alias that
shadows a built-in verb (`allowlist`, `server`, `run`, `runs`), a duplicate / conflicting short
name, or a malformed reference target is rejected before any server contact. Note that `attach`
and `status` are *not* reserved — grouping them under `runs` keeps both available as pipeline
aliases. See [doc/configuration.md](configuration.md#pipeline-name-resolution-configjson) for the
full format and validation rules.

#### Resolving pipeline names (bare, qualified and aliased)

The demo workspace registers pipelines from three sources at once, which is what makes the
resolution tiers demonstrable: its own pipelines under `.artalized/pipelines/`, the `reference`
pack's single-construct examples, and the `git-ops` pack's `commit` / `rebase` /
`optimize` pipelines. Every registered pipeline is addressable, and the CLI states which
tier answered:

```bash
artalized run commit                # resolved commit -> git-ops:commit (pack git-ops)
artalized run git-ops:commit        # resolved git-ops:commit -> git-ops:commit (pack git-ops)
artalized run c                     # resolved c -> git-ops:commit (project alias)
artalized run development              # resolved development -> development (user-owned)
```

The first two lines carry the point: `commit` is typable **bare**, with no `aliases` entry
for it anywhere in [demo/config.json](../demo/config.json) — installing the pack was enough. The
qualified `git-ops:commit` reaches the identical pipeline and keeps doing so even if a
project pipeline or another pack later claims the bare name. The `c` alias exists only to show
arbitrary shortening; deleting it costs nothing but the two keystrokes.

To see the whole picture without triggering anything, ask the demo helper which tokens the
workspace accepts:

```bash
python demo/scripts/pipeline_names.py --no-auth
# REFERENCE                 OWNER            ALIASES
# development               user-owned       -
# hitl-dialogue             user-owned       hitl
# reference:example-script  pack reference   dev
# git-ops:commit            pack git-ops     c
# ... (one row per registered pipeline; abridged here)
```

Rows are ordered by the REFERENCE column and each column is widened to its longest value, so
the real listing is wider than this abridged excerpt — every registered pipeline is a row.

Each alias is replayed through the same resolver and listed on the one row it actually reaches,
so the ALIASES column can never claim a token `ai <alias>` would not accept: an alias to a bare
name shadowed by a user-owned pipeline appears only on that pipeline's row, and an alias to a
bare name two packs both ship appears on neither — it is printed below the table as a
`note: alias 'd' -> 'deploy' addresses no pipeline (ambiguous_pipeline_name)` line instead.

The same script resolves a single token, printing exactly what `ai <token>` would print:

```bash
python demo/scripts/pipeline_names.py --no-auth --resolve commit
# resolved commit -> git-ops:commit (pack git-ops)
```

[`pipeline_names.py`](../demo/scripts/pipeline_names.py) imports the CLI's resolver rather than
re-implementing it, so the demo can never disagree with what `ai` actually does. The offline
demo mode mirrors this too: its fake pipeline list carries the `git-ops` pack's `commit`
alongside the `reference` pack's examples, so the "Available pipelines" view shows the same
two-pack workspace the resolution tiers are described against.

A bare name shipped by two installed packs resolves to neither. The CLI fails fast and names
both, instead of silently picking whichever the server listed first:

```
error[ambiguous_pipeline_name]: pipeline 'deploy' is registered by more than one installed pack (alpha, beta); qualify the reference as one of: alpha:deploy, beta:deploy
```

A pipeline in the project's own `.artalized/pipelines/` outranks a same-named pack pipeline for
the bare name, and the pack's stays reachable as `<pack>:<name>` — so shadowing never makes
anything unaddressable.

### HITL demo client (`demo/scripts/hitl_client.py`)

`hitl_client.py` is a command-line script for interacting with paused HITL
nodes over the WebSocket API. It implements the two-message HITL protocol
introduced by REQ-SERVER-021:

| Mode | Flag | Message sent | Effect |
|------|------|--------------|--------|
| **Mid-dialogue** | `--message <text>` | `hitl.respond.message` | Sends conversational text; node stays paused; message persisted in the node's single thread |
| **Finalizing accept** | _(omit `--message`)_ | `hitl.respond.accept` | Resolves the HITL item; node transitions to running; pipeline resumes |

Usage:

```bash
# Send a mid-dialogue message without unblocking the node
python demo/scripts/hitl_client.py \
    --session-token <token> \
    --message "Please clarify option A before I accept."

# Accept (finalise) — unblocks the node and resumes the pipeline
python demo/scripts/hitl_client.py \
    --session-token <token>

# Answer a structured choice block (REQ-SERVER-009) and finalise, e.g. the
# hitl-dialogue demo's ask_travel_mode turn
python demo/scripts/hitl_client.py \
    --session-token <token> \
    --choice driving
```

The client waits for a `hitl.pending` push, fetches the full prompt via
`hitl.get`, then sends either `hitl.respond.message` or `hitl.respond.accept`
depending on the flag. Both request types require a `turn_index` field matching
the value returned in the preceding `hitl.get_chunk` response — this is captured
automatically from the chunks. The server acknowledges with `hitl.respond.message_ok`
or `hitl.respond.accept_ok` respectively.

If the fetched turn's final chunk carries a `content_blocks` array
(REQ-SERVER-009), the client prints any `choice` block's labeled options
before sending its response. Pass `--choice <value>` to attach a
`selected_choice` field to the outgoing `hitl.respond.message` or
`hitl.respond.accept` call; the server validates it against the offered
options and returns `invalid_choice` on a mismatch.

---

### Review-decision demo client (`demo/scripts/review_client.py`)

`review_client.py` drives a `type: review` node's approve/reject decision
(REQ-PIPELINE-051) over the WebSocket API — the headless counterpart to the
Flutter client's review decision panel (AC-005/AC-006). Distinct from
`hitl_client.py`: a review decision is a closed enum sent via
`hitl.review.decide`, never `hitl.respond.message` / `hitl.respond.accept`.

Usage:

```bash
# Reject the reviewed patch with feedback -- the producer re-runs and a
# fresh review turn opens on the revised output
python demo/scripts/review_client.py \
    --session-token <token> \
    --decision rejected \
    --feedback "please also handle the empty-username case"

# Run it again to approve the revised patch -- the run proceeds downstream
python demo/scripts/review_client.py \
    --session-token <token> \
    --decision approved

# Or approve with your own edit in one decision -- no rejection, no producer
# re-run; `draft_patch` declares a typed `output` key, so the edit is a JSON
# object
python demo/scripts/review_client.py \
    --session-token <token> \
    --decision approved \
    --edited-output '{"output": "patch v3 -- hand-edited by the reviewer"}'

# Or, for a producer that declares a decision form (REQ-PIPELINE-129), approve
# with per-row edits -- one --row per edited field
python demo/scripts/review_client.py \
    --session-token <token> \
    --decision approved \
    --row 0:decision=swap \
    --row 2:comment="no eggs left"
```

The client waits for a `hitl.pending` push, fetches the open turn via
`hitl.get`, prints the `review` content block's `producer_node_id`,
`in_band_output`, and `out_of_band_paths`, then sends `hitl.review.decide`.
`--feedback` is required when `--decision` is `rejected` — both the client
and the server refuse a feedback-less rejection, since that feedback is the
input the engine injects into the reviewed producer node's re-run.
`--edited-output` (REQ-SERVER-041) is valid only with `--decision approved`:
the value is a JSON object when the producer declares a typed output schema
(the review block's `output_schema`) and plain text otherwise, and the server
refuses one that fails validation as `invalid_edited_output`.
`--row INDEX:KEY=VALUE` (REQ-PIPELINE-129) is repeatable, valid only with
`--decision approved` and mutually exclusive with `--edited-output`: it edits
one field of one row of a producer's decision form. `KEY` must be the form's
choice key or one of its text fields and a choice must be in the form's choice
set; the client refuses anything else locally, applies the edits to the
producer's typed output and sends the whole typed output as `edited_output`.
See [review-gate](#review-gate) and [decision-form](#decision-form) below for
the demo pipelines this drives.

---

## Node identity (short ID + `uuid:` sibling)

Every demo and pack pipeline uses the
REQ-PIPELINE-029 schema: each node's dict key is an author-chosen short ID
(lower-snake-case, max 64 chars, matching `^[a-z][a-z0-9_]*$`) and the body
carries a sibling `uuid:` v4 field that the engine uses as the persisted
storage key.

```yaml
# excerpt from demo/pipelines/development.yaml
nodes:
  analyse:
    uuid: f75393ba-c73a-4fe6-918a-5edeb1b8d331
    type: agent
    contract: analyse
    model: haiku
    input:
      text: "${nodes.describe.output}"
```

**What to look for**:

- `${nodes.<short-id>.output}` expressions reference the dict key (short
  ID), not the UUID. Authors rename `analyse → review` by editing only the
  short ID; the `uuid:` value is left alone.
- The engine persists `engine_node_executions.node_id` and
  `node_runs.node_id` as the UUID. The short ID is recorded alongside in
  the `short_id` column for human-readable surfaces (run monitor UI, log
  lines, `node_run_state_changed` event payloads).
- Resume after rename: kill a run mid-flight, rename a downstream node's
  short ID in the YAML, re-trigger the pipeline. The engine joins the
  already-completed upstream by UUID and skips it, so the renamed
  downstream picks up the persisted output without re-execution.

**Registration enforces** (any violation rejects the pipeline with a
structured error envelope):

| Rule | Failure mode |
|---|---|
| Dict key matches `^[a-z][a-z0-9_]*$`, max 64 chars | UUID-as-dict-key, kebab-case, leading digit, or over-length keys rejected |
| Short IDs unique within one pipeline | Duplicate short ID rejected with a `duplicate key '<id>'` error naming the YAML line |
| Short ID is not a reserved word | `pipeline`, `nodes`, `item`, `start`, `end` rejected (they collide with the `${...}` expression grammar) |

The reserved-word list isolates the node namespace from the variable-scope
grammar so `${nodes.start.output}` (or any other top-level scope) is never
ambiguous between "the node named `start`" and "the scope keyword".

### Editor default names from the YAML map key

Nodes that carry no explicit `name:` field — legacy pipelines predating the
field, and the shipped pipelines that key their nodes by intent (the reference
pack's fan-out examples and the single-node `sub-validate` sub-pipeline) —
inherit their **YAML map key** as the editor display name when opened in the
Flutter editor, rather than a synthetic `Type #N` label. Opening
[example-fan-out-static.yaml](../packs/reference/pipelines/example-fan-out-static.yaml),
[example-fan-out-dynamic.yaml](../packs/reference/pipelines/example-fan-out-dynamic.yaml),
and [sub-validate.yaml](../demo/pipelines/sub-validate.yaml) in the editor
therefore shows the author's keys `begin`, `regions`, `sync`, `producer`, and
`check` on the canvas, preserving the semantic intent the original author wrote
instead of displaying `Fan-out #2` / `Merge #3` / `Script #4`.

The synthetic `Type #N` default is retained as the fallback only when the map
key carries no display value: an empty or whitespace-only key, or a key that is
itself a UUID v4. An all-numeric key (a node keyed `1`) is treated as
human-readable and kept as-is.

---

## development

**Purpose**: Single reference pipeline that exercises every Artalized node
type. New contributors run this one first to see every primitive end-to-end.
Ships a sibling `development.context.md` — the run-level overview a
`context: shared` node in this chain would load once, at the first LLM call
(see `doc/artifacts.md`'s naming table, and `example-shared-session` in the
Reference Pack section below for a pipeline that actually declares
`context: shared`).

**Topology**:

```text
[start:main] --> [describe] --> [analyse] --> [validate] --+--> [sub-check]
                  (hitl,text)                  (outputs)   |    (validated)
                                                           +- - > [notify-fail]
                                                                (default: validation_failed)

              [approve] --> [review] --> [decide] ----+----> [build]
              (hitl,choice)                            |
                                                       +----> [notify]
```

**Nodes**:

- `start` (`start`) — manual trigger entry point. The `run_lane: main` field
  declares the run identity used in the state store.
- `describe` (`script`, `interactive: true`) — first interactive gate. The
  script writes a `text`-type dialog prompt to `ARTALIZED_DIALOG_DIR` and
  waits for the human to type a one-line description. Demonstrates the
  REQ-PIPELINE-027 dialog-channel protocol; the engine surfaces the pause
  as a `hitl_items` row and transitions the node-run to `hitl_needed`.
- `analyse` (`workflow`, skill `noop:echo`) — LLM-backed analysis stage. In
  the demo it echoes the upstream HITL value; in a real workflow this would
  invoke Claude (or the configured AI tool) with a prompt. Declares a
  `headline:` field ("Analysing the described change for
  `${pipeline.environment}`"), emitted on the node's output chunk channel
  when it starts — `artalized run` renders it as the node's live progress
  line; the UI thread transcript ignores it.
- `validate` (`script`) — deterministic Python step. Demonstrates the
  `script` node type with a local file reference AND REQ-PIPELINE-020
  multi-output routing: the node's `outputs:` block declares
  `mode: return_code` with the integer-literal pattern `"0": validated`
  and `default: validation_failed`, so exit-code 0 routes downstream to
  `sub-check` and any non-zero exit routes to `notify-fail` — eliminating
  the need for a dedicated agent_router node. Integer-literal keys are matched
  first by the runner (the reserved words `success`/`failure` are a
  fallback shortcut for the 0 / non-zero buckets), so the integer form is
  the more general teaching example. The pipeline editor (REQ-UI-023)
  authors this block through the property panel's Outputs section and
  renders each declared channel as a labeled outgoing edge (dashed stroke
  for the default fallback).
- `notify-fail` (`script`) — runs only when `validate.validation_failed`
  fires (exit code non-zero). Demonstrates the dashed default edge from
  `validate`.
- `sub-check` (`pipeline`) — nested pipeline invocation. Runs
  [sub-validate.yaml](../demo/pipelines/sub-validate.yaml) as a subpipeline
  across an explicit I/O boundary (REQ-PIPELINE-030). Its `inputs:` block is
  the only channel through which parent state crosses into the sub-run and
  shows all three accepted forms — an upstream node reference
  (`analysis: "${nodes.analyse.output}"`), a parent variable reference
  (`environment: "${pipeline.environment}"`), and the longhand optional form
  (`strictness: {default: "normal"}`). In return, the subpipeline's declared
  `outputs:` are the only values that come back: the downstream approval gate
  reads `${nodes.sub_check.verdict}`, not a bare terminal blob.
- `approve` (`script`, `interactive: true`) — second interactive gate. The
  script writes a `choice`-type dialog prompt (yes/no) to `ARTALIZED_DIALOG_DIR`
  and waits for the human's approval decision. Demonstrates the REQ-PIPELINE-027
  dialog-channel protocol with a `choice` type.
- `review` (`workflow`) — a second LLM-backed stage downstream of the
  approval gate.
- `decide` (`agent_router`) — conditional branching. The `agent_router` node's output
  channels (`approved`, `rejected`) drive the two downstream branches.
  Its `additional_context` uses `${pipeline.environment}` to surface the
  deployment target to the LLM at decision time — demonstrating
  pipeline-scope variable interpolation inside `additional_context`.
- `build` (`script`) — runs only when `decide.approved` fires. Marked
  `result: true` and emits runtime headlines ("Compiling sources",
  "Packaging artifacts") by appending to `$ARTALIZED_HEADLINE_FILE` from
  [build.py](../demo/scripts/build.py).
- `notify` (`script`) — runs only when `decide.rejected` fires. Marked
  `result: true`.

All three terminal sinks (`build`, `notify`, `notify-fail`) carry
`result: true` — one mark per terminal path is the expected shape, and at
most one path is traversed per run. Whichever sink the run traverses
supplies the run's result, which `artalized runs output <run-id>` prints.

**What to look for**:

- The top-level `variables:` block declares `environment: "production"`.
  The `decide` node's `additional_context` references `${pipeline.environment}`;
  the engine resolves this before invocation so the LLM sees the plain
  value "production" without any template syntax. This is the canonical
  demo for pipeline-scope variable interpolation (REQ-PIPELINE-028 AC-001,
  AC-002, AC-007).
- The UI's run-detail screen renders the full DAG. Each HITL node shows a
  badge until the user submits a value through the launcher (REQ-UI-015,
  extended by REQ-UI-034). Before a run starts the launcher calls
  `pipeline.scan_inputs` (REQ-SERVER-019) and renders a unified form over
  all returned `InputDescriptor` items: `text`, `choice`, `number`, and
  `boolean` fields map to editable controls; a `branch` field renders a
  type-to-filter autocomplete populated from the workspace's local branches
  (the launcher calls `branches.list`, falling back to free text when the
  workspace is not a git repo); `dynamic: true` descriptors appear as
  read-only info rows. The demo build surfaces six representative descriptors
  (Topic choice, Notes text, Max-iterations number, Dry-run boolean,
  Source-branch branch, Review dynamic) via `DemoPipelineLauncherApiService`.
  Last-supplied values are persisted per project+pipeline via
  `shared_preferences` and pre-filled on relaunch. An empty descriptor list
  skips the form and triggers immediately. The same launcher is reached from
  the run-monitor Run button, so a pipeline with required inputs (e.g.
  optimize's `source_branch`) collects them before triggering instead of
  failing with a missing-input error.
  Mid-run HITL pauses surface directly in the monitor: selecting the paused
  node in the right panel reveals the streamed prompt above an inline input
  area (multi-line TextField + Submit) pinned at the bottom of the panel.
  Tapping the node-card "Provide Input" button is a focus shortcut — it
  selects the node, scrolls the right panel to the inline input, and focuses
  the TextField — the editor route is never left (REQ-UI-044).
- `auto_start: false` keeps the run manual: registration happens when the demo
  is set up; the user explicitly triggers a run from the UI.
- Selecting any completed node in the right panel shows that node's captured
  execution output, not a generic placeholder: a plain script node shows its
  stdout/stderr; a *routing* script node like `validate` (one with an
  `outputs:` block) shows its real stdout/stderr too, plus a "Routed to:"
  line naming the channel it matched (`validated` / `validation_failed`) —
  the matched channel key is never mislabeled as the script's stdout; an
  agent node shows its produced transcript; and the `decide` agent_router node shows
  the branch it selected together with the criteria it evaluated. A node that
  genuinely produced no output states so explicitly.
  The engine persists each node's output per run, the server returns it via
  `runs.get`, and the monitor renders it — so the output is visible for a
  completed/historical run, not only while a node is streaming live
  (REQ-PIPELINE-057). This is the success-path complement to the failure-reason
  surfacing (REQ-PIPELINE-056); together they make a run fully observable.
  Output rendering is robust to a node's storage id: a node that declares a
  `uuid:` sibling stores its `node_runs` row under that UUID while the DAG keys
  it by the short id (or vice-versa for a stale snapshot), and the monitor
  resolves the captured output under either id, so a completed node like
  `summarize` always shows its persisted text rather than "This node produced no
  output." A completed *interactive* agent node shows its finished conversation
  read-only — it never reverts to a "Loading prompt…" placeholder with a stray
  answer box after it has resumed. Each node card is titled by its configured
  `label:` (for example "Summarize Optimization"), not a generic "Script #N",
  and its status badge stays anchored to the card at every zoom level
  (REQ-UI-058).
  A finished run also reads correctly along the branch that was *not* taken:
  when optimize's approval routing auto-resolves via the merge
  convergence, the bypassed nodes (`Approval Gate`, `Discard on Rejection`)
  never execute. Rather than sitting on a permanent "pending", those nodes
  render as a distinct grayed-out **Skipped** state, and selecting one shows a
  read-only "Node skipped" card — never a live answer/Send box or a stuck
  "Loading prompt…" (the bypassed gate never ran, so there is nothing to
  answer). Every completed node — including those that produced output — shows
  a completion header (status, Duration, Exit code for scripts, and a
  per-kind resource line) above its output, so a completed script's success
  and timing are visible alongside its stdout. An agent node's detail pane is
  a structured execution summary: the node identity header plus a framed
  **Final result** section wrapping the (pretty-printed) result, rather than a
  bare blob. A converge-form merge surfaces the resolving branch's
  pass-through output (naming the source branch) instead of only "All branches
  synchronized."; a pure sync-barrier merge, which has no output, still shows
  the synchronization state (REQ-UI-058 second review round).

---

## sub-validate

**Purpose**: A subpipeline target. Invoked by the `sub-check` node in
[development.yaml](../demo/pipelines/development.yaml); not user-invocable
on its own. Demonstrates the REQ-PIPELINE-010 nested-pipeline contract, the
REQ-PIPELINE-016 `user_invocable: false` launcher flag, and the
REQ-PIPELINE-030 subpipeline I/O boundary.

**Topology**:

```text
[check]
```

**Nodes**:

- `check` (`script`) — simulated static-analysis step (`validate.py`). Its
  `input:` map reads four names, each from a different side of the boundary:
  `analysis` and `environment` are bound by the parent's call site,
  `strictness` falls back to the call site's declared default, and `analyser`
  is this pipeline's own `variables:` entry.
  Because that `input:` map declares more than one parameter, the engine pipes
  the **whole resolved map as a JSON object on stdin** rather than the raw
  upstream blob (the single-passthrough form `development.yaml`'s own
  `validate` node uses). `validate.py` handles both, discriminating on the
  declared parameter surface rather than on "is stdin JSON": stdin is a resolved
  input map only when it is an object carrying the `analysis` parameter.
  The distinction matters because the raw blob is usually JSON too —
  `development.yaml`'s `validate` reads the `analyse` agent node's captured
  stdout, and that contract declares a typed `analysis_report` output, so the
  blob is an object in every binding profile. On the map form the script reads
  the four names explicitly and prints a one-line verdict — which is what the
  parent reads back as `${nodes.sub_check.verdict}`, not a dump of the input
  envelope; on the raw form it reports the upstream size and echoes the blob.

**What to look for**:

- `user_invocable: false` hides this pipeline from the UI's default
  launcher list (REQ-UI-014). It is still registerable and triggerable
  via the WebSocket API; the flag is a UI affordance, not an
  authorization gate.
- Triggered transparently when the parent pipeline reaches `sub-check`.
- The run scope is isolated. `environment` is declared as a variable in the
  parent too, but it reaches this pipeline only because `sub-check` passes it
  explicitly — there is no ambient inheritance of the parent's
  `${pipeline.*}` or `${nodes.*}`.
- The `outputs:` block declares `verdict` as the single return value. The
  parent reads it as `${nodes.sub_check.verdict}`; every other key in this
  sub-run's scope stays private, and a parent reference to an undeclared key
  is rejected at registration rather than resolving to nothing mid-run.
- The boundary isolates the **variable scope, not the run**. `check` is a node of
  the same run as the parent's nodes: its `node_runs` row appears in the parent
  run's node list, its output chunks and HITL/chat threads are addressable on
  that run, and the `runs.get` payload resolves its inputs through the scope it
  recorded — the four names above with the values the boundary supplied. A
  run's binding profile reaches this pipeline too — see "How
  the binding layer resolves at startup".
- It is **not** a node of the parent's DAG, though. The parent's monitor renders
  only the invoking pipeline's own nodes — `sub-check` shows the invocation's
  state, and `check` never appears as a node on that canvas nor repaints one.
  Every row carries `variable_scope` to say which side it is on
  (REQ-PIPELINE-030 AC-010): the invoking pipeline's own nodes name the bare run
  id, this pipeline's name `<run_id>/sub_check`. That matters because a node id
  may legitimately exist on both sides — nothing stops a subpipeline from having
  its own `validate` — and without the discriminator the later sub-run row would
  take over the parent node's state, timeline, resolved inputs and live output.
  A per-node action (opening a node's conversation) resolves the invoking
  pipeline's row first and falls back to a sub-scoped one only when the invoking
  pipeline has no row of its own, so an interactive node **inside** a subpipeline
  is still reachable from the run's chat drawer.
- The live push channels stay **complete and tagged**, not filtered. The server
  broadcasts `node_run_state_changed` for `check` just as it does for the
  parent's nodes, each frame carrying its `variable_scope`. So `artalized run
  development` prints `check: running` / `check: completed` alongside the
  parent's node progress, while the two consumers that map a frame's node id
  onto something rendered — the parent's DAG canvas and its live output buffer —
  ignore those same frames. Watch both at once: run the pipeline from the CLI
  with the monitor open on the same run. The frame's `node_name` is the bare
  node id for a sub-scoped row: the display name comes from the invoking
  pipeline's DAG, which does not contain this node.
- What this demo does **not** show is a thread on `check`, and it is worth being
  precise about why, because neither reason is the boundary rejecting it.
  `check` is a non-interactive `script` node: it opens no HITL turn, and the
  run's chat drawer builds its node threads from HITL turns, so `check` is not
  listed there — and it is not on the parent's canvas to be selected either.
  It also emits no `node.output_chunk`: persisted output chunks (the source both
  the subscribe-time replay and the live broadcast read) are written on the agent
  paths only, while a script node's stdout stays in the engine's in-process
  stream. An *interactive* node inside a subpipeline is a different case — it
  does appear in the run's chat drawer, its conversation resolves, and its state
  frames drive its thread to a terminal status. Its agent output log stays
  hidden, though: the drawer resolves the transcript flag from the parent's DAG,
  and a node absent from that DAG resolves to no transcript.

---

## Pipeline Test Cases

The Artalized UI exposes a built-in test runner for any pipeline registered in
the server. You can launch it from the pipeline monitor screen by tapping the
beaker icon (visible on `registered` and `paused` pipelines). The test runner
discovers YAML test case files from the server and executes them step-by-step,
reporting pass / fail for each step in real time.

This section explains the directory layout, the YAML format, and every step
type available when authoring test cases.

### Directory layout

Test cases live alongside the pipeline file under a `tests/` subdirectory:

```
packs/<pack>/pipelines/
  <pipeline>.yaml              # pipeline definition
  <pipeline>/
    tests/
      <case-name>.yaml         # one file per test case
```

For the demo pack this is:

```
demo/pipelines/
  development.yaml
  development/
    tests/
      happy_path.yaml
      validation_fail.yaml
      review_reject.yaml
```

After deployment (`artalized-engine deploy .`) the files land under
`.artalized/pipelines/development/tests/`.

The reference-pack pipelines use a different, central layout — a flat
`packs/reference/tests/` tree where each scenario names its bind target with a
`pipeline:` field rather than living under a per-pipeline `tests/` directory. See
[Autonomous e2e runner (CLI)](#autonomous-e2e-runner-cli) below.

### Test case YAML format

Every test case file follows this top-level structure:

```yaml
name: Human-readable title shown in the test runner
description: Optional longer description
agent: mock   # "mock" (default) or "real" — selects the binding profile

steps:
  - <step>   # one entry per step, see step reference below
  - <step>
  ...
```

The `agent` field controls which binding profile the trigger step uses:

| Value | Binding profile | Use case |
|-------|-----------------|----------|
| `mock` (default) | `mock` | Fast, deterministic tests driven by mock workflows |
| `real` | `default` | Integration tests against the live AI agent |

### Step reference

Each step is a YAML mapping with exactly one key. The key identifies the step
type; the value is the step's configuration.

#### `trigger`

Starts a new pipeline run. This is almost always the first step.

```yaml
- trigger:
    inputs:                         # optional — passed as run inputs
      project_description: "My project"
```

If `inputs` is omitted the run starts with an empty input map.

#### `wait_state`

Polls the node's DAG state until it reaches the expected value or the timeout
expires.

```yaml
- wait_state:
    node: validate         # node id as declared in the pipeline YAML
    state: completed       # target state: running | completed | failed | not_started | ...
    timeout_s: 30          # optional (default: 30)
```

Common states: `running`, `completed`, `failed`, `not_started`,
`hitl_needed`.

#### `hitl_send`

Sends a free-text message to a HITL node that is waiting for user input.

```yaml
- hitl_send:
    node: review
    message: "LGTM — Approved"
```

The node must be in `hitl_needed` state before this step runs. Use a
preceding `wait_state` step to wait for that state.

#### `hitl_accept`

Signals acceptance to a HITL node (equivalent to clicking the Accept button).

```yaml
- hitl_accept:
    node: describe
```

#### `hitl_choice`

Selects a named choice from a HITL approval / choice node.

```yaml
- hitl_choice:
    node: approve
    choice: "Approve"   # must match one of the choices declared in the pipeline
```

#### `assert_output`

Asserts that a node's captured stdout contains every string in the list.

```yaml
- assert_output:
    node: build
    contains: "Build succeeded"         # single string (shorthand)

# or
- assert_output:
    node: notify
    contains:                           # multiple strings — all must be present
      - "approved"
      - "pipeline"
```

#### `assert_state`

Asserts that a node is in the expected DAG state at the current point in the
test. Does not wait — use `wait_state` first if the node may still be running.

```yaml
- assert_state:
    node: sub_check
    state: not_started
```

#### `assert_variable`

Asserts the value of a pipeline variable set by a node.

```yaml
- assert_variable:
    node: review
    key: decision
    value: approved
```

#### `assert_run_overlays`

Asserts the triggered run's row recorded the project overlay it applied
(REQ-PIPELINE-120): the overlay file, a SHA-256 of its content and exactly the
named changed nodes (the AI-invoking nodes whose effective values the overlay changed; the
`begin` start node is never listed). An empty record fails the step.

```yaml
- assert_run_overlays:
    file: .artalized/overlays/reference/example-project-overlay.yaml
    changed_nodes: [step, override]
```

#### `assert_run_context_sources`

Asserts the triggered run's row recorded each named node's effective
`context_sources` and the level they came from (REQ-PIPELINE-124): `node`,
`pipeline`, `workspace`, or an overlay level. The recorded `value` must match
exactly, so an explicit empty list (`[]`, which loads no project context) is
distinguishable from an absent field.

```yaml
- assert_run_context_sources:
    pipeline_id: example-context-presets
    nodes:
      step: {value: [project_memory, local_memory], level: pipeline}
      bare: {value: [], level: node}
```

#### `wait_run_state`

Polls the overall pipeline run state until it reaches the expected value or the
timeout expires.

```yaml
- wait_run_state:
    state: completed    # target run state
    timeout_s: 60       # optional (default: 60)
```

### Worked example — happy path

The file below is a simplified excerpt from `happy_path.yaml`. It runs the
development pipeline end-to-end using mock workflows, covering:

1. Trigger with a project description
2. HITL gate on the `describe` node
3. Validation node (must complete successfully)
4. Review multi-turn with an approval message
5. Final DAG state assertions

```yaml
name: Happy path
description: Full run from trigger to build completion using mock agent
agent: mock

steps:
  - trigger:
      inputs:
        project_description: "An internal analytics dashboard"

  - wait_state:
      node: describe
      state: hitl_needed

  - hitl_accept:
      node: describe

  - wait_state:
      node: validate
      state: completed

  - wait_state:
      node: review
      state: hitl_needed

  - hitl_send:
      node: review
      message: "Looks good — Approved"

  - wait_state:
      node: decide
      state: completed

  - assert_output:
      node: decide
      contains: approved

  - wait_state:
      node: build
      state: completed

  - wait_run_state:
      state: completed
```

### Driving failure paths with `FAIL_VALIDATE`

The `validate.py` script in the demo pack recognizes a sentinel string. When the
text it receives on stdin contains `FAIL_VALIDATE`, the script exits with a
non-zero code. Because `validate` declares `outputs: mode: return_code`, that
non-zero exit does not fail the node — it routes: the node **completes on its
`validation_failed` channel**, which activates `notify_fail` instead of the
normal `sub_check → review` flow. (`validation_fail.yaml` asserts exactly that:
`wait_state: node: validate, state: completed`.)

Getting the sentinel as far as `validate` is the part worth understanding. The
`validate` node reads the `analyse` node's captured output, and `analyse`'s only
input is `${nodes.describe.output}` — the text the human types at the `describe`
HITL gate. So the sentinel has to be typed into that dialogue, not passed as a
trigger input: `project_description` is declared `source: hitl, hitl_node:
describe`, which seeds `${pipeline.project_description}` from the trigger
metadata but does not auto-answer the dialogue. The mock workflow
[analyse.yaml](../demo/mock-workflows/analyse.yaml) then carries a
`contains: FAIL_VALIDATE` branch whose typed-output payload repeats the sentinel,
so it survives the analysis step and reaches `validate` on stdin. Without that
branch the mock would emit its clean default report and the failure path would be
unreachable.

The sentinel is anchored to the text actually under analysis, which differs per
stdin shape: on the raw-passthrough form (`development.yaml`'s `validate`) it is
matched against the whole upstream blob; on the JSON-map form
(`sub-validate.yaml`'s `check`) it is matched against the `analysis` parameter
only, so an unrelated parameter carrying the word cannot trip it.

Use this to write tests for the failure branch without needing a real validation
failure. The sentinel must appear in the `describe` HITL response — the trigger
input alone never reaches `analyse`. This is the pair
[validation_fail.yaml](../demo/pipelines/development/tests/validation_fail.yaml)
uses:

```yaml
- trigger:
    inputs:
      project_description: "FAIL_VALIDATE"
      approval_gate: "Yes"

- wait_state:
    node: describe
    state: hitl_needed

# This is the step that actually drives the branch: `analyse` reads the
# describe node's output, so the sentinel has to be typed into the dialogue.
- hitl_send:
    node: describe
    message: "FAIL_VALIDATE"

- hitl_accept:
    node: describe
```

### Autonomous e2e runner (CLI)

The same scenario files also drive an autonomous, headless runner —
[demo/run_tests.py](../demo/run_tests.py), invoked through the shell wrapper
[demo/run-tests.sh](../demo/run-tests.sh). It connects to a running server over
WebSocket, executes every scenario step-by-step under the `mock` binding profile
(no live LLM/agent), and exits 0 only when every scenario passes (non-zero on any
failure — CI-suitable). One-line invocation against a headless `--no-auth` server:

```bash
./demo/launch.sh --no-flutter --no-auth   # start server + register the demo and pack pipelines
./demo/run-tests.sh --no-auth             # discover and run every scenario; exit 0 on all-pass
```

#### Running the demo against the registered service

The always-on service can be pinned to the demo workspace with `artalized server install
--workspace <demo workspace>`; it then serves the workspace's `.artalized/dev.json` port and state
database, and `artalized server status` reports the pinned workspace. The CLI and UI client resolve
it from any directory through the published registered-service record. See
[configuration.md](configuration.md#pinning-the-registered-service-to-a-workspace).

#### Discovery roots

The runner discovers scenarios across a configurable list of roots
(`_DEFAULT_SCENARIO_ROOTS` in `demo/run_tests.py`, each path relative to the repo
root — no hard-coded absolute paths):

| Root | Layout | Binds to |
|------|--------|----------|
| `demo/pipelines/<pipeline>/tests/*.yaml` | nested | inferred from the `<pipeline>` directory name (`.artalized/pipelines/<pipeline>.yaml`) |
| `packs/reference/tests/*.yaml` | flat | the scenario's explicit `pipeline:` field |
| `packs/artalized/tests/*.yaml` | flat | the scenario's explicit `pipeline:` field |

A scenario under a **flat** root must declare a top-level `pipeline:` field naming
the registered pipeline config to bind, because a pack's pipeline id / config
name need not match the scenario filename (e.g.
`example-conditional-watchdog.yaml` → `conditional-watchdog-demo`):

```yaml
name: Reference — start node
pipeline: reference:pipelines/example-start.yaml
agent: mock
steps:
  - trigger:
  - wait_state:
      node: begin
      state: completed
  - wait_run_state:
      state: completed
```

Demo scenarios omit the field and keep directory-name inference, so the existing
`development` scenarios (`happy_path`, `review_reject`, `validation_fail`) are
discovered and run unchanged.

#### Reference-pack scenarios

Most reference-pack pipelines (see [Reference Pack](#reference-pack)) have
one e2e scenario under [packs/reference/tests/](../packs/reference/tests/),
named after the pipeline file. The exceptions — `example-inline-prompt` and
`example-inputs` — have no e2e scenario yet, and are covered by unit-level
parse/startup checks instead. Every scenario drives its pipeline through the
running server and asserts the defining construct reaches its terminal/branch
state: deterministic constructs run to completion (the
`example-script-additional-context` scenario asserts the consuming script's
recorded output carries the resolved `additional_context` value delivered via
`ARTALIZED_ADDITIONAL_CONTEXT`); the `agent_router` scenario asserts the
chosen branch consumer completes while the other never starts; the two fan-out
scenarios and the merge scenario assert the merge node completes (the fan-out node is
structural and emits no node-run state); the HITL scenario reaches `hitl_needed` and
accepts a response; the nested-pipeline scenario asserts the child run completes; the
`watch` / `conditional-watchdog` scenarios assert the watch **arms** (records
`watch:<run_lane>:activated`) — they do not assert firing, which is intentionally out
of scope (server-side `git.commit` watch firing is not implemented); and the
`example-agent-prompt-file` scenario asserts the agent node completes with
`[mock-inline-prompt] REFERENCE-PROMPT-FILE` in its recorded output — the mock agent
echoing the prompt file's text — with no live AI tool invoked.

> **e2e vs. unit layer.** This is *through-the-server* coverage. It is complementary
> to the unit-level parse coverage in
> `pipeline/tests/test_engine.py::TestExamplePackPipelines`, which asserts each
> example pipeline *parses* and carries the expected node type (no server / run
> execution). Keep the two distinct: add a parse assertion there when a construct's
> schema changes; add or update a scenario here when a construct's *runtime*
> behavior changes.

The discovery logic itself is unit-tested in the server suite at
[server/tests/test_run_tests_discovery.py](../server/tests/test_run_tests_discovery.py)
— collected by the canonical `cd server && uv run pytest` (the runner executes in the
server venv).

### Node detail panel (run monitor)

Selecting a node on the run monitor (or the editor canvas) opens a right-side
detail panel that surfaces far more than a raw output blob. The panel is
organized into clearly separated sub-sections:

- **Configuration** — the node type, its auto-derived resource, and
  type-specific fields: `model` for an agent, `condition.type` for a watch, the
  `interactive` flag for a script/agent, the output-routing config for a
  routing script, the full `prompt:` text of an inline-prompt agent in a
  read-only code-block view, and the declared `inputs:` / `outputs:` schemas.
- **Resolved Inputs** (monitor) — each input parameter with its resolved value
  at runtime; large values collapse to a truncated preview with click-to-expand
  and a "view raw" dialog. Absent until the node has started.
- **Status Timeline** (monitor) — started / ended timestamps (full ISO on
  hover), total duration, the exit code for a script node, and the branch an
  agent_router node fired.
- **Failure Detail** (monitor, failed nodes only) — the structured error
  envelope plus a script's stderr tail (or its stdout tail when stderr is
  empty) or an agent's last message, followed by the **Incidents** block:
  each recorded incident for the node with severity, occurrence-count badge,
  Open/Resolved chip, and a Resolve action (see the `incident-store`
  pipeline).
- **Source** — a link to the backing script file or agent contract that opens in
  a VS Code workspace (`vscode://file/<abs-path>`), with a copy-to-clipboard
  fallback; inline-prompt agents read "(inline prompt)".
- **Output Preview** (monitor) — the captured node output; a node that produced
  nothing shows the preserved "No output recorded for this node." note here,
  scoped to this sub-section rather than filling the whole panel.

In the **offline demo** (`--demo`), the monitor's streaming-narration node is
seeded with a model, a contract Source link, resolved inputs, and a running
timeline so every sub-section renders without a live server. Against a **real
server** (`./demo/launch.sh`), the panel is populated from the DAG snapshot's
per-node config and the `runs.get` node-run payload (resolved inputs folded in
from the run-scoped variable store).

### Scenario-driven UI e2e tests (Flutter)

The autonomous CLI runner above validates the pipeline engine over the server API
but never exercises the Flutter UI. The **scenario-driven UI e2e tests** close that
gap: they drive the *same* canonical development scenarios — `happy_path`,
`review_reject`, `validation_fail` — end to end **through the UI** against a running
mock-profile server, and add coverage of the live-run UI paths the headless API
runner is blind to (canvas state, draft panel, connection recovery, editor
mutations).

The UI tests read the very same scenario YAMLs the CLI runner consumes
(`demo/pipelines/development/tests/*.yaml`), parsing them with Dart's
`package:yaml` — there is no UI-only copy, so adding or changing a scenario needs
no parallel authoring. A shared Dart scenario driver mirrors the CLI runner's step
protocol (`trigger`, `wait_state`, `hitl_send`, `hitl_accept`, `hitl_choice`,
`assert_state`, `wait_run_state`) and reports the same failure detail (failing
step plus expected-vs-observed node/state).

Launch the suite the same way as the server-API suite — start a headless
mock-profile server, then run the sibling entrypoint:

```bash
./demo/launch.sh --no-auth --no-flutter   # in this repository: start the server + register pipelines
./run_scenario_tests.sh                   # in the client checkout: drive every scenario through the UI

# ...or in one self-bootstrapping command from the client checkout (launch, run, tear down):
ARTALIZED_PLATFORM_DIR=../artalized ./run_scenario_tests.sh --with-server
```

The suite lives in the client repository: `run_scenario_tests.sh` runs each
`integration_test/scenario_*_test.dart` file in its own headless `flutter test -d linux`
invocation (the same shape as its `run_integration_tests.sh`) and finds this repository's demo
through `ARTALIZED_PLATFORM_DIR` (default `../artalized`). It is also wired as the client
repository's VS Code task **"Artalized: Run client scenario e2e tests"**. Server-dependent scenarios
skip gracefully when no server is reachable; the server-independent contract
checks (single-source YAML parsing and failure-detail formatting) run regardless.

| Scenario file | Drives | Asserts (through the UI) |
|---------------|--------|--------------------------|
| `scenario_full_stack_test.dart` | happy_path end to end through the REAL app | run triggered from the launcher, every HITL gate answered through the thread widgets, `completed` agreed by the monitor screen and the server run store |
| `scenario_review_reject_test.dart` | review_reject end to end | rejection branch: `notify` completes, `build` never starts |
| `scenario_validation_fail_test.dart` | validation_fail end to end | failure branch: `notify_fail` completes, `sub_check` never starts |
| `scenario_draft_panel_test.dart` | happy_path to a HITL gate | draft panel renders a published draft; placeholder for a draftless interactive text-HITL |
| `scenario_connection_recovery_test.dart` | a live in-flight run | disconnect banner surfaces, clears on reconnect; in-flight run still reflected |
| `scenario_editor_live_test.dart` | the live development pipeline | editor edge removal + undo/redo produce the expected DAG |
| `scenario_contract_test.dart` | (no server) | single-source YAML parsing and failure-detail formatting |

> **CLI vs. UI layer.** The CLI runner (`demo/run-tests.sh`) is *through-the-server*
> coverage, UI-independent per the "UI as Optional Supervision" pillar. The UI suite
> (the client repository's `run_scenario_tests.sh`) is *through-the-UI* coverage of the supervision layer.
> Both read the same scenario files, so the two validation layers cannot drift.

---

## Reference Pack

The `reference` pack at [packs/reference/](../packs/reference/) ships one
minimal pipeline per supported node construct. Each pipeline is the smallest
possible config that exercises the construct it advertises — typically two
or three nodes. The pack is **part of the demo**, and it is first-party, so
nothing installs it: `demo/setup.sh` declares it in the workspace's
`dependencies.json` and its pipelines resolve straight from the platform pack
source under the address `reference:pipelines/<id>.yaml`.
`demo/register.sh` names the pack and the server registers every pipeline it
ships, so each construct is selectable and runnable in the demo workspace with
no workspace copy to keep in step.
Every reference pipeline carries the `artalized/reference` pack badge in the UI
to distinguish the single-construct references from the end-to-end scenarios.

The two contract-based examples (`example-workflow`, `example-agent-router`) ship their
own binding layer in the pack — `contracts/`, `mock-workflows/`, and `bindings/`
— and declare `binding_profile: mock`, so they run on a scripted mock workflow
out of the box with no real LLM. Those files resolve from the platform too, per
file: put a `contracts/example-analyse.json` in a workspace and it wins for that
one contract, while the pack's other contracts, mock workflows and bindings keep
resolving from the platform.

To use the pack in another workspace, declare it rather than installing it —
naming a first-party pack on `--packs` is an error:

```bash
# from the repo root, against an existing workspace
cat > /tmp/artalized-demo/.artalized/dependencies.json <<'EOF'
{"packs": ["reference", "noop"]}
EOF
artalized-engine install-packs /tmp/artalized-demo   # nothing to install
artalized run reference:example-script   # against the running server, with the workspace registered
```

Pipelines shipped in this pack:

- `example-start.yaml` — single `start` node, no edges.
- `example-concurrency-key.yaml` — a `start` node with a `concurrency_key`: one run per item at a
  time. See [example-concurrency-key](#example-concurrency-key).
- `example-watch.yaml` — `start -> watch` proving the activatable-watch
  pattern (REQ-PIPELINE-009) in isolation.
- `example-conditional-watchdog.yaml` — `start -> setup -> watch -> post-arm`,
  demonstrating the activatable-watch construct (REQ-PIPELINE-009): the `watch`
  node has an incoming edge so it is dormant at registration and armed only when
  the run traversal reaches it. `post-arm` executes immediately after arming,
  proving activation is non-blocking (AC-003). What to look for: register the
  pipeline, inspect the run state — `guard` shows `idle` until the run reaches
  it, then `running` (armed); `post-arm` executes without waiting for a commit.
- `example-schedule.yaml` — `start -> tick` with a pipeline-level `schedule:` block,
  isolating a schedule declared in the pipeline's own YAML. See
  [example-schedule](#example-schedule).
- `example-script.yaml` — `start -> script` showing the `script` node
  type with a local file reference.
- `example-script-interpreter.yaml` — `start -> report` isolating `interpreter: platform`
  (REQ-PIPELINE-139) on a `script` node. `report` runs
  `reference:scripts/example_platform_interpreter.py`, whose shebang says `python3` and which
  imports `artalized_pipeline`; the field runs it under the engine's own interpreter instead, so
  it also works on an installed platform where the `python3` on the server's PATH cannot import
  the platform. Removing the line there makes pipeline startup refuse the pipeline, naming the
  node, script, interpreter and module. What to look for: trigger via
  `artalized run example-script-interpreter`; `report` completes and its output names the
  interpreter and the platform package directory it used. Pure-`script` topology, no real LLM.
- `example-command-node.yaml` — `start -> run` showing the `command:` field
  (REQ-EXTENSION-027 AC-003): the `script` node names a command directly
  instead of an inline body or a script-file reference. The engine decodes the
  node's resolved inputs into the child environment as upper-cased shell
  variables (`upstream_output` -> `$UPSTREAM_OUTPUT`), runs the command, and —
  because the node declares `outputs:` — parses the command's stdout as
  `NAME=VALUE` lines back into the typed output, matched against the declared
  (lowercase) key names. Contrast `example-script.yaml`, where `script:` names
  the process directly. What to look for: trigger via
  `artalized run example-command-node` and observe `run`'s output carrying the
  validated `greeting` value composed from the upstream node's output.
- `example-publish-branch.yaml` — `start -> {granted, undeclared} -> verify` showing the
  `capabilities.publish_branch` and `capabilities.fetch_origin` declarations. A sandboxed node cannot
  push over an SSH remote, so a script node asks the engine, running outside the sandbox, to publish
  for it; the engine only ever talks to the origin URL it read from the workspace's git configuration
  before the run's first node started, and no key, agent socket or `~/.ssh` directory enters the
  node's sandbox. `granted` declares `publish_branch` for `reference-publish-branch` and publishes it;
  `undeclared` runs the same kind of push to `reference-undeclared-branch` with no declaration and is
  refused with a message naming the node, the remote and the missing declaration; `verify` declares
  the read-only `fetch_origin` and lists the origin's branches. `demo/setup.sh` configures the demo
  workspace's `origin` as a local bare repository beside the workspace (`<workspace>-origin.git`), so
  the pipeline needs no network; the real SSH path is covered by
  `pipeline/tests/test_git_publish_sandbox.py`.
  What to look for: trigger via `artalized run example-publish-branch`. `granted` reports
  `published reference-publish-branch`, `undeclared` reports `refused:` followed by the refusal text,
  and `verify` lists `refs/heads/reference-publish-branch` only. Run it again and `granted` still
  succeeds, because each run's commit continues the published branch (a fast-forward, so no `force` is
  declared). Then export `ARTALIZED_NODE_CAPABILITY_PUBLISH_BRANCH=deny` for the server and trigger it
  again: `granted` is refused exactly like `undeclared` and `verify` fails with the same refusal, with
  no change to the YAML. `ARTALIZED_NODE_CAPABILITY_PUBLISH_FORCE=deny` narrows only the `force: true` form.
- `example-capabilities.yaml` — `start -> {granted, denied} -> compare` showing
  the per-node `capabilities:` declaration. Both branches run the same probe;
  `granted` declares `network: true` plus the `NO_PROXY` credential and `denied`
  declares nothing, so the pair shows a grant and its absence side by side. The
  declaration is a request, not a self-grant: it is validated when the pipeline
  is loaded (a malformed block, or one naming a credential outside the platform
  allowlist, is refused before any run starts) and whether a valid declaration is
  conveyed is an operator decision.
  What to look for: trigger via `artalized run example-capabilities` and compare
  the two node outputs — `granted` reports `resolver visible: yes` and its
  injected credential, `denied` reports `resolver visible: no` and `absent`. Then
  re-run with `ARTALIZED_NODE_CAPABILITY_NETWORK=deny` exported for the server and
  observe `granted` degrade to the `denied` output with no change to its YAML.
  The probe reads the resolver configuration that the network grant binds into
  the sandbox rather than contacting a host, so the difference is observable
  entirely offline.
  The executables grant narrows the same way: export
  `ARTALIZED_NODE_CAPABILITY_EXECUTABLES=git` and a node declaring
  `executables: [gh]` reports the grant withheld by operator policy, again with
  no change to its YAML. Both variables replace the platform allowlist with the
  named subset rather than adding to it, and a name outside that allowlist is
  refused at pipeline startup instead of being dropped, so an operator typo
  cannot read as a narrowing of something else.
  Every node execution — `script` nodes included, not only agent and MCP
  spawns — also receives `ARTALIZED_RUN_ID` and `ARTALIZED_NODE_ID` alongside
  `ARTALIZED_WORKSPACE_ROOT`, which is how a pack script scopes temporary state
  to one run instead of sharing a process-global path. `ARTALIZED_NODE_ID` is
  the declared node id, so a fan-out node's branch instances share it: the run
  id isolates concurrent triggers, not branches within a single run.
  `demo/scripts/bounded_retry_validate.py` and
  `packs/reference/scripts/bounded_retry_decide.py` key their attempt counters on
  `ARTALIZED_RETRY_BUDGET_RUN_ID`, which a script node also receives: the run whose
  retry budget this run spends. Two concurrent `bounded-retry` triggers count
  independently, and a continuation of a failed run goes on counting where that run
  stopped.
- `example-agent-credentials.yaml` — `start -> {granted, denied} -> compare` showing
  `capabilities.credentials` on an `agent` node. Both branches are the same job;
  `granted` declares `credentials: [GH_TOKEN]` and `denied` declares nothing, so the
  pair shows a credential grant and its absence side by side. Only `credentials` is
  declarable on an agent node: network egress is already granted to every agent
  execution and `executables` is script-only, so a pipeline declaring either on an
  agent node is refused when it loads. The declaration is a request, not a self-grant,
  and it adds nothing to the credentials every agent receives by default.
  What to look for: trigger via `artalized run example-agent-credentials` and read the
  two reports: `granted` states it declared `GH_TOKEN`, `denied` states it declared
  nothing. The mock binding runs no real AI tool, so it cannot show the agent's
  environment; against a real binding the difference is `GH_TOKEN` present for
  `granted` and absent for `denied`. Then export
  `ARTALIZED_NODE_CAPABILITY_CREDENTIALS=NO_PROXY` for the server and re-run: operator
  policy now withholds `GH_TOKEN` from `granted`, with a warning on its stderr and no
  change to its YAML. A conveyed `GH_TOKEN` is the token, not the `gh` binary; the agent
  sandbox `PATH` decides whether `gh` resolves.
  The login reaches `granted` through the `github_session` pack grant: with no
  `GH_TOKEN` exported, the engine resolves your `gh` login on the host when the node
  starts and conveys it only after `artalized pack grant --capability github_session --pack
  reference`; without the grant the node gets a stderr warning naming that command.
- `example-result.yaml` — `start -> work -> summarize` showing the declared
  run result: `summarize` carries `result: true`, so its output — not the
  noisy intermediate `work` output — is the run result that `runs.get` carries on the
  run object and `artalized runs output <run-id>` prints.
  What to look for: trigger via `artalized run example-result`, then run
  `artalized runs output <run-id>` and observe that it prints only the summary line.
- `example-delivery-verdict.yaml` — `start -> gate -> report` isolating the node-level
  `delivery_verdict:` declaration (REQ-PIPELINE-112). The engine otherwise knows only
  `completed` (every node ran without an error) and `failed` (a node errored), so a node that
  runs cleanly but reports that the work did not meet its bar would look like success.
  `gate` declares `delivery_verdict: {output: verdict, reason: reason}`, naming two of its own
  declared outputs: `verdict`, an enum of `pass` and `fail`, and `reason`, a string. Its command
  prints `verdict=fail`, the way a delivery pipeline's final gate does when its postcondition
  check finds open feedback. A failing verdict does not stop the run, so `report` (marked
  `result: true`) still runs, and the run then ends in the terminal `incomplete` status with the
  reason `gate: open-feedback: 2 open findings remain`. A pipeline declares at most one deciding
  node, and a declaration naming an undeclared output, a verdict that is not a `pass`/`fail`
  enum or a second deciding node is refused at startup. What to look for: trigger via
  `artalized run example-delivery-verdict` and observe the run end `incomplete` in the CLI,
  `artalized runs status`, and the run monitor header, which shows an amber "Incomplete"
  banner with the node and reason rather than the red failure banner; change the command to
  print `verdict=pass` and the same run ends `completed`.
- `example-fan-out-empty.yaml` — `start -> producer -> fan-out (dynamic) -> merge -> report`
  isolating an empty dynamic fan-out (REQ-PIPELINE-126). `producer` prints nothing, so `regions`
  runs zero branches: no instance row is recorded, the aggregated output is an empty list, and
  `sync` and `report` still run. Earlier a fan-out over an empty list failed the run, which the
  generators worked around with a count gate or a skipped twin. What to look for: trigger via
  `artalized run example-fan-out-empty` and observe the run end `completed` with `regions`
  shown as skipped and no branch cards; print two lines from `producer` and the same pipeline
  runs two branches.
- `example-script-routing-typed.yaml` — `start -> verify -> on_passed | on_needs_work` isolating a
  script node that routes on its exit code and returns typed outputs in one `outputs:` mapping
  (REQ-PIPELINE-126). `mode: return_code` and `map` select the consumer by exit code; `count`
  (number) and `summary` (string) are typed outputs of the same node that `on_needs_work` reads as
  `${nodes.verify.count}` and `${nodes.verify.summary}` without parsing stdout. What to look for:
  trigger via `artalized run example-script-routing-typed`; `on_needs_work` runs and prints both
  typed values, `on_passed` is skipped; change the exit code to `0` and the other consumer runs;
  an exit code the map does not declare fails `verify`.
- `example-non-interactive-gate.yaml` — `start -> gate -> report` isolating the run-level
  non-interactive mode and a gate's declared `non_interactive:` outcome (REQ-PIPELINE-126). The
  `gate` asks "Proceed?" and declares `non_interactive: {outputs: {decision: auto}}`. What to look
  for: `artalized run example-non-interactive-gate` asks the question in the terminal, while
  `artalized run example-non-interactive-gate --non-interactive` takes `decision=auto` with no
  prompt and no human-input item; no script twin and no flag node exist in the pipeline.
- `example-ends-run.yaml` — `start -> check -> stop -> never` isolating `ends_run:`
  (REQ-PIPELINE-126). `stop` declares `ends_run: {status: halted, message: "stopped:
  ${nodes.check.reason}"}`, so the run ends as soon as it completes and `never` does not run. What
  to look for: trigger via `artalized run example-ends-run` and observe the run end `incomplete`
  with the message `stopped: nothing to deliver` in the CLI and in the run monitor header; change
  `status` to `completed` or `failed` for the other two endings.
- `example-ends-run-when.yaml` — `start -> wait -> {merged: teardown, parked: report}` isolating the
  conditional `ends_run:` (REQ-PIPELINE-127). `wait` routes on its exit code and declares
  `ends_run: {status: completed, message: "parked: ${nodes.wait.reason}; teardown did not run",
  when: {channel: parked}}`, so one node both routes and ends the run. What to look for: trigger via
  `artalized run example-ends-run-when` and observe the run end `completed` with the message
  `parked: not landed yet; teardown did not run`, no node failure, and neither `teardown` nor
  `report` running; change the script's exit code to `0` and the `merged` channel is selected, the
  condition does not hold and `teardown` runs.
- `example-group.yaml` — `start -> compile -> check -> {package | sign -> upload -> announce} -> report`
  isolating a node's `group:` and the pipeline's `groups:` block (REQ-UI-131), with the group `Publish`
  nested in `Release` and a path skipped by a false edge condition. See [example-group](#example-group).
- `example-state-probe.yaml` — `draft -> publish` isolating the pipeline-level `state_probe:` block
  (REQ-PIPELINE-136). The probe, `packs/reference/scripts/example_state_probe.py`, is a read-only script
  that reports `draft` done when the marker `.artalized/state-probe-example/draft.txt` exists, with the
  draft path as its output and the file as evidence. What to look for: create the marker, run
  `artalized run example-state-probe --enter --dry-run` and read the plan (`draft` assumed with origin
  `probe`, entry at `publish`); `artalized run example-state-probe` is refused as `work_exists`; with
  `--enter` the run starts at `publish`, whose input is the path the plan supplied, and `draft` is a node
  run with `assumed: true` that executed nothing. Without the marker the probe reports `draft` not done.
- `example-pipeline-capture-ending.yaml` — `start -> call -> report` isolating `capture_ending:` on a
  `pipeline` node (REQ-PIPELINE-135). `call` runs `example-pipeline-capture-ending-callee`, which
  ends its own run `halted` with `ends_run:`, and declares `capture_ending: [halted]`, so the ending
  is taken out of the run: `call` completes with `ended`, `end_status` and `end_message` as typed
  outputs, the callee's declared output that it never produced (`verdict`) reads empty, and `report`
  runs and prints them. What to look for: trigger via `artalized run example-pipeline-capture-ending`
  and observe the run complete, `artalized runs status <run-id>` print `callee ended: halted
  (callee halted: nothing to deliver)` beneath `call`, and the run monitor show the same under
  "Callee ending". `example-pipeline-capture-ending-uncaptured.yaml` makes the same call without the
  property: run it and the callee's ending ends the whole run `incomplete` with the callee's message,
  with no captured ending shown. Both call the callee `example-pipeline-capture-ending-callee.yaml`,
  which is not launched by hand.
- `example-working-directory.yaml` — `start -> inspect` isolating the per-node
  `working_directory:` of an agent node (REQ-PIPELINE-126), on the scripted mock binding. The
  expression `${pipeline.checkout}` is resolved when the node starts and the agent starts in that
  directory; a path outside the workspace is refused before the node starts, and a `pipeline`
  node takes the same field so the agents of a called pipeline start there too. What to look for:
  `artalized run example-working-directory --input checkout=<worktree>` and observe the agent
  start in that worktree.
- `example-script-reference.yaml` — `main -> deploy -> announce` isolating a `script` node's
  `reference:` document (REQ-PIPELINE-125). `deploy` runs the always-failing `scripts/flaky-deploy.sh`
  and declares `reference: reference:nodes/example-script-reference/deploy/reference.md`, a Markdown
  file saying what the step is for, what its outcomes mean and when a retry is right. No script and
  no agent receives the file on a run where the script succeeds (`announce` declares none). When
  `deploy` fails, the pipeline-level `watchdog:` binds `reference:example-script-reference-patch`
  and the engine hands that repair the file's text as its `node_reference` input, beside the failure
  diagnostic (and whole in the evidence file's `reference_text`); a reference that does not resolve
  is refused at startup. The reference carries a config region (`<!-- if: target == "production" -->`)
  and a `${config.target}` site, which the engine resolves from the run's settings
  (`example-script-reference.config.json` declares `target`) before the repair receives the text
  (REQ-PIPELINE-143); the failed node run's `prompt_resolution` records the decision with
  `source: "reference"`. `binding_profile: mock` and no agent node keep it runnable out of the box.
  What to look for: trigger the pipeline and observe the run ends `completed`; the `patch` node of
  the nested repair run prints `reference received by the repair:` followed by the reference text,
  and the `deploy` node's recovery proceeds as in `example-watchdog-repair.yaml`.
- `example-script-reference-patch.yaml` — the minimal repair pipeline `example-script-reference` binds:
  it declares every input the engine passes (`REPAIR_INPUT_NAMES`, now including `node_reference`),
  publishes a patched copy of the failed script and prints the reference text it received.
  A repair pipeline for real use puts a repair agent there, which reads the same input.
- `example-headline.yaml` — `start -> announce -> steps` showing both node
  headline emission paths, which produce identical rows on the wire (a
  `headline`-stream chunk on the node output chunk channel): `announce`
  declares a `headline:` field (interpolated like `input:` values, emitted at
  node start) and `steps` appends runtime headlines to
  `$ARTALIZED_HEADLINE_FILE` while it runs. What to look for: trigger via
  `artalized run example-headline` and watch the per-node progress lines show
  each node's label plus its latest headline; the UI node thread transcript
  deliberately ignores headline chunks.
- `example-typed-outputs.yaml` — `start -> produce -> consume` showing the
  typed `outputs:` schema on a script node (REQ-PIPELINE-032). The `produce`
  node declares three typed output keys (`summary: string`, `score: number`
  optional, `decision: enum[approve, reject]`) and its script writes a matching
  JSON object to `$ARTALIZED_OUTPUT_FILE` (REQ-PIPELINE-034 AC-001/AC-004 — the
  engine reads this file, not stdout, for a typed-output payload). On node exit
  the engine validates the captured outputs (presence, type, enum membership)
  and writes each validated value to the variable store under
  `nodes.produce.output.<key>`; the `consume` node then references one via
  `${nodes.produce.summary}`. The typed `outputs:` block (a map of
  `key: {type, values?, required?}`) is distinguished from the REQ-PIPELINE-020
  routing block by the absence of a top-level `mode:` key. What to look for: a
  payload missing a required key, carrying a wrong-typed value, declaring an
  out-of-range enum, or emitting an undeclared key fails the node with the
  structured `output_validation_failed` envelope (`node_id`, `key`,
  `expected_type`, `observed_value`). Independent of any `outputs:` schema,
  every `script` invocation also always receives one
  `ARTALIZED_INPUT_<name>` env var per resolved input scalar (an input above
  16,384 bytes UTF-8 gets no variable; its name is listed in the comma-separated
  `ARTALIZED_INPUT_OMITTED`, the node's stderr stream carries a notice with each
  omitted size, and nothing is refused or truncated; REQ-BUG-032) plus the full
  resolved input map as JSON at `$ARTALIZED_INPUT_FILE` (AC-001) — a script
  that only ever needs to print one value can skip the output-file bookkeeping
  entirely via the `outputs.<name>: "stdout"` shorthand (AC-005), sourced from
  the last non-empty stripped stdout line (see `terminal-context.yaml`'s
  `report_context` node for that shorthand in an end-to-end pipeline). A
  `script` node with no declared `outputs:` schema and no `"stdout"`
  shorthand has no addressable output at all — a downstream
  `${nodes.<id>.output}` reference to it now fails registration (AC-010); the
  implicit single-output channel this pipeline's own doc comment used to
  describe is gone for this node type.
- `example-agent-prompt-file.yaml` — `start -> agent` isolating an agent
  node whose prompt comes from a file. `prompt_file:` names the sibling
  `example-agent-prompt-file.prompt.md` by pack address; the engine resolves it
  like a `script:` address (startup refuses one that resolves nowhere) and, each
  time the node runs, hands the file's contents verbatim to the AI tool as the
  prompt, with `additional_context:` delivered on top as for an inline prompt.
  The file is never executed. `prompt:` and `prompt_file:` are mutually
  exclusive. This construct replaces the removed `script_with_context` node
  type; a pipeline that still declares `type: script_with_context` is refused at
  startup with a message naming the `prompt_file:` replacement. It declares
  `binding_profile: mock`, so the contract-less agent runs on the
  artalized-mock-agent, which echoes its prompt. What to look for: trigger the
  pipeline; `contextual` completes with `[mock-inline-prompt]
  REFERENCE-PROMPT-FILE: ...` in its output, and the `runs.dag` reply
  (`artalized runs dag <run id> --json`) names the `prompt_file:` address in the node's config.
- `example-script-additional-context.yaml` — `start -> produce -> consume`
  showing `additional_context:` delivered to a genuinely-executed `script` node.
  The `consume` node runs `script:` as a real shell process and reads its
  declared context from the `ARTALIZED_ADDITIONAL_CONTEXT` environment variable,
  while stdin stays reserved for the upstream node output — both are
  independently available in the same run. The `additional_context:` value
  references the upstream `produce` node's output (`${nodes.produce.output}`),
  which the engine resolves (REQ-PIPELINE-028 substitution) before delivery, so
  the script sees the concrete value, not the raw template. Contrast
  `example-agent-prompt-file.yaml`, where `additional_context:` is delivered
  to an LLM prompt rather than an executed subprocess's environment. What to
  look for: trigger the pipeline; `consume` completes with
  `context=resolved:upstream-42` in its output, and an unresolvable reference in
  the field fails the pipeline at startup rather than mid-run. Pure-`script`
  topology, so it runs deterministically with no binding layer or real LLM.
- `example-invoke.yaml` — `start -> prepare -> render -> consume` showing the
  `invoke:` CLI-args template and the `outputs.<name>: "stdout"` shorthand
  (REQ-PIPELINE-034 AC-002/AC-003/AC-005) on a genuinely-executed `script`
  node. `render` declares `invoke.args: ["--branch", "{branch}", "--file",
  "{files[*]}"]`: `{branch}` interpolates a scalar from its resolved `input`
  map, and the `{files[*]}` template — decoding the named input as a JSON
  list — expands into one repeated `--file <value>` pair per element, with the
  rendered args appended after the script's own command line before it runs.
  `render`'s `input:` schema only accepts `${...}` expressions, never inline
  literals, so `prepare` supplies the list value the smallest way available: a
  literal JSON array captured as its own `files` output via the
  `outputs.<name>: "stdout"` shorthand — the value is read from the last
  non-empty stdout line, so neither `prepare` nor `render` needs to write
  `$ARTALIZED_OUTPUT_FILE`. `consume` then reads `render`'s captured
  `rendered` value downstream, proving the two constructs compose. What to
  look for: trigger the pipeline; `render` completes with
  `--branch main --file a.txt --file b.txt` in its captured output, and
  `consume` completes referencing that same rendered line. Pure-`script`
  topology, so it runs deterministically with no binding layer or real LLM.
- `example-workflow.yaml` — `start -> workflow` exercising the LLM-backed
  agent node; its `example-analyse` contract resolves to the pack's scripted
  `mock-workflows/example-analyse.yaml` under `binding_profile: mock`. The
  contract also declares a typed `output` block (`processed_output: string`),
  so this is the agent-node counterpart to `example-typed-outputs`: on node
  exit the engine resolves the agent's effective output schema from the
  binding-resolved contract (`.artalized/contracts/example-analyse.json`, the
  same contract the binding layer reads) and validates it against the values
  the agent wrote via the `write_output` MCP tool during its invocation
  (REQ-PIPELINE-033) — not by parsing the agent's stdout. The mock scenario
  calls `write_output(name="processed_output", value=...)` so the typed-output
  path runs out of the box; killing and respawning the per-invocation MCP
  process mid-node would not lose the write, since every call lands in the
  run-scoped SQLite `run_variables` store keyed by `(run_id, scope, key)`, not
  in the MCP process's memory. Agent and script nodes share one authoritative
  output-schema source: a script node declares it inline (`outputs:`), an
  agent node declares it in its binding-resolved contract — never in a
  separate node-directory file.

  **Schema-invalid-output retry loop (REQ-PIPELINE-033 AC-008/AC-009)**: this
  is the one part of `example-workflow.yaml`'s behavior that is author-observable
  rather than invisible plumbing. When an agent's captured output fails the
  schema validation above, the engine does not fail the node immediately — it
  re-invokes the SAME agent session (regardless of the node's own declared
  `context:` mode) up to `ARTALIZED_AGENT_OUTPUT_RETRY_BUDGET` times (default
  `2`, configurable `0`-`10`; `0` disables retries and restores the
  immediate-failure behavior), injecting the specific structured validation
  error (offending key and reason) as additional context so the agent can
  correct just that key and call `write_output` again — the AC-004 UPSERT
  overwrites the prior invalid value in place. An author watching a run sees
  multiple LLM invocations, a longer node duration, and a corrected final
  output where a hard failure would otherwise occur. The node fails with the
  structured `output_validation_failed` envelope only once the retry budget
  is exhausted. The scripted `example-analyse` mock scenario always writes a
  conforming `processed_output` on its first (only) invocation, so this loop
  never fires against the mock binding — the mock agent has no mechanism to
  vary its output across attempts. The loop is exercised out of the box by
  `TestAgentOutputRetryLoop` in `pipeline/tests/test_engine.py` (recovers
  after one bad attempt, exhausts the configured budget, respects an
  env-var override of the retry count, and confirms `agent_router`/`script`
  outputs are never re-prompted); against a
  live (non-mock) binding it is observable directly by pointing an agent's
  contract at a schema the model's first attempt is likely to violate (e.g.
  an overly strict `enum`) and watching the node's log show a second
  invocation with the injected correction request.
- `example-agent-streaming.yaml` — `start -> agent` isolating the per-binding
  `streaming` runtime mode (REQ-PIPELINE-058). The `example-stream-reason`
  contract resolves to the pack's scripted
  `mock-workflows/example-stream-reason.yaml` under `binding_profile: mock`, and
  the mock binding sets `streaming: true`. When streaming is enabled the engine
  invokes the agent tool with a streaming output format, parses each incremental
  reasoning/tool-call event, emits it over the run-monitor websocket as it is
  produced, and persists each chunk so a run reopened after completion replays
  the full stream. The final structured node output is unchanged. What to look
  for: trigger the pipeline and open the `reason` node while it runs — the
  reasoning/tool-call lines appear incrementally; reopen the completed run and
  the detail pane replays the persisted stream, not only the final result. The
  mock workflow's multi-line stdout is split into ordered chunks deterministically
  so the streaming path runs out of the box with no real LLM.
- `example-agent-thinking.yaml` — `start -> agent` isolating the per-binding
  `thinking_budget_tokens` runtime mode (extended-thinking visibility). The
  `example-thinking-reason` contract resolves to the pack's scripted
  `mock-workflows/example-thinking-reason.yaml` under `binding_profile: mock`,
  and the mock binding sets both `streaming: true` and `thinking_budget_tokens:
  8000`. When a positive thinking budget is set, the engine enables extended
  thinking on the agent tool, parses each `thinking` block out of the streaming
  events, tags it with the `[thinking] ` marker, emits it over the run-monitor
  websocket, and persists it — the run monitor renders those chunks as a
  distinct, subdued reasoning segment, separate from answer text and tool-call
  activity, and the segment is never folded into the structured final result.
  What to look for: trigger the pipeline and open the `reason` node while it runs
  — the reasoning lines appear as a "Thinking" segment; reopen the completed run
  and it replays. The mock workflow scripts `[thinking] `-marked stdout lines,
  which reproduce on the wire exactly what the real stream-json path emits for a
  `thinking` block, so the reasoning segment runs out of the box with no real
  LLM. Real-deployment note: the `claude` CLI only returns thinking text in its
  stream-json output on models whose thinking display defaults to summarized
  (e.g. `claude-sonnet-4-6`) — opus-tier models (4.7/4.8) return empty thinking
  blocks — so a real deployment must pin the agent to a summarized-display model
  (the shipping `chat` pipeline pins `model: sonnet`); the co-shipped
  `.default.binding.yaml` documents this.
- `example-agent-router.yaml` — `start -> script (analyse) -> agent_router (gate) -> {approved |
  rejected}` showing the conditional branching primitive; its `example-gate`
  contract resolves to the pack's `mock-workflows/example-gate.yaml` under
  `binding_profile: mock`, which routes to the `approved` branch. Both branch
  targets are declared because an agent_router node requires at least one downstream
  consumer — the engine rejects a dangling agent_router node at runtime — so this is a
  runnable (not parse-only) reference. The interposed `analyse` script node
  declares a typed inline `outputs:` schema so `gate`'s typed `processed_output`
  input is fed by a typed producer output rather than by `start` (which has no
  typed outputs), genuinely exercising the REQ-PIPELINE-053 AC-002/AC-003
  startup cross-node type-compatibility check end-to-end in the shipped pack.
- `example-alternative-path-nary.yaml` — `start -> agent_router (mode) -> {alpha_branch |
  beta_branch | gamma_branch} -> merge (join)` isolating an n-ary
  mutually-exclusive region (REQ-EXTENSION-039): an `agent_router` selector with
  three-or-more branch targets, rejoined by a `converge` merge afterward --
  contrast `example-agent-router.yaml` immediately above, whose two branches are
  each a dead end with no merge, and `example-merge.yaml`, whose merge
  closes a *fan-out* region rather than an exclusive one. Its
  `example-alternative-path-nary-mode` contract resolves to the pack's
  `mock-workflows/example-alternative-path-nary-mode.yaml` under
  `binding_profile: mock`. The mock is anchored on the selector's own
  rendered question (`The run's MODE input was ${pipeline.mode}. Reply with
  ...`), so each rendered mode reaches its own mock reply: trigger with the pipeline's `mode` input set to
  `alpha`, `beta` or `gamma` (default `alpha`) to route to that arm alone --
  the other two are suppressed (branch suppression), never started. What to
  look for: trigger three times, once per `mode` value, and confirm exactly
  one of `alpha_branch`/`beta_branch`/`gamma_branch` completes each time
  while `join` always completes once.
- `example-hitl.yaml` — `start -> script (interactive: true)` showing the
  REQ-PIPELINE-027 interactive construct: the script writes a `request.json`
  prompt to `ARTALIZED_DIALOG_DIR`, waits for `response.json`, and forwards
  the human's answer downstream. The engine monitors the dialog directory,
  surfaces the pause as a `hitl_items` row, and transitions the node-run to
  `hitl_needed` while awaiting the human response. It also declares an optional external
  `note` input and ends in a `report` node (`result: true`) that echoes the confirmation and the
  note as the run's output (`answer=yes note=...`), which is what the assistant-skill walkthrough
  ([below](#drive-pipelines-from-a-chat-assistant-the-generated-skill-req-cli-032)) passes in and
  reads back.
- `example-interactive-agent.yaml` — `start -> agent (interactive: true)`
  showing the REQ-PIPELINE-048 interactive **agent** construct, the agent-side
  counterpart to `example-hitl`. When the agent node is `interactive: true` the
  engine starts its MCP server with `--interactive`, advertising the
  engine-shipped `human_input` tool. The agent calls `human_input` to ask the
  human a question; the call creates a `hitl_items` row, transitions the
  node-run `running -> hitl_needed`, blocks until the human replies through the
  monitor, then returns the reply and resumes `hitl_needed -> running` —
  reusing the same table and lifecycle as the interactive script node. Its
  `example-greet` contract resolves to the pack's scripted
  `mock-workflows/example-greet.yaml` under `binding_profile: mock`, which calls
  `human_input` twice (a multi-turn dialogue) then echoes the final reply via
  `write_output`, so it runs out of the box with no real LLM. What to look for:
  trigger the pipeline, watch `converse` reach `hitl_needed`, answer in the
  monitor's inline input box, then watch it pause again for the second question
  before completing.
- Batched `write_output` (REQ-PIPELINE-096): the MCP `write_output` tool also takes
  `outputs={"key": value, ...}` to write several declared outputs in one call, all-or-nothing.
  No reference pipeline declares more than one agent output, so the shipped single-output mock
  workflows keep the single `name`/`value` form, which stays fully supported; the batch form is
  covered by the server and pipeline unit tests and described in `doc/nodes/agent.md`.
- `example-interactive-agent-streaming.yaml` — `start -> agent (interactive:
  true)` isolating the REQ-PIPELINE-059 construct: an interactive agent node
  whose binding also sets `streaming: true`, combining `example-interactive-
  agent`'s human_input dialogue with `example-agent-streaming`'s live
  reasoning/tool-call streaming. Its `example-interactive-agent-streaming`
  contract resolves to the pack's scripted
  `mock-workflows/example-interactive-streaming.yaml`, which scripts reasoning
  lines before, between, and after its two `human_input` calls using a
  per-step `stdout` field — the mock schema extension this requirement added
  so a scripted scenario can interleave reasoning with dialogue turns instead
  of emitting it all up front. The engine's streaming path carries no gate on
  `node.interactive`, so the mechanics work exactly as the non-interactive
  `example-agent-streaming` case; what changed is the run monitor's rendering:
  the reasoning/tool-call activity is held out of the HITL conversation
  timeline and surfaced only via the node thread's "Show reasoning" toggle
  (collapsed/OFF by default), which appears once the run has actually emitted
  reasoning. What to look for: trigger the pipeline, watch `converse` reach
  `hitl_needed` — only the prompt renders in the timeline, no interleaved
  reasoning — then open "Show reasoning" to see the scripted reasoning/tool-call
  lines in their own de-emphasized panel; answer both turns and reopen the
  completed run to see the panel still replays via the persisted stream.
- `example-review.yaml` — `start -> draft -> apply_change -> gate (review) ->
  announce` isolating the REQ-PIPELINE-051 `review` node and the `produces:`
  output contract in one config. `apply_change` declares both an in-band
  summary and a declared out-of-band path via `produces:`; `gate` pauses for
  a human approve/reject decision on `apply_change`'s output, reusing the
  `hitl_items` lifecycle. Rejecting re-runs `apply_change` with the human's
  feedback injected via `ARTALIZED_ADDITIONAL_CONTEXT` and re-opens a fresh
  review turn; approving routes the output to `announce`. See
  [review-gate](#review-gate) for the same construct in a full end-to-end
  demo scenario and the client to drive it headlessly.
- `example-decision-form.yaml` — `start -> check -> gate (review) -> apply`
  isolating the REQ-PIPELINE-129 `produces.decision_form` declaration. `check`
  is a script producer with a typed `rows` output (a list of
  `item`/`note`/`decision`/`comment` rows) and a decision form naming the row
  label (`item`), a read-only context line (`note`), one closed choice
  (`decision`: keep, swap or drop) and one text field (`comment`). `gate`
  reviews `${nodes.check.rows}`; the review panel renders one row per item and
  an edited approval changes only the choice and the comment, passing the
  edited rows to `apply` without re-running `check`. See
  [decision-form](#decision-form) for the same construct as a demo scenario.
- `example-pipeline-nested.yaml` — `start -> pipeline` invoking
  [sub-validate.yaml](../demo/pipelines/sub-validate.yaml). Isolates the plain
  `pipeline` node type: the node names another pipeline by id, that pipeline
  runs as a sub-run, and its terminal state surfaces as this node's output. Its
  `inputs:` map carries only the literal bindings the target requires —
  `sub-validate` declares three parameters with no defaults, so a call site has
  to bind all three.
- `example-pipeline-nested-cross-pack.yaml` — `start -> pipeline` invoking
  [noop:test](../packs/noop/pipelines/test.yaml). Isolates the pack-qualified
  nested reference: the same `pipeline` node type as the entry above, but the
  target lives in a **different pack** and is addressed `<pack>:<id>`, the way a
  `script:` or `contract:` already names a pack artifact. A bare reference
  searches the workspace's two own pipeline namespaces first and then every
  installed pack, which is deterministic but is search order rather than intent;
  the qualified form resolves under the named pack's `pipelines/` only and never
  falls back, so two packs shipping one pipeline id stay unambiguous. The
  reference names a YAML file stem, not a declared `id:` — the target file is
  `packs/noop/pipelines/test.yaml`, which declares `id: noop-test`, so the
  reference is `noop:test`. `demo/setup.sh` installs `reference` and `noop`
  together, so no extra pack is needed to run it, and the target declares no
  parameters, so the call site binds none.
- `example-subpipeline-io.yaml` — `start -> script -> pipeline (inputs:) ->
  script`, isolating the explicit subpipeline I/O boundary layered on top of the
  nested-pipeline primitive. Also invokes `sub-validate`, which declares its own
  private `variables:`, a parameter surface only the call site can fill, and a
  top-level `outputs:` return contract. The call site's `inputs:` map shows all
  three accepted forms: an upstream node reference
  (`analysis: "${nodes.seed.output}"`), a parent variable reference
  (`environment: "${pipeline.region}"`), and the longhand optional form
  (`strictness: {default: "normal"}`) whose declared default the engine seeds
  when the call site binds no parent value. The downstream `report` node reads
  the return as `${nodes.call.verdict}`. What to look for: the subpipeline never
  sees `${pipeline.region}` or `${nodes.seed.output}` except through the
  bindings above — there is no ambient parent scope; reading a key off `call`
  that the target does not declare is rejected at registration, as is omitting a
  parameter the target needs with no default anywhere; and a subpipeline that
  declares zero outputs is equally valid — fire-and-forget composition, where
  the caller still sees the sub-run's terminal output on the invocation node's
  implicit `output` channel.
- `example-provenance.yaml` — `start -> script`, isolating the top-level
  `provenance:` block (REQ-EXTENSION-047). A pipeline generated from sources
  elsewhere is regenerated from them, so an improvement the pipeline improver
  applies to the generated YAML would be overwritten on the next regeneration;
  the block declares the `generator`, the `sources` and a `backport_handler`
  (plus an optional `regenerate` command) so the improver can carry an approved
  change back to its source. The body is a single script node: the block changes
  nothing about how the pipeline runs. The target `reference:example-backport-handler`
  (`example-backport-handler.yaml`, an inert handler that always answers
  `overlay-only`) is the minimal pipeline honoring the backport contract:
  inputs `diff` and `findings_entry`, outputs `source_changes`, `overlay` and
  `status`. `demo/setup.sh` installs the `reference` pack, so both files are
  registered together. What to look for: renaming `backport_handler` to a
  pipeline that does not exist, or dropping one of the handler's contract
  inputs or outputs, makes registration refuse the pipeline with a message
  naming the handler (and, for a missing one, every layer searched); the
  distinct `pack:` field below the id is the UI badge and is unaffected. See
  [pipeline-improver.md](pipeline-improver.md#improving-a-generated-pipeline-provenance-and-backport)
  for the contract.
- `example-backport-handler.yaml` — the inert backport handler
  `example-provenance` names; see that entry. `user_invocable: false`, so the
  launcher does not list it.
- `example-fan-out-static.yaml` — `start -> fan-out (items) -> merge`,
  the smallest static fan-out + merge (REQ-PIPELINE-012). The fan-out node
  runs no user code — it records one `node_executions` row per declared item,
  each carrying the item value as per-branch scope, then activates the
  downstream merge. What to look for: `state.get_instance_rows("regions")`
  returns exactly N rows after the fan-out activates; `sync.completed_at >=
  max(regions.*.completed_at)`; startup rejects oversized `items` lists when
  `ARTALIZED_MAX_FAN_OUT_ARITY` is below `len(items)`.
- `example-fan-out-dynamic.yaml` — `start -> script -> fan-out (dynamic)
  -> merge`, the smallest dynamic fan-out + merge (REQ-PIPELINE-017). The
  branch count is resolved from the upstream script's stdout at runtime rather
  than declared statically. What to look for: before the run,
  `state.count_instances("regions") == 0`; after `scopes` completes and
  `regions` activates, instance rows appear at `instance_index = 0..N-1` with
  the resolved values; empty upstream output is zero branches (no instance rows; the
  merge and the nodes after it still run, REQ-PIPELINE-126); the `policy` field controls branch-failure
  behavior uniformly across static and dynamic fan-out.
- `example-fan-out-aggregation.yaml` — `start -> fan-out (items, as:, outputs:)
  -> script (interior) -> merge -> script`, isolating the two fields the
  per-branch-scope-and-aggregation requirement adds on top of the static fan-out:
  the `outputs:` aggregation block and the optional `as:` named iteration scope.
  Unlike `example-fan-out-static`, the fan-out here has an interior `label` node
  that runs once per branch in its own subscope; the fan-out's
  `outputs: { labels: "${nodes.label.output}[]" }` block collects each branch's
  output into an ordered list under `nodes.regions.output.labels`, and the
  `as: iteration` field lets the interior node read `${iteration.value}` as an
  explicit alias for the branch item. The parent-side `emit` node reads the
  aggregated list via `${nodes.regions.labels}`. What to look for: after the run,
  `nodes.regions.output.labels` holds `["labelled:alpha", "labelled:beta"]` in
  branch order; a direct reference to the inner `label` node from outside the
  fan-out is rejected at startup with a hint to use the aggregated output; the
  merge stays a pure barrier and performs no aggregation.
- `example-fan-out-sequential.yaml` — `start -> fan-out (items, concurrency: sequential,
  outputs:) -> script (interior) -> merge -> script`, isolating the fan-out `concurrency`
  field (REQ-BUG-035). The default, `concurrency: parallel`, makes no ordering promise (every
  other fan-out reference in this pack is parallel). `concurrency: sequential` guarantees item
  order: the `step` node runs for `first`, then `second`, then `third`, and a branch starts only
  once the previous one has reached a terminal state. The `steps` fan-out keeps the default
  `policy: fail_fast`, so a failed branch would leave every later branch `not_started` rather
  than run it; under `partial_success` the next branch would still start. What to look for: while
  the run is live, `runs.get` lists the three branches in `fan_out_branches` and the ones that
  have not started read `pending`; after the run, `nodes.steps.output.done` holds one
  entry per branch (`done:first`, `done:second`, `done:third`) in item order; a continuation of a run that
  failed inside the fan-out reuses the branches that completed and resumes at the failed one,
  where a parallel fan-out reruns whole.
- `example-fan-out-parallel.yaml` — `start -> fan-out (items, concurrency: parallel,
  max_parallel: 2, outputs:) -> script (interior) -> merge -> script`, isolating the fan-out
  `max_parallel` field. Parallel branches run at the same time, at most `max_parallel` at once
  (default `ARTALIZED_MAX_FAN_OUT_PARALLEL`, 4); here both items fit in the limit of 2. The
  interior `step` node prints a start timestamp, sleeps 1.5 seconds and prints an end timestamp,
  and the `steps` fan-out collects those intervals in `outputs: { spans: ... }`. The `steps`
  fan-out keeps the default `policy: fail_fast`, so a failed branch would cancel the running
  sibling and leave unstarted branches `not_started`; under `partial_success` every branch runs
  to a terminal state. What to look for: while the run is live, `runs.get` lists both branches in
  `fan_out_branches` as `running` at once; after the run, the `report` node prints both intervals
  and `overlap=True`, and `nodes.steps.output.spans` holds the entries in item order
  (`left`, then `right`).
- `example-merge.yaml` — re-exports the static fan-out + merge pipeline
  with a comment-only emphasis on the merge node. The two fan-out
  pipelines already cover the merge primitive end-to-end; this file
  exists to satisfy the "one minimal pipeline per construct" rule from
  the TRD without inventing a parallel topology that does not exist in
  the engine.
- `example-inline-prompt.yaml` — `start -> agent (prompt:)` isolating the
  `prompt:` field on a `type: agent` node. The `prompt:` field carries the
  agent's instructions directly in the pipeline YAML, replacing the `contract:`
  + workflow-pack skill indirection. The prompt string undergoes the same
  `${...}` variable resolution as `input:` values — here
  `${nodes.begin.output}` is embedded at runtime. `binding_profile: mock` keeps
  out-of-the-box demo runs on the scripted mock workflow (no real LLM required);
  in a live binding the resolved prompt string is passed to the configured AI
  tool as its `-p` argument. No `contract:` or `resolve:` entries are needed.
  What to look for: trigger the pipeline; the `summarise` node runs with the
  resolved prompt visible in the node-run log, and the pipeline completes without
  any binding-layer contract lookup.
- `example-inputs.yaml` — `start -> script` isolating the pipeline-level
  `inputs:` block (REQ-PIPELINE-035): two external inputs the caller supplies at
  trigger time, `label` (`text`, default `demo`) and `mode` (`choice`, default
  `fast`, choices `fast`/`thorough`). The `show` node references both via
  `${pipeline.label}` / `${pipeline.mode}` and echoes the resolved values. What
  to look for: launching from the UI shows a form where the `mode` dropdown is
  preselected to its declared default with no redundant skip entry (bug-003);
  opening and saving the pipeline in the editor round-trips the `inputs:` block
  verbatim rather than dropping it (bug-002); a CLI run with
  `--input mode=thorough` overrides the default and the `show` node prints the
  supplied values.
- `example-line-of-work-plan.yaml` and `example-line-of-work-build.yaml` --
  two single-script stage pipelines isolating the pack `line_of_work`
  declaration (REQ-PLATFORM-059). The reference manifest declares two stages
  (`plan`, `build`) keyed on the `item` input, with dependency edges read from
  the `depends_on` input. What to look for: runs of both pipelines launched
  with the same `item` group into one line (`artalized lines`), while every
  other reference pipeline stays undeclared and appears as a single-run line.
- `example-required-input.yaml` — `start -> script` isolating the other half of
  the pipeline-level `inputs:` construct from `example-inputs.yaml`: a single
  external input, `target` (`text`), with NO declared default (REQ-UI-102
  AC-4/AC-9). What to look for: opening the Launch panel for this pipeline
  with `target` empty shows "Launch run" disabled with a visible reason
  ("Fill in Target to launch") naming the missing field, not only a tooltip;
  filling `target` and submitting enables the button and hands off to the run
  monitor of the just-launched run. `example-inputs.yaml`'s two
  fields both declare defaults and can never exercise this disabled-reason
  path, which is why this pipeline exists alongside it.
- `example-workspace-config.yaml` + `example-workspace-config.config.json` — `start -> script -> script`
  isolating one workspace-sourced config setting (REQ-PIPELINE-141). The `reference` pack's
  `manifest.json` declares `config_sources`: the workspace file `.artalized/reference/config.json`
  and, for the setting `report_style`, the dotted key `report.style` with the allowed values `brief`
  and `detailed`. At run start the server resolves `report_style` once for the run tree, in the order
  workspace value, then the `brief` default of the sibling `.config.json`, and records the value and
  its origin (`workspace` or `default`) on the run (`runs.get` returns it as `resolved_config`). The
  `show` node echoes `${config.report_style}`; the `detail` node is gated on
  `config.report_style == 'detailed'`. To see it: run the pipeline with no workspace file (the
  `detail` node is skipped, origin `default`), then write
  `{"report": {"style": "detailed"}}` to `.artalized/reference/config.json` in the demo workspace and
  run it again (the `detail` node runs, origin `workspace`) with no regeneration or pack edit. A value
  other than the two allowed refuses the run naming the setting, key and value, and a per-run
  `config` override of `report_style` is refused naming the setting and its source. The manifest
  also declares a second, conditional file, `.artalized/reference/user-config.json` (`scope: "user"`),
  read only when `footprint` is not `shared`, the footprint being the one `config.json` declares (an
  absent one reads as `local`): write `{"footprint": "shared"}` to `config.json` and
  `{"report": {"style": "detailed"}}` to `user-config.json` and the run stays on `brief`, with
  `runs.get` returning `config_source_files` that lists `user-config.json` as `excluded` and why;
  remove the footprint (or set it to `local`) and the personal file is `included` and wins. The personal
  file also declares `locations` under a `location_selector` on `footprint` (absent reads as `local`): an
  in-tree location for `local` and `none`, and, for `none` only, a second, companion location whose
  `find` command is a scripted `printf` printing `<workspace>/.artalized/reference/companion` (a stand-in
  for a directory outside the repository). Write `{"footprint": "none"}` to `config.json` and
  `{"report": {"style": "detailed"}}` to `.artalized/reference/companion/user-config.json`: the run reads
  the companion file (`config_source_files` records its `path` and `kind: "companion"`), unless an in-tree
  `user-config.json` exists, which wins by `order`. Under `local` the companion file is never consulted.
  A `find` command that fails (edit the manifest in a scratch copy to `exit 3`) refuses the run before
  any node starts. No client
  surface changes: the client reads `resolved_config` from the run API in a separate requirement.
- `example-prompt-regions.yaml` + `example-prompt-regions.config.json` — `start -> agent`
  isolating one config-conditional region and one `${config.<id>}` substitution site in an agent
  node's instruction text (REQ-PIPELINE-143). The `write_report` node's `prompt:` names
  `${config.report_style}` and carries one region, `<!-- if: report_style == "detailed" -->`
  ... `<!-- fi -->`, in the upstream workflow build's markup and condition grammar (a bare setting id
  compared with a quoted literal), over the same workspace-sourced setting
  the `example-workspace-config` pipeline reads (`brief` by default). When the node starts, the
  engine resolves the text from the run's resolved settings, keeps or drops the region, substitutes
  the value and removes the markers, and records the decision on the node run
  (`runs.get` returns it as `prompt_resolution`). The pipeline runs on its scripted mock agent, so no
  tokens are spent; the node run's record is what shows the text the agent was given. To see it: run
  the pipeline with no workspace file (the region is `kept: false`, the substituted value is
  `brief`), then write `{"report": {"style": "detailed"}}` to `.artalized/reference/config.json` in
  the demo workspace and run it again (the region is `kept: true`, the value is `detailed`) with no
  regeneration or pack edit. A region that names a setting the pipeline does not declare, or a
  literal that is not among the allowed values, refuses the run at startup naming the node, the
  region and the setting.
- `example-engine-settings.yaml` + `example-engine-settings.config.json` — `start -> agent -> agent`
  isolating the setting only the engine provides, `engine.assistant` (REQ-PIPELINE-144), and a
  list-valued setting. `engine.assistant` is the assistant backend name (`ai_tool`) of the binding the
  run resolved: it needs no declaration in the `.config.json`, cannot be overridden or sourced from a
  workspace file (the `engine.` prefix is reserved), and the run record stores it with the origin
  `engine` (`runs.get` returns it in `resolved_config`). The `describe` node's `prompt:` names it as
  `${config.engine.assistant}` and carries a region on it, `<!-- if: engine.assistant ==
  "artalized-mock-agent" -->`, and the node `real_backend_only` is gated on
  `config.engine.assistant == 'claude'`. The pipeline runs on its mock binding, so the backend is
  `artalized-mock-agent`: the region is kept and `real_backend_only` is skipped; launch it with the
  `default` binding profile (backend `claude`) and both flip. The `categories` setting is a JSON list
  in the `.config.json` that renders as `feature, bug`, so `${categories}` reads as upstream renders a
  list. A literal that names no registered backend refuses the run at startup naming the node.
- `example-config.yaml` + `example-config.config.json` — `start -> script`
  isolating the dedicated pipeline configuration file (REQ-PIPELINE-055): a
  co-located sibling JSON file (same stem, `.config.json` suffix — not
  referenced from the pipeline YAML itself, its presence next to it is the
  declaration; JSON rather than YAML so pack-installation's "every
  `*.yaml`/`*.yml` in `pipelines/` is a standalone pipeline" discovery glob
  never mistakes it for one) declaring one operator-tunable setting, `strategy` (string, default
  `lightweight`). The `show` node references it via `${config.strategy}` and
  echoes the resolved value. Distinct from `${pipeline.*}` (`variables:` /
  `inputs:`): `config` is its own scope with its own reference-validation
  pass — an undeclared `${config.*}` reference is rejected at registration,
  naming the reference and the consuming node. What to look for: triggering
  the pipeline as shipped prints the file default `lightweight`; a caller
  invoking the engine directly with a `config` overrides map (e.g.
  `run_pipeline(..., config_overrides={"strategy": "worktree"})`) sees `show`
  print `worktree` instead, for that run only — a second run with no override
  reverts to the file default. The server's internal `run --run-id` worker receives the same override as
  `--config strategy=worktree`, and an exercise
  declares it as `config` ([doc/exercises.md](exercises.md)). The WebSocket `trigger_pipeline`
  API does not carry it yet.
- `example-context.yaml` — `start -> script` isolating the pipeline-level
  `context:` block (REQ-UI-063): a single declared field, `branch: relevant`.
  The `show` node references it via `${pipeline.branch}` and echoes the
  resolved value, the same way `example-inputs.yaml` echoes a declared
  `inputs:` value — except this value is seeded from the run's persisted
  invocation context rather than a caller-chosen literal. What to look for:
  launching from the UI shows a "Branch" form field with no `label:`/`type:`
  authored by the pipeline itself (the launcher derives a friendly default per
  declared field name); an undeclared field like `cwd` or `worktree` never
  appears, since only `branch` is declared relevant here; opening and saving
  the pipeline in the editor round-trips the `context:` block verbatim rather
  than dropping it (mirroring bug-002's `inputs:` fix); triggering with `ai`
  from a worktree instead seeds the field from that worktree's ambient branch
  with no dialog involved. See also [terminal-context](#terminal-context) for
  the same construct exercised inside a multi-node demo scenario.
- `example-when.yaml` — `start -> always -> optional -> after_optional`
  isolating the declarative `when` gate (REQ-PIPELINE-021). The `optional` node
  carries `when: config.enable_optional_stage == true`; the gate is evaluated
  exactly once at pipeline startup against the workspace's
  `.artalized/config.json`. The demo config ships `enable_optional_stage: false`,
  so the gate is falsy: `optional` is marked `skipped`, and every transitive
  downstream descendant (`after_optional`) is pruned along with it — edges are
  not re-routed. Missing config keys and comparison operand-type mismatches are
  caught at registration, before the run starts. What to look for: trigger the
  pipeline and watch the monitor render `always` as completed while `optional`
  and `after_optional` appear as distinct grayed-out `skipped` cards (the server
  broadcasts a real `skipped` node-run status). Flip `enable_optional_stage` to
  `true` in `.artalized/config.json`, re-register, and both gated nodes run.
- `example-when-config.yaml` — `start -> always -> preview -> after_preview`,
  the config-scope counterpart of `example-when.yaml` (REQ-EXTENSION-034). The
  `preview` node carries the same `when: config.<key>` grammar
  (`config.enable_preview_stage == true`), but `enable_preview_stage` is a
  setting this pipeline declares itself in its sibling
  `example-when-config.config.json` file (REQ-PIPELINE-055's config scope),
  not the workspace's `.artalized/config.json` — the pipeline's own declared
  config settings shadow `.artalized/config.json` when a key exists in both.
  The file ships `enable_preview_stage: false`, so `preview` is marked
  `skipped` and `after_preview` is pruned along with it, exactly like
  `example-when.yaml`'s pair, but from the pipeline's own config file rather
  than the project-wide one. What to look for: trigger the pipeline and watch
  `always` complete while `preview` and `after_preview` render as grayed-out
  `skipped` cards. Flip `enable_preview_stage` to `true` in
  `example-when-config.config.json` (or override it per trigger via the
  config scope) and both gated nodes run — `.artalized/config.json` is never
  consulted for this key.
- `example-when-continue.yaml` — `start -> always -> notify -> after_notify`
  isolating `when_false: continue` (REQ-PIPELINE-086). The `notify` node
  carries `when: config.enable_notification == true` paired with
  `when_false: continue`, so a falsy gate skips ONLY `notify`, unlike
  `example-when.yaml`/`example-when-config.yaml`'s skip-and-prune default,
  which would also prune `after_notify`. `after_notify` is `notify`'s
  consumer, and it keeps running even while `notify` is skipped, reading a
  type-appropriate empty value (`""`, since `notify` declares no typed
  outputs) in place of the skipped node's actual output. This pipeline's own
  `example-when-continue.config.json` ships `enable_notification: false`.
  `notify` is an inline-`prompt:` agent node under `binding_profile: mock`,
  so it runs against the scripted mock agent with no real LLM. What to look
  for: trigger the pipeline and watch `always` and `after_notify` both
  render as `completed` while `notify` alone renders as a grayed-out
  `skipped` card. Flip `enable_notification` to `true` in
  `example-when-continue.config.json` (or override it per trigger) and
  `notify` runs too, with its actual mocked line reaching `after_notify`
  instead of the empty placeholder.

  N/A for a `demo/pipelines/` end-to-end counterpart (unlike `when-skip`'s
  `when-skip-config` pairing above): `when_false: continue` is a field-level
  variant of the `when:` gate already demoed end-to-end by `when-skip`/
  `when-skip-config`, and its only observable difference — the skip not
  cascading to the consumer — is exactly what this reference pipeline
  isolates. A second full demo scenario would restate that same topology
  with no further integration story to add.
- `example-when-conjunction.yaml` — `start -> always -> premium_stage ->
  after_premium` isolating a `when:` gate that is a conjunction
  (REQ-PIPELINE-142). `premium_stage` carries
  `when: config.enable_stage == true && config.tier == 'premium'`, two
  settings the pipeline declares itself in
  `example-when-conjunction.config.json`, and it runs only when every clause
  holds. The shipped defaults are `enable_stage: true` and `tier: "basic"`, so
  the second clause is false and the gate is false because of that one clause:
  `premium_stage` is `skipped` and `after_premium` is pruned along with it,
  exactly as a false single gate behaves (`when_false` still decides prune or
  continue). It is one gate rather than two gates in a row because a chain is
  not equivalent: the first false gate prunes the second gating node and
  everything below it, so the outcome would depend on node order and each
  node's `when_false`, and one rule would be split across two nodes. Every
  node is a `script`, so the pipeline needs no binding and spends no tokens.
  What to look for: trigger the pipeline and watch `always` complete while
  `premium_stage` and `after_premium` render as grayed-out `skipped` cards.
  Set `tier` to `"premium"` in `example-when-conjunction.config.json` (or
  override it per trigger through the config scope) and both gated nodes run;
  name a key neither source declares in a clause and the pipeline refuses to
  start, naming that clause. The same `&&` applies to an edge `when` and to
  `retry.when`, where a `config.<key>` clause may be mixed with a
  `nodes.<id>.<key>` clause.

  N/A for a `demo/pipelines/` end-to-end counterpart: the conjunction is a
  field-level extension of the `when:` gate that `when-skip`/`when-skip-config`
  already demo end-to-end, and the reference pipeline isolates what it adds.
- `example-agent-watchdog.yaml` — `main -> deploy -> announce` isolating the
  pipeline-level `watchdog:` block: `deploy` exits non-zero with no
  return-code routing (an unhandled runtime failure), so the engine invokes
  the block's bound recovery skill through the existing agent execution path.
  `binding_profile: mock` keeps it runnable out of the box; the scripted
  scenario always signals high confidence, so `deploy` completes with the
  repaired output and `announce` runs afterward instead of the run failing.
  The `watchdog:` block also sets `max_attempts: 2`/`max_budget: 5000`
  (REQ-PIPELINE-063 AC-001's API-metered profile; the subscription-default
  equivalent is `max_attempts: 1` with `max_budget` omitted) -- since
  recovery succeeds on the first attempt here, the extra headroom goes
  unused; see the `agent-watchdog`/`agent-watchdog-unrecoverable` demo
  pipelines for scenarios that actually exercise a second attempt and a
  failed run's `attempts`/`budget_consumed` incident fields.
  What to look for: trigger the pipeline and observe the run ends `completed`;
  `deploy`'s `output_detail` carries `"recovered_by_watchdog": true`.
  The same recovery funnel also re-runs a failed node from a patched copy of
  its assets; see the patched re-run note under the `agent-watchdog` section.
- `example-watchdog-repair.yaml` — `main -> deploy -> announce` isolating the
  pipeline-level `watchdog:` block bound to a repair PIPELINE instead of a
  skill (REQ-EXTENSION-084): `watchdog: {pipeline: reference:example-watchdog-patch}`.
  `deploy` runs the installed script `scripts/flaky-deploy.sh`, which always
  exits non-zero; the engine starts the bound pipeline as a nested run with the
  failed node's evidence as typed inputs, the pipeline publishes a patched
  copy of the script to the run-scoped `patched_copy_dir`, and the engine
  re-runs `deploy` from that copy on its original inputs, so `announce` runs
  afterward. `binding_profile: mock` and no agent node keep it runnable out of
  the box. The bound `example-watchdog-patch.yaml` is the minimal repair
  pipeline: it declares every input the engine passes (the engine's
  `watchdog_repair.REPAIR_INPUT_NAMES`) and carries one script node; a
  repair pipeline for real use adds a repair agent, a regression test that fails on the installed file and passes on the
  patch, and a repair finding (see [repair-finding.md](repair-finding.md)).
  What to look for: trigger the pipeline and observe the run ends `completed`;
  `deploy`'s `output_detail` carries `"recovered_by_watchdog": true` and a
  `patched_copy` naming the run-scoped path and `flaky-deploy.sh`; the
  installed script under `packs/reference/scripts/` is unchanged. A pipeline
  binding never goes through the confidence gate: it writes no
  `signal_confidence`, and a passing patched re-run is the only way it recovers
  a node. When the repair pipeline publishes nothing, or the re-run fails
  within `max_attempts`, the run fails with an incident whose `suggested_fix`
  says so; when a patched copy exists, it also names the attempted patch (the
  patched-copy path, its replaced files and the repair finding path).
  Each attempt's repair run opens from `deploy` in the run monitor (**Open Agent Watchdog repair run**)
  and from `artalized runs repair <run_id> deploy` (REQ-UI-116); see "Open an Agent Watchdog repair run from
  its failed node" and `demo/scripts/watchdog_repair_run_demo.py`.
- `example-watchdog-final-verdict.yaml` — `main -> deploy -> announce` isolating the final repair
  verdict (REQ-PIPELINE-133). `watchdog: {pipeline: reference:example-watchdog-final-verdict-repair,
  max_attempts: 2}` binds a repair pipeline that declares an optional top-level `repair_verdict`
  output and returns the value `final`. `deploy` runs the always-failing `scripts/flaky-deploy.sh`;
  the engine starts the repair once, reads `repair_verdict` from the nested run, sees `final` and
  starts no second attempt, so one of the two allowed attempts is made and `deploy` fails
  terminally (`announce` never runs). The bound `example-watchdog-final-verdict-repair.yaml`
  declares every repair input, including the new `exit_code` (the failed script's process exit code,
  empty when the failure has none), appends one line per attempt to `attempts.log` in its
  `repair_dir`, and publishes no patched copy because the failed script has nothing to fix. Any
  other `repair_verdict` value, an empty value or no such output keeps every attempt up to the cap,
  so every other repair pipeline behaves as before; the verdict never recovers a node. A
  skill-bound watchdog does not read it. `binding_profile: mock` and no agent node keep it
  runnable out of the box.
  What to look for: trigger the pipeline and observe the run ends `failed`; the incident records
  `attempts: 1` and a diagnosis naming the final repair verdict and the `repair_reason` the repair
  pipeline gave (an optional second output that says why no patch was published); `attempts.log` under the run's
  repair directory holds exactly one line, and the exercise `final-verdict-ends-the-recovery-after-one-attempt`
  asserts both.
- `example-watchdog-integration.yaml` — `main -> deploy -> announce` isolating the
  `integration:` field of the pipeline-level `watchdog:` block (REQ-PIPELINE-123):
  `watchdog: {pipeline: reference:example-watchdog-finding-patch, integration:
  reference:example-watchdog-integrate}`. It has the shape of `example-watchdog-repair.yaml`
  (`deploy` runs the always-failing `scripts/flaky-deploy.sh`), but its bound repair pipeline
  `example-watchdog-finding-patch.yaml` also writes a minimal repair finding to
  `finding_path`. A repair that makes the failed node pass again AND leaves a finding is proven:
  the engine records `repair_finding` (the finding path and the integration pipeline) on the
  recovered node run, and once the run has ended the server starts the named integration
  pipeline as a run of its own with `finding_path` as its only input. The integration pipeline
  here, `example-watchdog-integrate.yaml`, is a stand-in for a real
  integration pipeline: one script node reads the finding, prints `integrated
  finding <path>`, and refuses a finding without `schema_version` with the marker
  `patch-integration refused: guard schema_version: ...`, so a refusal reaches incident
  escalation. Neither bound pipeline is user invocable, and neither
  has an agent node, so the whole example runs on the mock profile with no LLM.
  Two switches decide whether the integration run starts: the block field (the pipeline author
  names the integration pipeline) and the operator setting `watchdog_integration` in
  `.artalized/server.json`, which is off by default. With the setting off, the recovered node run
  says the integration was not started and why. Both pipelines are for trusted development
  only: the production integration merges a patch into real remotes, so it needs branch
  protection that admits its identity and runs with `ARTALIZED_SANDBOX=disabled`.
  What to look for: trigger the pipeline and observe the run ends `completed` whether or not
  the setting is on; `deploy`'s `output_detail` carries `"recovered_by_watchdog": true` and a
  `repair_finding` naming the finding file and `reference:example-watchdog-integrate`; with the
  setting on, a second run of `example-watchdog-integrate` appears, started by `watchdog_integration`.
  `example-watchdog-repair.yaml` writes no finding, so it never starts an integration run.
- `example-watchdog-helper-repair.yaml` — `main -> deploy -> announce` isolating a
  repair of a **helper script a node's wrapper runs** (REQ-PIPELINE-099). A
  generated wrapper node keeps its logic in a helper it reaches through the pack
  root (`"$ARTALIZED_PACK_ROOT"/scripts/<file>`), so the broken file is not the
  node's own script. `deploy` runs the installed wrapper
  `scripts/wrapped-deploy.sh`, which runs the helper
  `scripts/wrapped-deploy-helper.sh`; the helper always exits non-zero. The
  engine finds the helper by scanning the installed wrapper's text (one path
  segment below `scripts/` or `scripts/shared/` only), names it in the failure
  evidence beside the script, brief and contract with its pack-relative path
  (`pack_path`), and stages it under its own name. The bound
  `example-watchdog-helper-patch.yaml` (the minimal repair pipeline, as
  `example-watchdog-patch.yaml` is for the script case) publishes a patched copy
  of the **helper**; a patched copy may carry a helper the node runs and still
  refuses any other path. During the re-run the engine exports a shadow pack
  root at `<config_root>/runs/<run_id>/patched-root/<node_id>/` as
  `ARTALIZED_PACK_ROOT`, whose `scripts/` directory holds the patched helper and
  links to everything else, so the wrapper's own path expression is unchanged.
  A helper the wrapper runs from `scripts/shared/<file>` (the generated
  `bootstrap_local.sh`, `bootstrap_local_slot.sh` and `commit_feedback_files.sh`
  wrappers do) is repaired the same way (REQ-PIPELINE-100): the shadow root's
  `scripts/shared/` then becomes a real directory holding the patched file and
  links to the rest of the installed `scripts/shared/`. This demo pipeline
  isolates the top-level case; the `scripts/shared/` case is exercised by
  `pipeline/tests/test_shared_helper_rerun.py`. A helper vendored
  from an upstream package recovers
  the run the same way but is refused at patch integration, which names its
  upstream source.
  `binding_profile: mock` and no agent node keep it runnable out of the box.
  What to look for: trigger the pipeline and observe the run ends `completed`;
  `deploy`'s `output_detail` carries `"recovered_by_watchdog": true` and a
  `patched_copy` whose `replaced_files` is `wrapped-deploy-helper.sh`; the
  installed wrapper and helper under `packs/reference/scripts/` are unchanged.
  An imported module (REQ-PIPELINE-148) is repaired through the same mechanism, so this demo
  covers it without a second pipeline: a Python module a node script imports is listed as a
  `helper_files` row (its `pack_path` may lie outside `scripts/`), a patched copy may carry it, and the
  re-run runs the script from the shadow pack tree. The imported-module case two levels deep is exercised
  by the real-engine test `pipeline/tests/test_imported_module_rerun.py`.
  The helper kind, the `helper_files` evidence key (with its `pack_path`) and the
  `helper_replay` block of the finding (schema version 2) are documented in [repair-finding.md](repair-finding.md).
- `example-interpolated-inputs.yaml` — `start -> agent (interpolate_inputs) +
  agent (read_input)` isolating the opt-in `interpolate_inputs:` field
  (REQ-PIPELINE-065): two sibling inline-prompt agent nodes fed the identical
  `${nodes.begin.output}` upstream value. `summarise_interpolated` declares
  `interpolate_inputs: true` — its resolved `changelog` value is embedded
  directly into the prompt's I/O manifest at build time, and the node
  performs no `read_input` call for that key. `summarise_read_input` omits
  the field (the pre-existing default) — it retrieves the same value via the
  ordinary `read_input` MCP round trip. Both nodes coexist on the one
  pipeline with no code change between runs, directly demonstrating AC-002.
  A benchmark with the real `claude` CLI
  measured interpolate mode at ~2.7x fewer total input tokens and ~2x faster
  wall-clock than read_input mode for a 20K-character value, with stable
  prompt-cache reuse across back-to-back runs of each mode — the benchmark's
  recommended default for a new node with a bounded-size resolved input.
  `binding_profile: mock` keeps it runnable out of the box. What to look for:
  trigger the pipeline and observe both nodes complete. The built prompt
  itself is never persisted (it goes straight to the AI-tool subprocess argv,
  for every binding profile including mock), so the mechanism is observed by
  calling the same production functions the runner calls at dispatch time
  (`resolve_interpolated_inputs` then `_build_io_manifest`) directly against
  this pipeline file: `summarise_interpolated`'s manifest carries an "Inputs
  (interpolated)" section with the resolved changelog text embedded directly
  in it and no `read_input` instruction, while `summarise_read_input`'s
  manifest (same upstream value, field omitted) names only the key and
  instructs `read_input` for it.
- `example-final-message-outputs.yaml` — `start -> agent (final_message) + agent
  (write_output) -> script` isolating the opt-in `output_delivery:` field
  (REQ-PIPELINE-116): two sibling contract-based agent nodes declaring the same
  typed outputs (`summary` string, `keywords` list of strings).
  `summarise_final_message` declares `output_delivery: final_message` — it is
  briefed to end its final message with one fenced `json` block holding both
  keys, is given no `write_output` directive, and its scripted mock workflow
  (`example-final-message-summary`) calls no tool; the engine takes the last
  block from the final message and validates it exactly as it validates
  `write_output` (presence, type, `items`, unknown key, null, retry budget).
  `summarise_write_output` omits the field (the default) and its workflow
  (`example-write-output-summary`) records both keys in one batched
  `write_output` call. A `consume` script reads `summary` of the
  final-message node back out of the variable store. Both modes coexist on the
  one pipeline with no code change between runs. `binding_profile: mock` keeps
  it runnable out of the box. What to look for: trigger the pipeline and observe
  all nodes complete; `summarise_final_message`'s output is the whole final
  message including the fenced block, its run records no `write_output` turn,
  and `${nodes.summarise_final_message.summary}` resolves downstream. The
  recommended default between the two modes is stated in
  [pipeline-authoring.md](pipeline-authoring.md#output-delivery); the
  measurement is in `doc/cost/REQ-PIPELINE-116-benchmark-results.md`.
- `example-deep-audit.yaml` — `start -> fetch (fails, recovered) -> draft (agent,
  final_message) -> check (noop:test sub-run) -> report`, the pipeline a **deep audit**
  (REQ-PIPELINE-152) is planned for. The pipeline defines no audit construct of its own:
  the audit is planned and approved after the fact from recorded runs (`artalized
  deep-audit plan example-deep-audit --node reference:example-deep-audit/draft`, then `deep-audit approve <plan-id>` and
  `deep-audit show <plan-id>`). `fetch` fails terminally and the pipeline-level `watchdog:`
  block recovers it, so the robustness scope has a watchdog recovery to judge. The
  run-auditor's mock workflow places a verdict by an `audit-demo-<scope>` marker in the
  audited node's recorded input (a node id is lower-snake-case and cannot hold one): `draft`
  carries the intent, correctness, efficiency and fit markers and `fetch` the robustness one;
  `check` invokes `noop:test` as a nested sub-run whose nodes the audit can choose like any
  other. `binding_profile: mock` keeps it runnable out of the box. Efficiency is judged only
  against measured history of `[server] analytics_min_sample` executions (default 5); below that the
  plan shows the scope as `not judged` with `insufficient history: ...`. `demo/init.sh`
  records that history by running `example-deep-audit`, `deep-audit-target` and
  `audit-patch-target`. The mock
  auditor reports no token usage, so a verdict's cost reads absent (`not measured`), not
  zero. The end-to-end proof is `server/tests/test_deep_audit_e2e.py`; the user guide is
  [run-audit.md](run-audit.md).
- `example-replay.yaml` — `start -> draft (agent) -> tally (script)`, isolating the node
  `side_effects:` field and node replay (REQ-PIPELINE-108). Both nodes declare
  `side_effects: none`, which makes a recorded execution of each replayable in place. `draft`
  carries an inline `prompt:` (the field a prompt patch replaces) beside its contract and is a
  sampled node: a replay runs it N times per side and stores a per-side distribution. `tally`
  is a deterministic script, so a replay runs it once per side and stores an output diff
  instead. `binding_profile: mock` keeps it runnable out of the box; the mock agent echoes an
  inline prompt verbatim ahead of a fixed body and does no real drafting, so a patched replay
  differs from the original only by the echoed prompt text and shows the replay mechanics, not an
  improvement.
  What to look for: trigger the pipeline, then replay its `draft` execution from the node
  history screen, `artalized replay <node_run_id>` or `demo/scripts/replay_demo.py`; the full
  walkthrough is [Node replay (REQ-PIPELINE-108)](#node-replay-req-pipeline-108).
- `example-shared-session.yaml` + `example-shared-session.context.md` —
  `start -> describe -> refine`, both agent nodes, isolating the `context:
  shared` session mode: `refine` declares `context: shared` and resumes
  `describe`'s own AI-tool session instead of starting a new one, so it can
  read `describe`'s prior reasoning and turns with nothing re-stated in
  `additional_context`. `describe` declares `context: fresh` — the chain's
  first node has no predecessor session to resume, the one place `fresh` is
  the correct choice in this chain. Both nodes also carry an explicit
  per-node `model: sonnet`, the sibling construct this pipeline demonstrates
  alongside session mode. This is the first pipeline in either the `demo` or
  `reference` pack to declare `context: shared`, and the sibling
  `example-shared-session.context.md` is the first `<pipeline>.context.md`
  file in the tree: the run-level overview a `context: shared` session loads
  once, at the first LLM call, instead of every node's own prompt restating
  it (`doc/design.md`'s "Interaction with context modes";
  `doc/nodes/agent.md`'s agent lifecycle step 2). `binding_profile: mock`
  keeps it runnable out of the box, each node resolving to its own scripted
  mock workflow. What to look for: trigger the pipeline and observe both
  nodes complete; the interior mechanism (which session id each node's
  invocation actually resumes) is not surfaced by the run monitor today —
  observe it instead by reading the two nodes' resolved `context:` values in
  the pipeline YAML itself, or by tracing the AI-tool session id the engine
  passes at dispatch time for each node.

  A fan-out interior node cannot safely default
  to `context: shared` the way a sequential node can — there is no live
  predecessor session at that position for the engine's "resume the first
  declared upstream" rule to resolve — so this reference pipeline is kept a
  strict linear chain rather than also demonstrating that boundary case; see
  `doc/nodes/agent.md`'s Gotchas entry for the caveat in prose.
- `example-fan-out-interior-agent.yaml` and `example-fan-out-interior-pipeline.yaml`
  — the fan-out-interior-`agent` and fan-out-interior-`pipeline` constructs,
  covered in full under "fanout-merge" below rather than repeated here.
- `example-generated-pack.yaml` — the cross-pack call into a pack an extension
  generates, covered in full under its own generated-pack section below rather
  than repeated here.
- `example-bounded-retry.yaml` — `start -> attempt -> decide -> downstream`,
  `decide` re-entering at `attempt` isolating a node-level `retry:` block
  (REQ-EXTENSION-026). `decide` declares typed output `verdict` and carries
  `retry: {max_attempts: 2, from: attempt, when: nodes.decide.verdict ==
  'retry'}`; a scripted counter answers "retry" on the first two attempts and
  "ok" on the third, so `attempt`/`decide` each run three times total before
  the bound and the condition agree to stop, and `downstream` runs exactly
  once, after the final attempt settles. Each attempt is its own `node_runs`
  row (`short_id` suffixed with the attempt number), never overwriting a
  prior attempt's record. What to look for: trigger the pipeline and watch
  the run monitor render three distinct `decide` attempt cards before
  `downstream` completes; re-trigger and the same three-attempt sequence
  repeats, because the scripted counter resets itself on settling.
- `example-fan-out-branch-retry.yaml` — `start -> fan-out (items, concurrency: sequential) ->
  attempt -> decide -> settle -> merge -> report`, isolating a `retry:` block on a node inside a
  fan-out branch. `decide` carries `retry: {max_attempts: 2, from: attempt, when:
  nodes.decide.verdict == 'retry'}`, which repeats steps of its own branch only, with a count per
  branch. The script answers "retry" twice and then "ok" for the item `flaky`, and "ok" at once for
  `steady`: the first branch runs `attempt`/`decide` three times, the second once, and `settle` runs
  once per branch. What to look for: `steady` starts only after the retries of `flaky` have ended;
  every attempt is its own `node_runs` row with the branch in `item_key` and the number in `attempt`;
  and `report` prints `verdicts: ['ok', 'ok']`, one entry per branch from its last attempt.
- `example-retry-budget-setting.yaml` + `example-retry-budget-setting.config.json` — `start -> attempt
  -> decide -> downstream` isolating a retry budget taken from a declared setting (REQ-PIPELINE-145).
  `decide` carries `retry: {max_attempts: {setting: orchestrator.max_iterations, offset: 1}, from:
  attempt, when: nodes.decide.verdict == 'retry'}` and always answers `retry`, so the number of times
  `attempt`/`decide` run is the budget plus one: with the declared default `1` the budget is `2` and
  each runs three times. The engine reads the run's value of the setting when the run starts, records
  the resolved budget on the run (`runs.get` returns `retry_budgets` with the setting, the offset, the
  value read and `max_attempts`), and the run monitor shows "attempt N of 2". What to look for:
  trigger the pipeline and count three `decide` cards; trigger it again with `--config
  orchestrator.max_iterations=3` and count five, with no regeneration or pipeline edit. A setting the
  pipeline does not declare, one that is not a number or holds a value that is not a whole number,
  or an offset that makes the budget negative refuses the run at startup naming the node.
- `example-output-retry-budget.yaml` — `start -> select -> consume`,
  isolating runtime output-contract enforcement of an agent node's *content*
  (REQ-EXTENSION-036). Two constructs sit side by side here. First, the
  `example-select-identifiers` contract declares its `IDENTIFIERS` output as
  `{type: list, items: {type: string, pattern: "^\\S+$"}}`: the engine already
  validated captured agent outputs on node exit, but a bare `type: list`
  accepted any list and a bare `type: string` accepted any string, so a
  one-element list holding a prose paragraph passed. The `items`/`pattern`
  keys constrain every element to a single whitespace-free token, and a
  non-conforming element fails the node with the structured
  `output_validation_failed` envelope naming the offending index and value.
  Second, the `select` agent node carries `retry_budget: 1` — a per-node
  ceiling on how many times the engine re-prompts THIS node in-turn (same
  session, validation error injected as context) when its own captured
  outputs fail schema validation, overriding the engine-wide
  `ARTALIZED_AGENT_OUTPUT_RETRY_BUDGET` default for this node only. Do not
  confuse `retry_budget:` with the `retry:` block of
  `example-bounded-retry.yaml` above: `retry:` re-enters an *upstream* node
  in a *new* `node_run`, `retry_budget:` re-prompts *this* agent in-turn and
  only on an output-schema failure. What to look for: trigger the pipeline
  and watch `select` complete on its first attempt (the scripted workflow
  writes a conforming list, so no re-prompt is spent) and `consume` receive
  the validated identifiers; edit the mock workflow to write a prose element
  instead and the node fails with the element-level envelope after
  exhausting its single re-prompt.
- `example-exercises.yaml` — `start -> intake -> route -> {escalate_handler |
  standard_handler}`, isolating the pipeline's own named exercises
  (REQ-PLATFORM-060): the sibling `example-exercises.exercises.json` declares
  one exercise per branch plus one mode asserted through checks alone. See
  [example-exercises](#example-exercises) for what each exercise demonstrates
  and how to run them.
- `example-model-when.yaml` — `start -> classify -> review`, isolating the
  `model_when:` field (REQ-PIPELINE-095): `review` declares `model: opus` and
  takes `haiku` while `nodes.classify.size == 'small'`, decided when the node
  is dispatched, so one node serves both kinds of work. `classify` answers
  `small`. Under the `mock` binding no model is called; the run shows the
  declaration passing startup validation and the node completing.
- `example-conditional-edge.yaml` — `start -> assess -> {approved ->
  after_approved | escalate -> after_escalate}`, plus an unconditional
  `audit` sibling, isolating the deterministic edge condition
  (REQ-EXTENSION-026): the `input:` map entry's object form `{from, when}`
  gates a consumer's edge on an upstream node's own typed output, evaluated
  at edge-traversal time (once the producer has completed and its outputs
  are stored) — contrast `example-when.yaml`'s node-level gate, evaluated
  once at startup against `.artalized/config.json` and applying to every
  edge into the gated node. `assess` declares typed output `verdict` and
  answers "approve"; `approved`'s edge condition
  (`nodes.assess.verdict == 'approve'`) is true and it runs, while
  `escalate`'s edge condition (`nodes.assess.verdict == 'escalate'`) is
  false, so `escalate` and its descendant `after_escalate` are suppressed
  via branch-suppression (a `skipped` node_run row, not the `when:`-gate's
  hard error). `assess` also carries a `retry: {max_attempts: 0, from:
  begin, when: nodes.assess.verdict == 'escalate'}` block reading the SAME
  key its two edge conditions read; `max_attempts: 0` means it never
  actually retries -- it is declared solely so this repository's stub-run
  path-enumeration tooling can independently steer each condition's own
  outcome (a standalone edge condition with no co-located
  `retry:` cannot have its false outcome independently exercised by that
  tooling today). What to look for: trigger the pipeline and watch the
  monitor render `audit`/`assess`/`approved`/`after_approved` as completed
  while `escalate` and `after_escalate` appear as distinct grayed-out
  `skipped` cards.

- `example-required-edge.yaml` — `start -> context -> select -> {left_first -> left_second | right_first ->
  right_second} -> join`, isolating the `required` edge (REQ-EXTENSION-148): an `input:` entry
  `{from, required: true}` makes a node follow its producer's own state, so the later nodes of an untaken
  choice arm are skipped with the arm's first node even though they also read `context`, a live node before
  the choice. See [example-required-edge](#example-required-edge).

- `example-base-session.yaml` — `start -> base -> sibling -> downstream`,
  plus a `stamp` script feeding `sibling`, isolating the `base_session:`
  field on a `shared`-context agent node (REQ-PIPELINE-078). `base` starts a
  fresh session; `sibling` declares `context: shared` with `base_session`
  omitted, defaulting to `predecessor` — the first upstream, in input
  declaration order, that records a session (REQ-PIPELINE-084). Its first
  declared input is the `stamp` script, which records none, so the choice
  skips it and resumes `base`, identically in every run; `downstream`
  declares `context: shared` with `base_session: base`, naming `base`
  directly instead of `sibling`. All three nodes are sequential (not
  concurrent), the shape the concurrency refusal must still accept. What to
  look for: register and run the pipeline — it passes startup validation
  (an invalid or non-upstream `base_session`, one named by two
  concurrently-executable nodes, or a `shared` node whose upstreams are all
  scripts, is refused before any node runs) and
  completes on the mock binding. **Scope note**: the mock agent CLI
  (`mock/artalized_mock/main.py`) has no session concept and accepts no
  `--resume` flag — `--resume` is only ever emitted on the real-AI-tool CLI
  path. A `binding_profile: mock` run of this pipeline exercises the
  declaration and its startup validation, not an actual resumed transcript;
  proving `downstream` really inherits `base`'s context (rather than
  `sibling`'s) requires a real-AI-tool run. See
  [doc/nodes/agent.md](nodes/agent.md)'s Gotchas section for the same
  caveat.
- `example-pipeline-base-session.yaml` — `start -> base -> sub (pipeline:
  example-pipeline-base-session-callee)` isolating a `pipeline` node handing
  its own `base_session:` down across the nested-run boundary
  (REQ-PIPELINE-079). `base` starts a fresh session; `sub` names `base`
  directly via `base_session`, and the callee — shipped at the workspace
  level as `.artalized/pipelines/example-pipeline-base-session-callee.yaml`,
  since a `pipeline:` node reference only resolves against
  `.artalized/pipelines/`, never a sibling pack's own `pipelines/` directory
  — declares a pipeline-level `session` input (`type: session, source:
  caller`) and consumes it via `base_session: inputs.caller_session` on its
  own `shared`-context node. Register both pipelines together. What to look
  for: trigger the pipeline and observe the run completes, with the `sub`
  node's own child run (the callee) reaching `completed`. **Scope note**:
  same as `example-base-session.yaml` above — the mock agent CLI has no
  `--resume` flag, so this exercises the cross-boundary declaration and its
  startup validation (an unpaired caller `base_session` or callee `session`
  input is refused before any node runs), not an actual resumed transcript.
  See [doc/nodes/pipeline.md](nodes/pipeline.md)'s Gotchas section for the
  same caveat.
- `example-fork-session.yaml` — `start -> base -> reviews (fan-out: design,
  tests) -> review -> sync -> summary` isolating the three engine-controlled
  session constructs of REQ-PIPELINE-083 together, the way they are meant to
  be used. `base` prepares one session; each `review` branch and the
  `summary` declare `context: fork` with `base_session: base`, so they all
  start from a copy of `base`'s session while `base` itself stays unchanged
  — which is why two concurrent branches may fork one base, where the same
  base named by two concurrent `shared` nodes is refused. The pipeline
  declares `agent_environment: isolated` (no workspace or user instruction
  files, settings, plugins or MCP servers load into any node; isolated is the
  engine default since REQ-PIPELINE-117, declared here to show the construct,
  and a pipeline that needs the ambient environment declares
  `agent_environment: ambient` with an `agent_environment_reason` instead) and each agent
  node declares `tools: [Read]` as its only, pre-allowed built-in tool. What
  to look for: register and run the pipeline — it passes startup validation
  and completes on the mock binding with both `review` branches and the
  `summary` completed. **Scope note**: the mock agent runs no real session,
  so this run proves the declarations and their validation, not a forked
  transcript; a fork on a stand-in AI tool proceeds without a base session by
  design. The `default` binding (`ai_tool: claude`) applies the fork,
  isolation and tool set to real sessions. See [doc/nodes/agent.md](nodes/agent.md)
  for `context: fork` and `tools:`, and
  [doc/nodes/README.md](nodes/README.md#pipeline-level-agent-environment) for
  `agent_environment`.
- `example-isolated-context.yaml` — `start -> step -> override` isolating the
  two lists that make `agent_environment: isolated` selective instead of all
  or nothing (REQ-PIPELINE-085). The pipeline declares `mcp_servers:
  [reference-tools]` and `instruction_files: [CLAUDE.md]` as every
  AI-invoking node's default; `step` declares neither and inherits both;
  `override` declares `mcp_servers: []` (no MCP server) and
  `instruction_files: [".claude/rules/*.md"]`, replacing the defaults for
  that node only. What to look for: register and run the pipeline — it passes
  startup validation and completes on the mock binding with both agent nodes
  completed; open it in the pipeline editor and "Copy to workspace" — the
  copy keeps both lists, `override`'s empty `mcp_servers: []` included.
  **Scope note**: the mock agent runs no real session and loads nothing, so
  the declarations are not resolved against the workspace under this
  binding. The `default` binding (`ai_tool: claude`) resolves and loads them,
  and startup refuses the pipeline — naming the node and the missing server
  or file — until the workspace configures a `reference-tools` MCP server and
  holds a `CLAUDE.md` and `.claude/rules/*.md`. See
  [doc/nodes/README.md](nodes/README.md#selecting-what-an-isolated-pipeline-loads).
- `example-optional-instruction-files.yaml` — `start -> step` isolating
  `optional_instruction_files` (REQ-PIPELINE-150). The pipeline runs
  `agent_environment: isolated` and declares two optional entries as `step`'s default:
  `docs/optional-context/project-notes.md`, which `demo/setup.sh` writes into the demo workspace,
  and `docs/optional-context/release-notes.md`, which is deliberately absent. An absent entry loads
  nothing and is not a startup refusal. The present file opens with a YAML frontmatter block that is
  removed before the file enters a prompt. What to look for: register and run the pipeline — it
  completes on the mock binding despite the absent file, and the run row records the two entries at
  level `pipeline`; run `python demo/scripts/show_context_sources.py --db
  <workspace>/.artalized/state.db --pipeline-id example-optional-instruction-files` to print them. **Scope note**: the mock agent runs no real session and loads nothing, so this
  proves the declaration parses and startup is lenient; switch to the `default` binding
  (`ai_tool: claude`) to load the present file and see the `optional:<entry>` sources on the node's
  offered-context record.
- `example-repositories.yaml` — `start -> write -> review -> check` isolating a node granted a
  second repository (REQ-PIPELINE-153). `demo/setup.sh` creates `reference-companion`, a git
  checkout beside the workspace, declares it in `repositories.json` and links
  `docs/linked-context/planning-notes.md` into it; `demo/register.sh` grants the `reference` pack the
  `repositories` capability. `write` (script) is granted the repository and appends a line through the
  link into it; `review` (agent, isolated) is granted it too and lists the link as an instruction file;
  `check` (script) names no repository and succeeds only when the link is present while its target is a
  missing path. What to look for: run `example-repositories` on the mock binding. The
  `planning-notes.md` in the companion repository (`<demo workspace>-planning/`) gains a line,
  and `check` reports the link as present with a missing target. **Scope note**: the mock agent
  loads no instruction text, so `review` proves the declaration passes startup and the node
  completes; the `default` binding (`ai_tool: claude`) loads the linked file into its session. Without
  the declaration, startup refuses the pipeline, naming the node and the repository.
- `example-context-presets.yaml` — `start -> step -> override -> bare` isolating
  the named project-context presets that make `agent_environment: isolated`
  selective without spelling out file paths (REQ-PIPELINE-124). The pipeline
  declares `context_sources: [project_memory, local_memory]` (the workspace
  `CLAUDE.md` and `CLAUDE.local.md`) as every AI-invoking node's default;
  `step` declares nothing and inherits it; `override` declares
  `context_sources: [rules]` (the `.claude/rules/*.md` files), replacing the
  default for that node only; `bare` declares `context_sources: []` and loads no
  project context. Presets resolve leniently: a preset whose file the workspace
  lacks loads nothing and is not a startup refusal, the tool-managed
  block inside a memory file is left out of the loaded text, and nothing outside
  the workspace is read. What to look for: register and run the pipeline — it
  completes on the mock binding with all three agent nodes completed, and the run
  row records each node's effective sources with their level (`pipeline` for
  `step`, `node` for `override` and `bare`); run `python
  demo/scripts/show_context_sources.py --db <workspace>/.artalized/state.db` to
  print that record and, for a run on a real `claude` binding, the prefix tokens
  attributed to each source. Open the pipeline in the editor and "Copy to
  workspace": the copy keeps the pipeline's presets and `bare`'s empty list. To
  see the workspace default, copy `demo/fixtures/agent-context.yaml`
  (`context_sources: [project_memory]`) to
  `<workspace>/.artalized/agent-context.yaml` and run again: a node that
  declares nothing at any level now records level `workspace`, while the nodes
  here, which declare their own or inherit the pipeline's, are unchanged.
  `demo/setup.sh` does not install that file because several demo pipelines bind
  real `claude` and a workspace default would change their prompts and
  definition hashes. **Scope note**: the mock agent runs no real session and
  loads nothing, so this proves the declarations parse, inherit, replace and are
  recorded with their level, not loaded text; the `default` binding (`ai_tool:
  claude`) loads the presets into real sessions. See
  [doc/nodes/README.md](nodes/README.md#selecting-what-an-isolated-pipeline-loads).
- `example-project-overlay.yaml` — `start -> step -> override` isolating the
  project overlay: a small committed file that adds `mcp_servers`,
  `instruction_files` and `tools` to a pack pipeline without the project
  owning a copy of it (REQ-PIPELINE-120). The pipeline file itself declares
  none of the three. `demo/setup.sh` writes the overlay
  `.artalized/overlays/reference/example-project-overlay.yaml` into the demo
  workspace (source: `demo/fixtures/overlays/reference/`), which sets
  `mcp_servers: [reference-tools]` and `tools: [Read, Grep]` as the pipeline
  defaults and replaces `tools` for `override` with `[Read]`; it also writes a
  stand-in `reference-tools` server to the workspace `.mcp.json`, because an
  overlay naming a server configured nowhere is refused. What to look for:
  register and run the pipeline — it passes startup and completes on the mock
  binding with both agent nodes completed, and the run records the overlay it
  applied; run `python demo/scripts/show_run_overlays.py --db
  <workspace>/.artalized/state.db` to print that record (overlay file, content
  hash, the changed AI-invoking node ids `step` and `override`, and per node and
  field the base value, the effective value and the overlay entry that set it).
  The same record is what the UI marks (REQ-UI-119): open the finished run in the run
  monitor and select `step` or `override` — the Configuration section starts with a "Set by
  a project overlay" marker naming the overlay file, then per field the entry that set it
  (`tools` at pipeline level, `nodes.override.tools` at node level), the base (`none`, the
  pack declared nothing) and the effective value (`[Read, Grep]` for `step`, `[Read]` for
  `override`); `begin` shows no marker. Open the pipeline in the editor and select the same
  nodes: the Properties panel shows the same marker for the overlay on disk now, and saving
  the pipeline writes none of those values into its file. An overlay the engine would refuse
  appears in the editor's findings panel as a fatal `parse-error` naming the overlay file and
  the entry, on open, without a save. In the offline Flutter demo (`lib/main_demo.dart`) launch
  `example-project-overlay` and open its run, or open it in the editor, to see the same
  markers from the fake services in `lib/src/demo/demo_project_overlay.dart`. Edit the overlay while
  a run is in flight: that run is unaffected and the next run takes the edit.
  Add a node id the pipeline does not have, or `model: haiku`, to the overlay
  and the next run is refused at startup, naming the overlay file and the
  entry; the pack's own file stays byte-identical throughout. **Scope note**:
  the mock agent runs no real session and loads nothing, so this proves the
  overlay is found, validated, merged and recorded, not a loaded server; the
  `default` binding (`ai_tool: claude`) loads the overlaid server and tools
  into real sessions. See
  [doc/nodes/README.md](nodes/README.md#overlaying-agent-context-from-the-project)
  and, for when to choose an overlay, [the handbook](pipeline-authoring.md#project-overlays).
- `demo/scripts/doctor_overlay_demo.py` — `artalized doctor` reporting a stale project overlay
  (REQ-CLI-030). It builds a throwaway workspace (the demo workspace and its working
  `example-project-overlay` overlay are never touched) holding a copy of that overlay for the
  `reference` pack, and runs `artalized doctor` in it: one `PASS` line, `1 project overlay file(s)
  checked against their pipelines`. It then replaces the overlay with a stale one (a node id
  `example-project-overlay` does not have, a field outside `mcp_servers`, `instruction_files` and
  `tools`, and an MCP server configured nowhere) and adds an orphan overlay for a pipeline the pack
  does not ship, and runs doctor again: a `FAIL` per file, each naming the overlay file and every
  failing entry (not only the first), the orphan naming that the pack has no such pipeline, and
  exit code 1. It asserts all of that and removes the workspace. Run it with
  `python demo/scripts/doctor_overlay_demo.py`; it needs no server and no run. These are the same
  messages the engine's startup refusal gives for the first problem; see
  [doctor.md](doctor.md#pipeline-overlays). Doctor is a CLI-only diagnostic, so there is no
  pipeline, Flutter fake service or node reference page for it.
- `example-single-shot.yaml` — `start -> summarize (single_shot agent) -> judge (single_shot agent_router) ->
  approved | rejected` isolating the `single_shot:` declaration (REQ-FEATURE-004). `summarize`
  declares `single_shot: true` and one typed `summary` output from its contract; `judge` is a
  single-shot agent_router node that picks the `approved` or `rejected` branch from the summary. Under the
  `default` binding (`ai_tool: claude`) each node is one Messages API request when the server
  environment holds `ARTALIZED_MESSAGES_API_KEY` (or `ANTHROPIC_API_KEY`), and otherwise a Claude
  Code session with a fallback notice; the path is recorded per node run as `served_by`. Under the
  `mock` binding (the demo default) both nodes run on the scripted mock backend, so the run
  completes with no network call and no credential and `served_by` stays empty. What to look for:
  register and run the pipeline, see `judge` route to `approved` and `rejected` stay not started,
  then read [doc/nodes/agent.md](nodes/agent.md#single-shot-nodes-single_shot) for the conflicts
  startup refuses and [doc/assistant-backends.md](assistant-backends.md#messages-api-backend) for the
  backend. The field needs no client UI, so there is no Flutter fake service for it.
- `example-batch.yaml` — `start -> branches (parallel fan-out) -> translate (single_shot + batch agent)
  -> sync (merge) -> report` isolating the `batch:` declaration (REQ-PIPELINE-131). `translate`
  declares `single_shot: true` and `batch: true` and runs once per branch (`bonjour`, `hallo`) with one
  typed `translation` output from its contract; `sync` closes the region and `report` runs after every
  branch answered. Under the `default` binding (`ai_tool: claude`) the branches' invocations are the
  requests of one Message Batches job at half price: the run parks in `waiting_for_batch` with the
  job's submission time, holds no engine worker or lane slot, and resumes when the job ends (within
  24 hours, most within an hour), so that binding needs `ARTALIZED_MESSAGES_API_KEY` (or
  `ANTHROPIC_API_KEY`) in the server environment and startup refuses without it. Under the `mock`
  binding (the demo default) the node runs on the scripted mock backend, so the run completes at once
  with no network call, no credential and no wait. What to look for: register and run the pipeline and
  see both `translate` branches and `report` complete, then read
  [doc/nodes/agent.md](nodes/agent.md#batch-nodes-batch) for what startup refuses and
  [doc/assistant-backends.md](assistant-backends.md#message-batches-backend) for the waiting run and
  its limits. The waiting state needs no new client control, so there is no Flutter fake service for it.
- `example-cache-ttl.yaml` — `start -> base -> continued (shared) ->
  branched (fork) -> plain (shared)` isolating the optional `cache_ttl:`
  field at both the pipeline and node level (REQ-PIPELINE-088). The
  pipeline declares `cache_ttl: 5m` as its default; `continued` names its
  own `cache_ttl: 1h`, overriding the default; `branched` and `plain`
  declare no `cache_ttl` of their own, so both inherit the pipeline-level
  `5m`. Which Claude Code CLI env var a node's resolved TTL is injected as
  depends on its `context:`, not on whether it overrode the value:
  `continued` and `plain` are both main-conversation sessions and receive
  `CLAUDE_CODE_PROMPT_CACHE_TTL`; `branched` declares `context: fork` and so
  falls in the CLI's "everything else" bucket, receiving
  `CLAUDE_CODE_SUBAGENT_PROMPT_CACHE_TTL` instead despite resolving to the
  same `5m` value as `plain`. What to look for: register and run the
  pipeline — it passes startup validation (an invalid `cache_ttl` value, or
  one declared on a non-AI-invoking node type, is refused before any node
  runs) and completes on the mock binding. **Scope note**: the mock agent
  CLI takes no cache-TTL flag or env var, so a `binding_profile: mock` run
  of this pipeline exercises the declaration and its startup validation,
  not an observed env var on a real request — that is covered directly by
  `pipeline/tests/test_cache_ttl.py`'s unit tests against the runner's
  env-injection helper. See [doc/nodes/agent.md](nodes/agent.md)'s "Where
  `cache_ttl` is honored" section for the full env-var mapping.
- `example-pipeline-model.yaml` — `start -> base -> continued (shared)` and
  `base -> branched (fork)` isolating the pipeline-level `model:` default and
  shared/fork model inheritance (REQ-PIPELINE-095). The pipeline declares
  `model: haiku`, which `base` takes because it declares no model of its own;
  `branched` forks `base` and declares none either, so it inherits `base`'s
  model instead of switching; `continued` names `model: sonnet` and
  `model_reason:`, marking the mid-session switch as deliberate so the startup
  cross-model warning (the base session's prompt cache is lost) is silenced.
  The offline Flutter demo's `narrate` node shows the served-model mismatch
  warning (tier `sonnet` requested `claude-sonnet-4-6`, served
  `claude-sonnet-5`) as a stderr line in its output stream.
  What to look for: register and run the pipeline — it passes startup
  validation and completes on the mock binding. **Scope note**: the mock agent
  ignores the model tier, so the run exercises the declarations, not the
  resolved `--model`; that is covered by
  `pipeline/tests/test_pipeline_model.py`.
- `example-single-shot-caching.yaml` — `start -> single_shot` and `start ->
  multi_turn` isolating the engine's automatic prompt-caching decision for
  single-shot agent nodes (REQ-PIPELINE-091). Both nodes share one prompt and
  one input. `single_shot` declares `tools: []`, delivers its input through
  `interpolate_inputs: true` and declares no outputs, so the engine can prove
  it makes exactly one model call that no downstream node resumes; its
  `claude` subprocess is spawned with `DISABLE_PROMPT_CACHING=1`, avoiding a
  cache write that could never be read back. `multi_turn` omits `tools:` and
  reads its input via `read_input`, so it does not qualify and caching stays
  on. No authoring field is involved: the decision is derived from existing
  fields and the session graph. What to look for: on the `mock` binding the
  engine logs `Prompt caching disabled for agent node single_shot: single-shot
  ...` at run start and names no other node. **Scope note**: the mock agent
  spawns no `claude` subprocess, so the mock run shows only the
  classification, not the env var. On the `default` binding (`ai_tool:
  claude`), open both nodes' usage records: `single_shot` shows zero
  `usage_cache_creation_tokens` and zero `usage_cache_read_tokens`, while
  `multi_turn` shows non-zero cache activity. See
  [doc/nodes/agent.md](nodes/agent.md)'s "When prompt caching is disabled
  (single-shot nodes)" section for the full qualification rule. Since
  REQ-EXTENSION-049 a pipeline (or node) that declares no `cache_ttl` at all
  inherits the engine-wide default (`ARTALIZED_DEFAULT_CACHE_TTL`, built-in
  `5m`, chosen from measured cache misses),
  so the third tier of the chain is node, pipeline, then engine default; the
  pipeline-level `5m` here still wins over it.
- `example-cache-lapse.yaml` — `start -> base -> resumed (shared)` plus
  `base -> fresh (fresh context)` isolating prompt-cache lapse detection
  (REQ-PIPELINE-089). Before `resumed` issues `--resume`, the engine compares
  the time since `base` completed against the effective cache TTL (no
  `cache_ttl:` is declared, so the engine's 5m default) and, on a lapse, records the
  predecessor, elapsed time and TTL on the node's usage ledger row; the
  server usage payload exposes it as `usage.cache_lapse` and the UI
  inspector's Overview tab shows a cache-lapse line, distinguishing a lapsed
  re-write from a normal cache write. `fresh` declares `context: fresh`, so it
  resumes nothing and is never flagged. What to look for: launch the engine
  with `ARTALIZED_CACHE_LAPSE_CLOCK_OFFSET_SECONDS=400` (a demo/test-only clock
  shift, since idling past 5m is impractical), run the pipeline, and open
  `resumed` in the inspector — it names `base` as the predecessor; `base` and
  `fresh` show no marker. Without the variable the run completes with no
  marker. The offline Flutter demo seeds the same line on a running node.
  **Scope note**: detection is timestamp arithmetic, so it behaves the same on
  the mock binding, but the mock agent pays no real cache re-write; the
  check is detection only and never re-warms the cache. See
  [doc/nodes/agent.md](nodes/agent.md) Gotchas.

Every PR that introduces a new node construct must add a
matching minimal pipeline here.

### Client-facing capabilities shipped by the reference pack

Besides pipelines, the reference pack demonstrates the other thing a pack can
ship: **client-facing capabilities**. These are not node constructs and appear
in no pipeline — a capability is server-side logic a pack exposes directly to
clients through the generic `pack.query` / `pack.subscribe` verbs (see
[the server WebSocket API](server-websocket-api.md)). The pack declares two in
[packs/reference/capabilities.json](../packs/reference/capabilities.json),
both served by the single handler
[scripts/branch-graph.py](../packs/reference/scripts/branch-graph.py):

- `branch-graph` (`kind: query`) — returns the workspace's local git branches
  with their tip commit and subject. Accepts an optional
  `{"include_remote": true}` parameter to include remote-tracking branches.
- `branch-graph-live` (`kind: subscribe`) — the same graph as a live feed: an
  initial snapshot on subscribe, then a fresh graph each time the workspace's
  git refs change (`watch: {"type": "git.refs"}`). It takes no parameters: one
  invocation serves every subscriber, so the snapshot and every update are
  produced the same way.

One handler serves both because the two kinds differ only in *when* the platform
calls a handler, never in what it does.

The capabilities come with the pack and need no registration step — and, the
pack being first-party, no install either: they are read from the platform
pack source the moment the workspace declares the pack. Capabilities are not
pipelines. To exercise a handler directly, without a server
or a client, invoke it through the engine:

```bash
# from the demo workspace root
artalized-engine capability-invoke reference branch-graph \
    --workspace /tmp/artalized-demo

# the subscribe capability's handler is the same call its snapshot makes
artalized-engine capability-invoke reference branch-graph-live \
    --workspace /tmp/artalized-demo

# the query capability takes parameters; the subscribe one does not
artalized-engine capability-invoke reference branch-graph \
    --workspace /tmp/artalized-demo --params '{"include_remote": true}'
```

Each prints a JSON envelope carrying the handler's `result`. What to look for:
the branch list matches `git branch` in that workspace; creating a branch and
re-invoking shows the new branch; and adding a capability to
`capabilities.json` plus a handler script makes it invocable immediately, with
no engine or server change.

Invoking a handler through the engine proves the pack's own logic works, but it
runs with no server, no client and no identity — which is not how a client
reaches a capability. To drive them the way a real add-on does, over a live
authenticated connection and through the platform's grant model, run the add-on
demo client (steps 5 and 6 of its run):

```bash
# Server, workspace and pipelines, all on the fixture identities:
./demo/launch.sh --dev-identities --no-flutter

python demo/scripts/addon_capability_demo.py \
    --owner-id-token demo-owner-token \
    --addon-id-token demo-addon-token \
    --addon-identity atlas@addons.example
```

What to look for in those two sections:

- **Step 3 refuses the capability, step 5 serves it.** Both send the same
  `pack.query` request, built once in the script and sent twice on the same open
  add-on connection — same socket, same session token, same message — with
  nothing but the grant changed between the two sends. The first is refused
  `capability_not_granted`; the second, after the operator granted `read` on that
  one workspace, returns the graph. The grant is what unlocked it — not the
  connection, and not the pack.
- **The served graph is the demo workspace's.** Step 5 prints each branch with its
  tip commit and subject, then checks the names against the workspace's own refs
  and aborts if they differ. It closes by naming the workspace it checked; run
  `git branch` there and you are looking at the same list the pack computed.
- **Step 6's snapshot arrives unrequested, and so does the update.** Subscribing
  returns `pack.subscribed` and then a `pack.update` snapshot produced by the very
  call `pack.query` makes. The script then creates a branch in the workspace; the
  `git.refs` watch fires and the server pushes a fresh graph carrying it, with no
  second request. The branch is deleted again, so the run leaves the workspace as
  it found it and is repeatable.

Every step asserts rather than narrates: an unexpected reply aborts the run
naming the step, what was expected and what arrived, so this path is a standing
regression gate for the add-on ecosystem rather than a walkthrough. The same
path runs headlessly in
[server/tests/integration/test_addon_capability_demo_path.py](../server/tests/integration/test_addon_capability_demo_path.py),
which executes the demo client's own stage function against a real server.

---

## Noop Pack

The `noop` pack at [packs/noop/](../packs/noop/) ships the platform's
placeholder pack: two do-nothing node scripts plus one pipeline, `test.yaml`.
It is first-party like the reference pack, so `demo/setup.sh` declares it
rather than installing it and `demo/register.sh` names the pack, which registers
`noop-test` in the demo workspace. Its two node scripts are read from the
platform pack source at run time; a sandboxed pack script gets a read-only bind
scoped to its own pack directory and nothing else outside the workspace.

**Topology**:

```text
[pass (script)] --> [echo (script)]
```

**Nodes**:

- `pass` (`script`, [packs/noop/scripts/pass.sh](../packs/noop/scripts/pass.sh))
  — reads stdin and writes it back unchanged, succeeding without doing any work. As
  the pipeline's first node it has no upstream, so it emits a fixed
  `[noop-pass] no upstream input` marker rather than nothing. It is the smallest
  end-to-end proof that the engine, the run monitor and the UI agree on a successful
  run. Both noop scripts are POSIX shell: a script node runs in a sandbox whose `PATH`
  holds only the base runtime, so a machine with no system `python3` can still run it.
- `echo` (`script`, [packs/noop/scripts/echo.sh](../packs/noop/scripts/echo.sh))
  — consumes `${nodes.pass.output}` and re-emits it with an `echo: ` prefix. The
  prefix is what makes edge traversal observable: the downstream output differs from
  the upstream one, so seeing `echo: [noop-pass] no upstream input` proves the edge
  carried the value, with no AI tool involved.

Both nodes reference their script by its pack **address**
(`noop:scripts/*.sh`), the same convention the `git-ops` pack uses. This is
load-bearing: the engine resolves a `<pack>:<relative>` `script:` value through
the pack's layers -- authored, fetched, or the platform for a first-party pack
-- and otherwise runs the value as an inline shell body. A source-tree path
such as `packs/noop/scripts/pass.sh` therefore does not fail loudly — it is
executed as a shell command and exits 127.
[test_demo_pack_pipelines.py](../pipeline/tests/test_demo_pack_pipelines.py) asserts
that every path-shaped `script:` in every pipeline the demo's packs register resolves
to a real file in the deployed workspace.

**What to look for**: trigger `noop-test` from the launcher and the run reaches a
terminal success in under a second with no LLM, no binding profile and no workspace
state, with `pass` showing the marker and `echo` showing the prefixed copy of it. Use
it to check that a freshly launched demo stack is wired end to end before blaming a
scenario pipeline for a failure.

---

## hitl-dialogue

**Purpose**: Demonstrates multi-turn human-agent dialogue using chained
interactive script nodes (`type: script` + `interactive: true` --
REQ-PIPELINE-027). A three-turn Weekend Trip Planner that pauses three times to
collect user input — a destination, activity preferences, and finally a
structured travel-mode choice. `hitl` was REQ-UI-033's retired node kind:
interactivity is a node property (`interactive: true`), not a separate node
type.

**File**: [demo/pipelines/hitl-dialogue.yaml](../demo/pipelines/hitl-dialogue.yaml)

**Topology**:

```text
[start:main] --> [ask_destination (script,interactive)] --> [ask_activities (script,interactive)] --> [ask_travel_mode (script,interactive)]
```

**Nodes**:

- `begin` (`start`) — manual trigger entry point.
- `ask_destination` (`script`, `interactive: true`) — first interactive gate.
  Collects a travel destination preference from the user via the dialog
  channel (`ARTALIZED_DIALOG_DIR`).
- `ask_activities` (`script`, `interactive: true`) — second interactive gate.
  Collects activity preferences from the user via the same mechanism.
- `ask_travel_mode` (`script`, `interactive: true`) — third interactive gate.
  Writes a structured `choice` content block (REQ-SERVER-009) into
  `request.json` alongside the legacy free-text `prompt`, offering three
  labeled travel-mode options. The dialog engine threads the block through
  to the `hitl_items` row untouched; the server's `hitl.get_chunk` response
  surfaces it on the turn's final chunk (see "Rich prompt content
  (`content_blocks`)" in [doc/server-websocket-api.md](server-websocket-api.md#rich-prompt-content-content_blocks)).

**What to look for**:

- `ask_travel_mode`'s prompt carries a `content_blocks` array with one
  `choice` block (`driving` / `train` / `flying`) — a v1 text-only client
  still sees the free-text `content`; a `content_blocks`-aware client (see
  [`hitl_client.py --choice`](#hitl-demo-client-demoscriptshitl_clientpy))
  additionally renders the labeled options and answers via the
  `selected_choice` field on `hitl.respond.*`, validated server-side against
  the offered options (`invalid_choice` on a mismatch).

- Dialog-channel-native handling (the script itself writes the prompt and
  waits for the response via `ARTALIZED_DIALOG_DIR`) — the engine polls the
  channel and drives the gather/poll/respond cycle around the running script
  (REQ-PIPELINE-027 / REQ-PIPELINE-038).
- The single per-node thread (REQ-UI-050) carries the HITL conversation: each
  pause renders its prompt and reply in one chronological node thread. The
  agent's prompt and the human's reply are distinct turns — the prompt block
  shows only the agent question and the reply shows once as its own bubble (the
  reply is not echoed back into the prompt text).
- Output and conversation share one surface (REQ-UI-050 AC-020): selecting a
  HITL gate or an interactive node in the run monitor renders the full unified
  thread inline in the detail pane — output log, conversation bubbles, and the
  reply controls — with no separate "Respond in thread" / "View threads"
  navigation hop. The thread stays inline across the node's whole lifecycle —
  while it runs between dialogue turns and after it reaches a terminal state —
  not only while it is paused; the reconstructed conversation never collapses to
  the "No output recorded" empty state when the node resumes (bug-010). The same
  thread view opens from the thread-list drawer as a standalone screen. The
  reply controls adapt to the pause: a plain text gate shows a single
  submit-and-resume control, while a draft under review shows Send (iterate) and
  Accept (approve) (REQ-UI-050 AC-021). With the reply field focused, `Ctrl+Enter`
  triggers the active primary control (submit-and-resume, or Send when a draft is
  under review) without reaching for the pointer; plain `Enter` inserts a newline
  (REQ-UI-050 AC-022).
- Reopening a node thread after it has run replays the full conversation
  read-only: the thread loads its durable history via `hitl.history` on open
  (REQ-UI-050 AC-016), so an already-running or terminal node shows every prior
  prompt and reply in order — not an empty thread. Open the thread from the
  thread-list drawer on a completed node to see the whole exchange restored.
- Opening a node while it is *still paused* (`hitl_needed`) shows the live input
  box and Accept button, not just a read-only prompt: the `hitl.history`
  response carries the resolved `node_run_id`, so the thread is immediately
  interactive regardless of which entry point opened it (drawer or run monitor).
- Three consecutive HITL pauses visible in the UI run monitor.

---

## review-gate

**Purpose**: Demonstrates the explicit node interaction model
(REQ-PIPELINE-051): a node's declarative output contract (`produces:`) and a
dedicated `type: review` human approve/reject gate on a producer node's
output, as a visible, deterministic DAG step distinct from an interactive
agent's `human_input` dialogue.

**File**: [demo/pipelines/review-gate.yaml](../demo/pipelines/review-gate.yaml)

**Topology**:

```text
[start:main] --> [draft_patch (script)] --> [gate (review)] --> [publish (script)]
```

**Nodes**:

- `begin` (`start`) — manual trigger entry point.
- `draft_patch` (`script`) — drafts a patch. Declares an output contract via
  `produces:`: `in_band: true` (the patch summary text) plus a declared
  `out_of_band` path (the file the patch would touch) — both channels a
  downstream review node can show. Round-trips
  `ARTALIZED_ADDITIONAL_CONTEXT` so a rejection's feedback is visible in the
  revised patch on re-run.
- `gate` (`review`) — pauses for a human approve/reject decision on
  `draft_patch`'s output, recorded as a `hitl_items` row exactly like any
  other HITL pause (AC-003, "reusing the existing `hitl_items` lifecycle").
  Approving routes `draft_patch`'s output downstream to `publish`; rejecting
  re-runs `draft_patch` directly (not through the DAG scheduler — a bounded,
  direct re-invocation, mirroring the Agent Watchdog recovery precedent)
  with the human's feedback injected, then re-opens a fresh review turn on
  the revised patch (AC-004).
- `publish` (`script`) — runs only once `gate` is approved; echoes the
  approved patch.

**Approve, reject, or approve with an edit**: `gate` takes three decisions
through the one `hitl.review.decide` call. Approve forwards `draft_patch`'s
output. Reject (with feedback) re-runs `draft_patch` and opens a fresh turn on
the revised patch. Approve with an edit (REQ-SERVER-041, `review_client.py
--decision approved --edited-output '{"output": "..."}'`) passes the
reviewer's own output to `publish` at once, without a re-run: `draft_patch` is
not run again, and the `gate` node-run records the edit, the original output
and the deciding identity as a `review_edited_approval` detail, which
`node_history.get` shows apart from a plain approval and from a rejection.

**What to look for**:

- `draft_patch`'s `produces:` block in the YAML — the declarative output
  contract every node now carries (defaulting to in-band-only when omitted,
  so no pre-existing pipeline needed to change).
- Drive the decision headlessly with
  [`review_client.py`](#review-decision-demo-client-demoscriptsreview_clientpy):
  reject once with feedback to see the loop-back (a fresh `gate` turn opens
  on the revised patch), then approve to see the run reach `publish`
  (AC-005 — no UI session required for either step).
- In the Flutter client, `gate`'s pause renders a **distinct approve/reject
  panel** — showing `draft_patch`'s in-band output and declared
  out-of-band paths, with an Approve button and a Reject button gated on a
  required feedback field — never the ordinary agent-dialogue reply/accept
  control. "Approve an artifact and proceed" is never presented as the same
  action as "answer the agent's question" (AC-006).
- A pipeline referencing `${nodes.<id>.output}` from a node whose `produces:`
  declares no in-band output refuses to start at registration, naming the
  offending reference (AC-002) — try adding `produces: {in_band: false}` to
  `draft_patch` without routing it through a `review` node first (a `script`
  node consuming `${nodes.draft_patch.output}` directly) to see the startup
  error; a `review` node is explicitly exempt from this check.
- Run it in a linked worktree to watch the worktree being held while the gate is
  open: see [Worktree occupancy](#worktree-occupancy).

---

## decision-form

**Purpose**: Demonstrates a review gate that shows the decision form its
producer declares (REQ-PIPELINE-129): instead of one free-form blob to approve
or reject, the reviewer sees one row per ingredient, picks a choice for each
and may add a comment, and approves with those edits in one decision.

**File**: [demo/pipelines/decision-form.yaml](../demo/pipelines/decision-form.yaml)

**Topology**:

```text
[start:main] --> [check_recipe (script)] --> [gate (review)] --> [publish (script)]
```

**Nodes**:

- `begin` (`start`) — manual trigger entry point.
- `check_recipe` (`script`) — checks a recipe against the pantry and writes a
  typed `rows` output (`item`, `note`, `decision`, `comment` per ingredient) to
  `$ARTALIZED_OUTPUT_FILE`. Its `produces.decision_form` names the list
  (`rows`), the row label (`item`), a read-only context line (`note`), one
  closed choice (`decision`: `keep`, `swap` or `drop`) and one text field
  (`comment`). The engine cross-checks the form against the `outputs:` schema at
  startup and validates the rows on node exit.
- `gate` (`review`) — pauses on `${nodes.check_recipe.rows}`. A typed-rows
  producer feeds the gate through `rows`; the implicit `output` reference is
  rejected for a script node that declares `outputs:`. The review block carries
  the decision form so a client can render it.
- `publish` (`script`) — runs once `gate` is approved; echoes the reviewed rows.

**What to look for**:

- In the Flutter client, `gate`'s pause renders the decision form: a row per
  ingredient with a choice control and a comment field, while `item` and `note`
  stay read-only. Approving sends only the edited rows; `check_recipe` is not
  run again and `publish` receives the edited rows. Rejecting re-runs
  `check_recipe` with the feedback and discards any row edits. The offline
  Flutter demo serves a pending review with a decision form, so the panel can
  be tried without a server.
- Drive it headlessly with
  [`review_client.py`](#review-decision-demo-client-demoscriptsreview_clientpy):
  `--decision approved --row 0:decision=swap --row 2:comment="no eggs left"`.
  The client refuses an unknown row, a key that is not editable and a choice
  outside `keep`/`swap`/`drop` before sending anything; the server enforces the
  same form on an edited approval, including a change to `item` or `note`.
- The reference-pack counterpart, `example-decision-form.yaml`, isolates the
  same construct (see the [Reference Pack](#reference-pack) section).

---

## Worktree occupancy

**Purpose**: Shows the server reporting which run holds each git worktree
(REQ-PLATFORM-058): the public `worktrees.list` verb, the additive
`worktree_lock_changed` frame on a project-scoped `runs.subscribe`, and the
`artalized worktrees` command.

**Pipeline**: [review-gate](#review-gate), unchanged. It is a pure script plus a
review gate with no LLM, and it holds its worktree for as long as the gate stays
open, which gives an observer all the time it needs. No new pipeline, node
construct or Flutter fake service is involved.

**Scripted check**: [demo/scripts/worktree_occupancy_demo.py](../demo/scripts/worktree_occupancy_demo.py)
creates (or reuses) a linked worktree at `<workspace>/.worktrees/occupancy-demo`
and walks the whole sequence, exiting non-zero on any mismatch:

```bash
python3 demo/scripts/worktree_occupancy_demo.py --project-id <project id> \
    [--url ws://127.0.0.1:8765] [--session-token <token>]
```

1. `worktrees.list` is empty.
2. `review-gate` is triggered with that worktree as its invocation `cwd`; a
   `worktree_lock_changed` frame with `change: acquired` arrives and the review
   gate opens.
3. `worktrees.list` names the worktree, the run id and `review-gate`.
4. The run is cancelled at the gate (release-on-cancel); a `released` frame
   arrives.
5. `worktrees.list` is empty again.

**Manual equivalent**:

```bash
cd <workspace>/.worktrees/occupancy-demo && artalized run review-gate -d
artalized worktrees          # from anywhere in the project: the worktree is held
# cancel the run or decide the gate, then:
artalized worktrees          # the empty-state line
```

A second run started in the same worktree while the first is held is refused with
`failure_kind: worktree_locked` naming the holding run. See
[Worktree occupancy](server-websocket-api.md#worktree-occupancy-worktreeslist) for
the wire contract.


---

## Lines of work

**Purpose**: Shows the server grouping runs into lines of work (REQ-PLATFORM-059): a pack's
`line_of_work` manifest declaration, the public `lines.list` verb, the additive
`line_of_work_changed` frame on a project-scoped `runs.subscribe`, and the `artalized lines`
command.

**Pipelines**: the two reference-pack stage pipelines `example-line-of-work-plan` and
`example-line-of-work-build` (see [Reference Pack](#reference-pack)). The `reference` pack
declares them as the stages `plan` then `build` of one line, keyed on the shared `item`
input, with the `depends_on` input supplying dependency edges. Both are no-LLM script
pipelines. The other reference pipelines declare no line, so each of their runs appears as its
own single-run line.

**Scripted check**: [demo/scripts/lines_of_work_demo.py](../demo/scripts/lines_of_work_demo.py),
exiting non-zero on any mismatch:

```bash
python3 demo/scripts/lines_of_work_demo.py --project-id <project id> \
    [--url ws://127.0.0.1:8765] [--session-token <token>]
```

1. Plan then build are triggered for one `item`; a second item runs build with
   `depends_on` naming the first.
2. `lines.list` returns one line `reference:<item>` with stages `plan`, `build`, both runs as
   members and `current_stage: build`.
3. The second item's line carries an edge to `reference:<item>` with `has_runs: true`.
4. A `line_of_work_changed` frame observed on the project subscription is printed.

**Manual equivalent**:

```bash
artalized run example-line-of-work-plan alpha    # free text fills the first external text input, item
artalized run example-line-of-work-build alpha
artalized lines
```

Dependency edges need the second input (`depends_on`), which the scripted check sets over the
wire; the CLI free-text form fills only `item`.

`artalized lines` prints one row per line (line, stage, state, run count, worktree, last
activity), ordered waiting-on-a-human first, then idle-longest, then the rest by most recent
activity; `--json` prints the `lines_list` message verbatim. A project with no runs prints
`No lines of work in this project.`

**Wire messages**: see
[Lines of work](server-websocket-api.md#lines-of-work-lineslist) for `lines.list` and
`line_of_work_changed`.

**Demo surfaces not changed**: `demo/pipelines/` (the construct lives in the reference pack the
demo installs), the client repository's `lib/src/demo/` (not applicable: no UI surface), `doc/nodes/` (no node type
change).

---

## agent-dialogue

**Purpose**: Demonstrates a conversational interactive **agent** node driven by
the engine-shipped `human_input` MCP tool (REQ-PIPELINE-048). The agent-side
counterpart to [hitl-dialogue](#hitl-dialogue): where that pipeline chains two
interactive *script* nodes, this one holds a multi-turn dialogue inside a single
*agent* node. A Travel Concierge asks the user where they want to go and on what
dates, then writes a short trip plan reflecting their answers. The binding also
sets `streaming: true` (REQ-PIPELINE-059), so this is the demo's out-of-the-box
example of an interactive agent node whose reasoning/tool-call activity streams
live between `human_input` turns, reachable via the node thread's "Show
reasoning" toggle.

**File**: [demo/pipelines/agent-dialogue.yaml](../demo/pipelines/agent-dialogue.yaml)

**Topology**:

```text
[begin:start] --> [concierge (agent, interactive: true)]
```

**Nodes**:

- `begin` (`start`) — manual trigger entry point.
- `concierge` (`agent`, `interactive: true`) — interactive agent gate. The
  engine starts the node's MCP server with `--interactive`, advertising the
  `human_input` tool. The agent calls `human_input` twice (destination, then
  dates); each call creates a `hitl_items` row, transitions the node-run
  `running -> hitl_needed`, and blocks until the human replies in the monitor,
  then resumes. Under `binding_profile: mock` the `concierge` contract resolves
  to the scripted `mock-workflows/concierge.yaml`, so the dialogue runs out of
  the box without a real LLM. The mock scenario scripts reasoning/tool-call
  lines (via a per-step `stdout` field) before and between the two
  `human_input` calls, and again before the final `write_output`.

**What to look for**:

- The same `hitl_items` table and node-run lifecycle as interactive script
  nodes — agent and script interactivity share one mechanism (REQ-PIPELINE-048).
- The unified node thread (REQ-UI-050) surfaces each prompt. Because the
  concierge asks a plain question with no artifact under review, the thread
  renders a single **submit-and-resume** control (no separate Accept): typing an
  answer and pressing **Send** persists the reply (`hitl.respond.message`) and
  resolves the turn (`hitl.respond.accept`) in one step, so the engine's
  `human_input` tool reads the answer back and the agent continues (REQ-UI-050
  AC-021). A bare message alone would leave the node paused until the HITL
  timeout — the dead-end arch-006 fixed. The two-button Send/Accept bar appears
  only when a draft artifact is under review (Send=iterate, Accept=approve).
- Two consecutive pauses (`turn_index` 0 then 1) on the single `concierge`
  node, with the agent's output streaming across the pauses, before the run
  completes with the trip plan echoing the final reply.
- The reasoning/tool-call lines never appear interleaved with the prompt/reply
  bubbles (REQ-PIPELINE-059 AC-003) — the node thread renders only the
  conversation by default. Open "Show reasoning" (collapsed/OFF by default,
  and only present once the run has actually emitted reasoning) to see the
  scripted lines in a separate, de-emphasized panel; the panel replays the
  same way when the completed run is reopened.
- **Docked launch panel, binding-profile choice and monitor indicator
  (REQ-UI-064, REQ-UI-086)**: pressing **Run** on `agent-dialogue` in the
  pipelines table opens the docked launch panel beside the table (a
  full-width sheet below the compact breakpoint) rather than a full-screen
  dialog, so the table stays visible while the panel is open. The panel's
  explain header shows the pipeline's summary (from its leading comment
  block), its node count, that it "pauses for input" (derived from
  `concierge`'s `interactive: true`), and a topology preview of
  `begin -> concierge`. Beneath that, because this pipeline ships both
  `agent-dialogue.mock.binding.yaml` and `agent-dialogue.default.binding.yaml`,
  the form surfaces a "Binding profile" selector defaulting to
  "Mock (scripted)" (the YAML's declared `binding_profile: mock`); switching
  it to "Real (live LLM)" applies the `default` binding to that one run
  only — the choice is never written back to the pipeline YAML. Note that the
  `default` binding resolves `concierge` to `acme:concierge`, a
  workflow the demo pack deliberately does not ship (see the header of
  `demo/bindings/agent-dialogue.default.binding.yaml`), so in the stock demo
  workspace a "Real" launch fails startup validation with "Workflow directory
  missing". That is the expected demo behavior, and the run still records
  and displays its "Real" badge — which is what this part of the demo exists
  to show. Whichever profile was actually used is then shown as a
  "Mock" / "Real" badge next to the run selector in the run monitor, so a
  reviewer can tell a scripted mock run from a live-LLM run at a glance
  without inspecting the YAML. The panel's footer states the projected run
  number and run lane (e.g. "Will start run #3 on lane main") — a
  client-side projection, not a promise; a concurrent trigger can shift the
  real number by one.
  Note that `agent-dialogue` declares no pipeline-level `inputs:` — against
  a real server the panel shows only the binding-profile selector and a
  "declares no pre-launch inputs" line beneath it, with no other fields. The
  representative input set (a required choice with no default, an optional
  choice with a default, a text field, a ranged number, a boolean, a branch
  picker and one dynamic row) that the panel *does* show beneath the selector
  when running against the **offline demo** is a property of the offline
  demo's launcher fake (`DemoPipelineLauncherApiService`, keyed to this
  pipeline's id), not of the pipeline itself — it exists to make every input
  type exercisable without a live server. A reader running the live demo
  should not be surprised to see the plain selector-only form instead.

## inline-prompt-agent

**Purpose**: Demonstrates the inline-prompt form of `type: agent` nodes
(REQ-PIPELINE-036). An agent node can carry its instructions directly in the
pipeline YAML via a `prompt:` field instead of delegating to a workflow-pack
skill via `contract:`. The inline prompt undergoes the same `${...}` variable
resolution as `input:` values, so upstream outputs and pipeline variables can
be embedded naturally.

**File**: [demo/pipelines/inline-prompt-agent.yaml](../demo/pipelines/inline-prompt-agent.yaml)

**Topology**:

```text
[begin:start] --> [summarise (agent, inline-prompt)] --> [translate (agent, inline-prompt)]
```

**Nodes**:

- `begin` (`start`) — manual trigger entry point.
- `summarise` (`agent`) — inline-prompt agent. Its `prompt:` field embeds the
  output of `begin` via `${nodes.begin.output}`, instructing the agent to
  summarize the input in one sentence. No `contract:` is declared; the binding
  selects the executor directly.
- `translate` (`agent`) — inline-prompt agent. Its `prompt:` field references
  both `${nodes.summarise.output}` (the upstream result) and
  `${pipeline.target_lang}` (a pipeline variable), translating the summary into
  the configured target language.

**What to look for**:

- The `prompt:` field on both `summarise` and `translate` nodes resolves
  `${...}` expressions at runtime — the same mechanism used by `input:` values.
- No `contract:` or `resolve:` entries are needed; inline-prompt nodes pass
  the resolved prompt string directly to the configured AI tool as its `-p`
  argument.
- Under `binding_profile: mock` the `artalized-mock-agent` executable receives
  `--prompt <resolved-prompt>` instead of `--skill <name>`, so the pipeline
  runs out of the box without a real LLM.

---

## agent-credentials

**Purpose**: Demonstrates an `agent` node declaring a GitHub credential. An agent
node receives only the platform's enumerated credential injection, which does not
include `GH_TOKEN`; `capabilities.credentials` is how it asks for more. Two
inline-prompt agent nodes run the same job, one declaring `credentials: [GH_TOKEN]`
and one declaring nothing.

**File**: [demo/pipelines/agent-credentials.yaml](../demo/pipelines/agent-credentials.yaml)

**Topology**:

```text
[begin:start] --> [granted_agent (agent, credentials: [GH_TOKEN])]
              \-> [denied_agent (agent, no capabilities)]
```

**Nodes**:

- `begin` (`start`) — manual trigger entry point.
- `granted_agent` (`agent`) — declares `capabilities.credentials: [GH_TOKEN]`. When
  operator policy conveys it, the token is present in this node's environment.
- `denied_agent` (`agent`) — the identical node declaring nothing; it never receives
  `GH_TOKEN`.

**What to look for**:

- Only `credentials` is declarable on an agent node. Declaring `network` or
  `executables` there is refused when the pipeline loads, and so is `capabilities` on
  an `agent_router` node.
- The declaration is a request, never a self-grant. Export
  `ARTALIZED_NODE_CAPABILITY_CREDENTIALS=NO_PROXY` for the server and re-run:
  `granted_agent` no longer receives `GH_TOKEN`, with a warning on its stderr and no
  change to its YAML.
- A node that fails after being conveyed the credential lists it in the run
  monitor's Failure Detail under granted capabilities (`credential:GH_TOKEN` beside
  `network`); the offline demo shows this on the `open_pull_request` node.
- How the login reaches `granted_agent`: an operator-exported `GH_TOKEN` is conveyed as
  is. With none exported, the engine resolves your `gh` login on the host when the node
  starts and conveys it only under the `github_session` grant. The demo pipeline is a
  workspace-local pipeline that belongs to no pack (`pack: artalized/demo` is only a
  display badge), so only the unqualified grant covers it:
  `artalized pack grant --capability github_session`. That grant covers every pack on the
  server too; undo it with `artalized pack revoke --capability github_session`. Without it
  the node's stderr carries a warning naming the grant command. `denied_agent` receives no
  login either way. See [the github_session grant](configuration.md#the-github_session-grant).
- The mock agent runs no real AI tool, so this pipeline cannot show the environment
  itself; the reference pipeline `example-agent-credentials` documents the same
  construct in isolation, and the engine tests assert the environment difference.

---

## agent-streaming

**Purpose**: Demonstrates live streaming of agent reasoning/tool-call output to
the run monitor. The `streaming` capability is a per-binding runtime mode: when
the resolved binding sets `streaming: true`, the engine invokes the agent tool
with a streaming output format, parses each incremental reasoning/tool-call
event, emits it over the run-monitor websocket as it is produced, and persists
it so a run opened after completion replays the full stream. The final
structured node output is unchanged.

**File**: [demo/pipelines/agent-streaming.yaml](../demo/pipelines/agent-streaming.yaml)

**Topology**:

```text
[begin:start] --> [narrate (streaming agent)]
```

**Nodes**:

- `begin` (`start`) — manual trigger entry point.
- `narrate` (`agent`) — non-interactive agent resolved to a mock workflow whose
  multi-line output represents several reasoning steps and a tool-call summary.

**What to look for**:

- The mock binding sets `streaming: true`. Trigger the pipeline (`artalized run
  agent-streaming`, per the CLI-invocation convention above) and open the
  `narrate` node in the run monitor **while it runs**: the reasoning/tool-call
  lines appear incrementally in the detail pane rather than the "No output
  recorded for this node." placeholder.
- Reopen the run **after it completes**: the detail pane replays the full
  persisted stream (each incremental line), driven by `runs.get`, not only the
  final structured result.
- The `narrate` node's thread (inspector **Thread** tab) replays the same persisted stream when
  opened after (or during) the run: the `hitl.history` response carries the
  node run's `output_chunks`, so the thread seeds the streamed transcript —
  thinking segments and answer text — instead of showing "No activity yet."
- The node's final structured `output` is unchanged from a non-streaming run —
  streaming and chunk persistence are additive visibility, not a different
  result.
- With `binding_profile: mock` the `artalized-mock-agent` output is split into
  ordered chunks deterministically, so the streaming path runs without a real
  LLM.

---

## node-usage

**Purpose**: Demonstrates per-node token usage, reported cost and served-model
observability (REQ-PIPELINE-076). The engine captures token usage and served
model from a real agent tool -- from its stream-json events on a streaming
binding (live, per message) and from its `--output-format json` envelope once
at completion on a non-streaming one -- persists them on the
node's `node_runs` row, exposes them on `runs.get` and the live
`node_run_state_changed` broadcast, and the run monitor renders them
per-node, live while a node is still running, plus a server-computed
run-level total.

**File**: [demo/pipelines/node-usage.yaml](../demo/pipelines/node-usage.yaml)

**Topology**:

```text
[begin:start] --> [narrate (agent, larger)] --> [analyse (agent, smaller)] --> [record (script, no usage)]
```

**Nodes**:

- `begin` (`start`) — manual trigger entry point; the pipeline declares no
  `inputs:`, so it triggers with no input.
- `narrate` (`agent`) — a deliberately long, detailed prompt (contract
  `narrate`), so it reports visibly more input/output tokens than `analyse`.
- `analyse` (`agent`) — a short one-sentence-summary prompt (contract
  `analyse`), reporting visibly fewer tokens — the two nodes' figures are
  meant to differ enough to read at a glance which one cost more.
- `record` (`script`, `demo/scripts/build.py`) — a deterministic script tool.
  It never reports usage under any binding profile: this is the "not
  reported" half of the absent-vs-zero distinction (AC-005), on a node that
  completed successfully and simply has nothing to report.

**What to look for**:

- Unlike most demo pipelines, this one defaults to `binding_profile: default`
  (real `claude` invocations), not `mock` — the scripted
  `artalized-mock-agent` never emits a `usage` block, so a mock run would
  show every node as unreported and could not demonstrate the feature. A
  `.mock.binding.yaml` is still shipped for parity/CI, but run this one under
  `default` (`artalized run node-usage`) to see genuine
  figures.
- Open `narrate` **while it runs**: the node detail panel's Usage
  sub-section and the compact card caption tick up live, before the node
  completes (AC-004) — the same `node_run_state_changed` broadcast that
  updates status carries the current usage.
- Compare `narrate`'s and `analyse`'s Usage sections once both complete:
  `narrate` reports visibly more input/output tokens (AC-003/AC-006, served
  model shown on both).
- Open `record`'s detail panel: its Usage sub-section reads "not reported"
  for every figure and the served model, never `0` — even though the node
  completed successfully (AC-005).
- The run monitor's header shows the run-level total (`usage_total`), summed
  server-side across `narrate` and `analyse` only — `record` contributes
  nothing to it, matching its own "not reported" figures.
- Headless parity (AC-005): `python3 demo/scripts/trigger_and_watch.py
  --pipeline-config node-usage.yaml` prints each node transition with its
  usage fields inline (`usage[in=... out=... cost=... model=...]`), reading
  `none` for an unreported figure — never a false `0` — matching the UI.

---

## output-schema-retry

**Purpose**: Demonstrates REQ-PIPELINE-082's `node_run_usage` invocation
ledger on a single node run that spans more than one AI-tool invocation: an
`agent` node whose first attempt fails REQ-PIPELINE-033 AC-008 output-schema
validation, is retried by the engine's bounded retry (reusing the same
`node_run_id`, never overwriting the first attempt's ledger row), and
succeeds on its second attempt.

**File**: [demo/pipelines/output-schema-retry.yaml](../demo/pipelines/output-schema-retry.yaml)

**Topology**:

```text
[begin:start] --> [summarise (agent, retries once on schema-invalid output)] --> [publish (script)]
```

**Nodes**:

- `begin` (`start`) — manual trigger entry point; the pipeline declares no
  `inputs:`, so it triggers with no input.
- `summarise` (`agent`, contract `summarise`) — declares a typed output
  schema (`summary`, required string) in its contract. Bound to the demo's
  `mock:flaky-summary` scenario: the first invocation writes no output at
  all, so schema validation fails on the missing required key; the engine's
  AC-008 bounded retry re-invokes the same session with the validation error
  appended to context, and the scenario's other branch recognizes that
  injected "failed schema validation" text and writes the required key, so
  the node completes on its second invocation.
- `publish` (`script`) — runs once, after `summarise` settles; declares the
  run's final result.

**What to look for**:

- Open `summarise` in the run monitor: the DAG card shows an "x2"
  invocation-count badge next to its usage caption (REQ-PIPELINE-082 AC-004)
  — one node run, two `node_run_usage` ledger rows.
- Open the node's detail panel (Overview tab): the Invocations sub-section
  lists both attempts — attempt 1, kind `agent_node`, outcome `error`; and
  attempt 1 again (same attempt number, a different ledger row), kind
  `output_schema_retry`, outcome `success` — each with its own tokens, cost
  and served model. Neither row overwrites the other.
- The node's summed Usage section (and the run-level total) reflect BOTH
  attempts' tokens added together, never just the last one — the ledger, not
  a single overwritten counter, is what the summary aggregates
  (REQ-PIPELINE-082 AC-001/AC-003).
- Headless parity: `python3 demo/scripts/trigger_and_watch.py
  --pipeline-config output-schema-retry.yaml` prints `invocations: 2` under
  `summarise`'s transition, followed by one line per attempt (attempt
  number, kind, outcome, tokens, cost, model) — the same per-attempt
  breakdown the UI's Invocations sub-section renders, reading headless.
- Runs under `binding_profile: mock` out of the box — no real LLM needed.
- Call-node roll-up (REQ-PIPELINE-126): for a pipeline that calls a child pipeline (a `pipeline`
  node), the ledger reports per call node the turns, tokens and cost of every node run of the
  child it ran, at any depth (`pipeline/artalized_pipeline/usage_rollup.py`,
  `query_call_node_usage`). `tools/skill_pipeline_parity.py` reads that roll-up instead of
  summing the run's `node_run_usage` rows per node id, so two child pipelines that both have a
  `body` node no longer merge into one entry.

---

## shared-context-base

**Purpose**: Demonstrates a downstream agent node naming its base session
explicitly via `base_session:` (REQ-PIPELINE-078), so it resumes a specific
prior session instead of always chaining off its immediate predecessor.

**File**: [demo/pipelines/shared-context-base.yaml](../demo/pipelines/shared-context-base.yaml)

**Topology**:

```text
[main:start] --> [plan (agent, fresh)] --> [note (agent, shared, predecessor)] --> [apply (agent, shared, base_session: plan)]
```

**Nodes**:

- `plan` (`agent`) — starts a fresh session (`contract: analyse`).
- `note` (`agent`) — `context: shared` with `base_session` omitted, so it
  defaults to `predecessor` and resumes `plan`'s session — today's implicit
  chain behavior, stated explicitly for contrast with `apply` below.
- `apply` (`agent`) — `context: shared` with `base_session: plan`, so it
  resumes `plan`'s session directly rather than `note`'s. Whatever `note`
  said along the way never reaches `apply`. Carries `result: true`, so its
  output is the run result.

**What to look for**:

- Register and run the pipeline (`artalized run
  shared-context-base`). It passes startup validation — `apply`'s
  `base_session: plan` names a real, upstream, non-concurrently-contended
  node — and completes on the mock binding.
- Open the pipeline in the editor: `apply`'s node panel shows the
  fresh/shared context toggle set to shared, with the base-session choice
  set to the specific node `plan` rather than the chained default; `note`'s
  panel shows the same toggle with the default (chained) choice.
- **Scope note**: the mock agent CLI has no session concept and accepts no
  `--resume` flag. This pipeline exercises the `base_session` declaration
  and its startup validation on `binding_profile: mock`, not an actual
  resumed transcript — proving `apply` really inherits `plan`'s context
  (rather than `note`'s) requires a real-AI-tool run. See the reference
  pack's `example-base-session` (below) for the same construct isolated to
  its minimal shape, and [doc/nodes/agent.md](nodes/agent.md)'s Gotchas
  section for the same caveat stated once, canonically.

---

## forked-review

**Purpose**: Demonstrates reviewing one change from several angles by forking a
single prepared session (REQ-PIPELINE-083), instead of starting every reviewer
cold and having each rediscover the change on its own.

**File**: [demo/pipelines/forked-review.yaml](../demo/pipelines/forked-review.yaml)

**Topology**:

```text
[main:start] --> [prepare (agent, fresh)] --> [angles (fan-out: correctness, tests)]
    --> [review (agent, fork: prepare)] --> [collect (merge)] --> [verdict (agent, fork: prepare)]
```

**Nodes**:

- `prepare` (`agent`) — loads the change once, in a fresh session
  (`contract: analyse`).
- `angles` (`fan-out`) — two static items, one branch per review angle.
- `review` (`agent`) — `context: fork` with `base_session: prepare`: each
  branch starts from a copy of `prepare`'s session and leaves it unchanged, so
  the concurrent branches never see or disturb each other. Naming the
  base is required here: a branch's first upstream is the fan-out node, which
  records no session.
- `collect` (`merge`) — joins the branches.
- `verdict` (`agent`) — forks `prepare` too, receiving the collected reviews as
  input rather than as inherited conversation. Carries `result: true`.

The pipeline declares `agent_environment: isolated` (also the engine default
when the field is absent, REQ-PIPELINE-117), so no node loads the
demo workspace's instruction files, settings, plugins or MCP servers, and each
agent node declares `tools: [Read]` as its only, pre-allowed built-in tool.

**What to look for**:

- Register and run the pipeline (`artalized run
  forked-review`). It passes startup validation — concurrent forks of one
  base are accepted, where the same base named by two concurrent `shared`
  nodes would be refused — and completes on the mock binding with both
  branches and the `verdict` completed.
- **Scope note**: the mock agent runs no real session, so this demonstrates the
  declarations and their validation, not a forked transcript. Run it on the
  `default` binding (`ai_tool: claude`) to see each branch start with
  `prepare`'s context already in place.

---

## Pipeline efficiency check (REQ-PIPELINE-114)

**Purpose**: Demonstrates `artalized-engine check-efficiency`, the deterministic check that
applies the computable rules of the [pipeline authoring handbook](pipeline-authoring.md) to a
pipeline definition and its agent contracts before the pipeline spends any tokens. It makes no AI
call. Each finding names the node, a severity and the handbook section of the rule.

**Files**: [demo/pipelines/forked-review.yaml](../demo/pipelines/forked-review.yaml) (every agent
node declares an output and a tool set), [demo/pipelines/agent-dialogue.yaml](../demo/pipelines/agent-dialogue.yaml)
(an agent node with no declared tool set) and
[packs/artalized/pipelines/artalized-pipeline-optimizer.yaml](../packs/artalized/pipelines/artalized-pipeline-optimizer.yaml)
(an agent node whose contract declares no outputs). No new node type is introduced, so the
`reference` pack and `doc/nodes/` are unchanged.

```bash
cd pipeline
uv run artalized-engine check-efficiency ../demo/pipelines/forked-review.yaml      # No efficiency findings.
uv run artalized-engine check-efficiency ../demo/pipelines/agent-dialogue.yaml     # two warnings, exit 0
uv run artalized-engine check-efficiency ../packs/artalized/pipelines/artalized-pipeline-optimizer.yaml  # an error, exit 1
uv run artalized-engine check-efficiency ../demo/pipelines/agent-dialogue.yaml --format json
```

**What each node demonstrates**:

- `forked-review` is clean: no finding, exit 0.
- `agent-dialogue`'s `concierge` node declares no `tools` set, so the check warns under
  `#built-in-tool-set` and, because the pipeline is isolated, under `#skill-and-agent-listings`.
  Warnings alone exit 0.
- The pipeline-optimizer's `optimize` node declares no outputs (its artifacts are files, which a
  definition does not show), so the check reports an error under
  `#agent-node-with-nothing-to-do` and exits 1. The same pipeline runs the check itself in its
  `check_efficiency` script node and hands the findings to the optimizer agent, which applies the
  rules the check cannot compute.
- `--format json` prints `{node, rule, anchor, severity, message}` per finding; `--format json-line`
  prints the same list on one line, the form the optimizer's script node consumes.

The generator runs the same check on every pipeline it generates; a topology states why a node keeps
an error-level finding in `efficiency_waivers`.

## Token economics (REQ-PIPELINE-090)

**Purpose**: Demonstrates where a run's tokens concentrated -- across the run,
per node, per model and down to the individual turns of one agent invocation --
as raw exportable data and as a chart. Everything is in tokens: under a Claude
Code subscription the tool's `total_cost_usd` is a local estimate, not a billed
amount, so no dollar figure is shown or exported.

**Files**: [demo/pipelines/forked-review.yaml](../demo/pipelines/forked-review.yaml)
(the pipeline whose finished run is seeded) and
[demo/scripts/seed_token_economics.py](../demo/scripts/seed_token_economics.py)
(the seeder). No new node type is introduced, so the `reference` pack and
`doc/nodes/` are unchanged.

**Seeding** (the mock agent never reports usage):

```bash
artalized run forked-review          # finish a run
# the running server's database path is published in .artalized/dev.json
DB=$(python3 -c "import json;print(json.load(open('.artalized/dev.json'))['state_db_path'])")
python3 demo/scripts/seed_token_economics.py --latest --db "$DB"   # write its ledger
```

The seeder writes the rows a real `claude` run of `forked-review` would have
produced: `prepare` and `verdict` on one model, the `review` forks on a second;
`prepare` is the cold start, the first `review` fork is a cache miss (zero
cache read on a non-first invocation of the session chain), the second fork and
the verdict are hits; and `prepare` carries a per-turn timeline (node prompt,
then two `Read` round trips).

**These figures are seeded, not measured.** Every token count the seeder writes
(and every count the offline Flutter demo serves) is synthetic demo data chosen
to exercise each state the views draw; no model was called to produce it, and
the seeder prints a note saying so. Measured figures appear only on a run whose
agent nodes ran a real coding-assistant backend.

**A call the engine ended** (REQ-BUG-034): an agent call the engine ends (a cancel, the run's
timeout, or a wall-clock, CPU or memory limit the operator set) still records the usage its agent reported up
to the end, marked partial with the cause, and a call that had reported nothing records zeros. To
see the marker, start a run of any demo pipeline with agent nodes, cancel it while a node runs, then
read it back:

```bash
artalized runs status <run-id>   # the node and the total print "partial=cancel"
artalized runs usage <run-id>    # the table gains a "partial" column
```

The demo's mock agents report no usage, so the cancelled node reads `in=0 out=0 partial=cancel`: a
measured zero with its cause, never an absent figure. The seeded figures below are complete calls and
carry no marker.

**What to look for**:

- Open the run in the monitor and select the **Tokens** tab in the bottom panel.
  The stat tiles show run tokens, cache hit rate (cache-read / all input-side
  tokens), cache-write tokens with the share that came from misses, and the miss
  count. The **By model** strip totals tokens per model.
- Each invocation carries an explicit **total input-side** figure (input + cache
  write + cache read): the chart label ends in `<N> in`, the bar's tooltip breaks
  it down, and the Data view's **Total input** column leads the four raw
  columns. The raw `Input` column is only the uncached remainder, so on a cached
  call it is tiny (for example `12`) -- read it next to the total, never alone.
- The chart has one stacked bar per invocation, sized to the panel width. Hue is
  the model, shade is the token kind (output lightest, then cache write, cache
  read, input darkest). The legend below it is drawn in the same colors -- one
  row per model with its four shades -- plus the miss and cold markers.
- The miss invocation has a dashed outline and a **MISS** label (no fill pattern);
  the first invocation of the session shows a quieter `cold` marker, not a miss.
- Use **Node** and **Model** to narrow both the chart and the **Data** view, and
  **Sort** (Execution order, Group by model, Most tokens first) to reorder the
  chart; the Data view always stays in execution order. **Export JSON** saves the
  `runs.usage` message for the current filter -- tokens and cache status only, no
  color or widget labels.
- Select `prepare` and open the inspector's **Interactions** tab (agent nodes
  only): a per-turn timeline marking each turn as a human prompt or a tool round
  trip (by tool name), with its cache-read, cache-write and output tokens in the
  node's model hue, a detail table with the same swatches, and its own legend.
- Usage figures are a node's own: for a resumed session the tool reports session-cumulative
  figures, which the ledger keeps separately (`session_*` columns, `reported_cost_scope`) so run
  totals never count the shared history twice. The seeder also writes one prefix composition row
  per invocation (instruction files, listings and node prompt estimated, MCP tool schemas unknown),
  visible in [Node execution history](#node-execution-history-req-server-039).
- Headless parity: `artalized runs usage <run-id>` (and
  `artalized runs interactions <run-id> <node-id>`) print the same two messages;
  `--json` emits them verbatim.
- The offline Flutter demo (`flutter run -t lib/main_demo.dart`) serves the same
  wire-shaped fixtures (the client repository's `lib/src/demo/demo_token_economics.dart`) for the
  seeded run's `narrate` and `concierge` nodes, covering two models, a cold
  start, a miss and hits.

---

## handed-down-session

**Purpose**: Demonstrates a `pipeline` node handing its own base session down
across the nested-run boundary (REQ-PIPELINE-079) — the cross-boundary
extension of `shared-context-base` above, which hands a session between
nodes inside one pipeline. Here the handoff crosses into a separately
registered sub-run.

**File**: [demo/pipelines/handed-down-session.yaml](../demo/pipelines/handed-down-session.yaml)
(callee: [demo/pipelines/handed-down-session-callee.yaml](../demo/pipelines/handed-down-session-callee.yaml))

**Topology**:

```text
[main:start] --> [plan (agent, fresh)] --> [sub (pipeline: handed-down-session-callee, base_session: plan)]
                                                    |
                                    (sub-run) [step (agent, shared, base_session: inputs.caller_session)]
```

**Nodes**:

- `plan` (`agent`) — starts a fresh session (`contract: analyse`).
- `sub` (`pipeline`) — invokes `handed-down-session-callee` with
  `base_session: plan`, handing `plan`'s session id down into the sub-run
  rather than leaving the callee to start one of its own.
- `step` (`agent`, inside the callee) — declares the callee's one
  pipeline-level `session` input (`caller_session`, `type: session, source:
  caller`) and consumes it via `base_session: inputs.caller_session`,
  resuming `plan`'s session directly. Carries `result: true`, so its output
  is the sub-run's result, surfaced back through `sub`.

**What to look for**:

- Register and run the pipeline (`artalized run
  handed-down-session`). It passes startup validation — the caller's
  `base_session: plan` and the callee's matching `session` input are a
  correctly paired cross-boundary declaration (an unpaired declaration on
  either side is refused before any node runs) — and completes on the mock
  binding, with the `sub` node's own child run reaching `completed`.
- Open `handed-down-session-callee` in the editor: `step`'s node panel shows
  the shared context toggle set to shared, with the base-session choice
  bound to the pipeline-level `caller_session` input rather than a node in
  the callee itself.
- **Scope note**: the mock agent CLI has no session concept and accepts no
  `--resume` flag. This pipeline exercises the cross-boundary `base_session`
  declaration and its startup validation on `binding_profile: mock`, not an
  actual resumed transcript — proving `step` really inherits `plan`'s context
  requires a real-AI-tool run. See the reference pack's
  `example-pipeline-base-session` (above) for the same construct isolated to
  its minimal shape, and [doc/nodes/pipeline.md](nodes/pipeline.md)'s Gotchas
  section for the same caveat stated once, canonically.

---

## terminal-context

**Purpose**: Demonstrates both halves of the shared invocation-context
contract. A run started from the terminal with the `ai` entrypoint executes in
the *caller's* worktree, not the workspace path frozen at registration: the
`ai` client attaches an ambient invocation-context contract (current working
directory, git branch, git worktree, and repository root) to every
terminal-triggered run. The server resolves the caller's cwd back to its
owning registered workspace and threads the caller's worktree to the engine as
`--exec-cwd`, so each node runs with its working directory set to that worktree
while the pipeline definition (YAML, contracts, prefabs) still resolves from the
registered workspace's authoritative `.artalized/`. The contract is persisted in
the run row's `invocation_context` column so it survives replay/resume and is
mirrored by the UI-side `InvocationContext` model.

The pipeline also declares `context: { branch: relevant }` (REQ-UI-063): the
UI-triggered half of the same contract. The launch dialog renders a "Branch"
input for this pipeline *because* the field is declared relevant — an
undeclared field never appears — and whatever value lands there, a human's
launcher pick or `ai`'s ambient branch, is seeded into `${pipeline.branch}`
through the identical server-side resolution path.

**File**: [demo/pipelines/terminal-context.yaml](../demo/pipelines/terminal-context.yaml)

**Topology**:

```text
[main:start] --> [report-context (script)] --> [report-context-file (script)] --> [report-declared-context (script)]
```

**Nodes**:

- `main` (`start`) — manual trigger entry point. The `run_lane: main` field
  declares the run identity used in the state store.
- `report_context` (`script`) — deterministic step whose inline shell reports
  the execution directory and git facts (`pwd`, `git rev-parse --show-toplevel`,
  `git rev-parse --abbrev-ref HEAD`, `git rev-parse --git-common-dir`), guarded
  so it prints a clean line even outside a git repository.
- `report_context_file` (`script`) — the same report emitted through a relative
  `script:` **file reference**
  ([demo/scripts/report_invocation_context.py](../demo/scripts/report_invocation_context.py)).
  It exercises the definition-root / execution-cwd split for `script` nodes: the
  engine resolves the script **file** from the owning registered workspace's
  authoritative `.artalized/` (the definition root) to an absolute path, then
  runs it with the working directory set to the run's execution cwd — the
  caller's worktree for a terminal-triggered run. The referenced file therefore
  does not need to exist inside the worktree; this is the same resolution the
  `git-ops` pack's gitignored pack scripts (installed only into the
  registered workspace) depend on when the commit pipeline is triggered with
  `ai commit` from a worktree. The script is also runnable standalone with
  `python3 demo/scripts/report_invocation_context.py`.
- `report_declared_context` (`script`) — echoes `${pipeline.branch}`, the
  declared context field (REQ-UI-063), distinct from the ambient shell probing
  the two nodes above perform directly: this value is resolved from the run's
  persisted invocation context rather than computed by the node itself.

**Running `ai` out of the box**: The `ai` and `artalized` console-scripts install
into `cli/.venv/bin` and are **not** on `PATH` by default in the repo's root
`.venv`. To run the bare `ai …` commands, either invoke them with
`uv run --project <repo>/cli ai …` (the convention above), activate that environment
(`source cli/.venv/bin/activate`), add it to `PATH`
(`export PATH="$PWD/cli/.venv/bin:$PATH"` from the repo root), or use the full
path (`cli/.venv/bin/ai …`). If a pre-existing `ai` shell alias
(e.g. `alias ai='artalized'`) is present it shadows the console-script and the
command fails with `artalized: command not found`; remove it with `unalias ai`
first (`type ai` confirms `ai` resolves to the console-script).

**What to look for**:

- This pipeline has no agent nodes and declares no `binding_profile`,
  so it runs out of the box without an LLM.
- Trigger it from a worktree with the `ai` terminal entrypoint: `ai
  terminal-context`. `ai` is `artalized run` sugar — the canonical terminal
  entrypoint that always attaches the invocation context. The inline
  `report_context` node, the file-reference `report_context_file` node, and the
  declared-context `report_declared_context` node all report the caller's
  branch in agreement, proving the run acted on the location it was launched
  from and that the declared field was seeded from the same ambient facts.
- A run triggered **without** a terminal context — for example by
  `demo/register.sh` (which only registers the pipeline) — carries no
  invocation context, so `--exec-cwd` defaults to the workspace, the ambient
  nodes report the workspace root, and `report_declared_context` reports an
  empty branch. A workflow that ignores the context is unaffected either way.
- Trigger it instead from the **UI launcher**: the launch dialog shows a
  "Branch" input (declared via `context:`) that neither `when-skip` nor any
  other undeclared-field pipeline shows. Supply a branch name and confirm
  `report_declared_context`'s output carries it — the same value shape a
  terminal `ai` run's ambient branch produces, proving the two trigger
  surfaces share one contract (REQ-UI-063 AC-004).

No reference-pack construct pipeline is needed for the terminal-triggered
invocation-context feature itself: REQ-CLI-018 introduces terminal-triggered
invocation context but no new node construct — no new node `type:`, no new
field on an existing node type, and no new node-level runtime mode. That
behavior is exercised end-to-end by this `terminal-context` demo pipeline.

REQ-UI-063 introduces a new pipeline-schema construct (the top-level
`context:` block) alongside its use here, so the single-construct `reference`
pack surface applies too — see `example-context.yaml` under
[Reference Pack](#reference-pack).

---

## when-skip

**Purpose**: Demonstrates the declarative `when` gate with skip-and-prune
semantics (REQ-PIPELINE-021) in an end-to-end flow. Any node may carry a single
`when:` expression evaluated exactly once at pipeline startup against the
workspace's `.artalized/config.json`. A falsy gate marks the node — and every
transitive downstream descendant — as `skipped`; edges are not re-routed.
Missing config keys and comparison operand-type mismatches are caught at
registration, before the run starts. The single-construct isolation of the same
feature lives in the reference pack as `example-when.yaml`; this pipeline shows
it alongside an ungated branch that keeps running.

**File**: [demo/pipelines/when-skip.yaml](../demo/pipelines/when-skip.yaml)

**Topology**:

```text
[main:start] --> [build] --+--> [publish (when gate)] --> [announce]
                           +--> [summary]
```

**Nodes**:

- `main` (`start`) — manual trigger entry point.
- `build` (`script`) — no gate; always runs.
- `publish` (`script`) — carries `when: config.enable_optional_stage == true`.
  The demo config ships `enable_optional_stage: false`, so the gate is falsy and
  the node is marked `skipped` at startup — its inline script is never invoked.
- `announce` (`script`) — downstream of `publish`; pruned (marked `skipped`)
  along with it because its only producer was skipped.
- `summary` (`script`) — on the ungated branch off `build`; always runs, proving
  only the gated subgraph is pruned rather than the whole tail of the DAG.

**What to look for**:

- This pipeline has no agent/workflow nodes and declares no `binding_profile`,
  so it runs out of the box without an LLM. Trigger it (`artalized run when-skip`, per the CLI-invocation convention
  above).
- In the run monitor, `build` and `summary` render as completed while `publish`
  and `announce` render as distinct grayed-out `skipped` cards; selecting a
  skipped node shows a read-only "Node skipped" card rather than a stuck
  "pending" or a live input box. The server emits a real `node_run_state_changed`
  broadcast with status `skipped` for each.
- Flip `enable_optional_stage` to `true` in the demo workspace's
  `.artalized/config.json` and re-trigger: `publish` and `announce` now run,
  demonstrating that the gate is the only thing pruning them.
- The offline demo build (`cd ../artalized-ui && flutter run -d linux -t lib/main_demo.dart`)
  surfaces the same rendering without a server: its monitor DAG carries a
  `skipped` `publish` node and its pruned `announce` descendant so the grayed-out
  skipped card and its read-only detail are demonstrable offline.

---

## when-skip-config

**Purpose**: Demonstrates the declarative `when` gate resolved against the
pipeline's own config scope (REQ-PIPELINE-055) instead of the workspace's
`.artalized/config.json`, in an end-to-end flow — the config-scope
counterpart of `when-skip` above (REQ-EXTENSION-034). The `preview_publish`
node's `when: config.enable_preview_stage == true` expression uses the same
grammar as `when-skip.yaml`'s gate, but `enable_preview_stage` is a setting
this pipeline declares itself in its sibling `when-skip-config.config.json`
file: the pipeline's own declared config settings shadow
`.artalized/config.json` when a key exists in both. A falsy gate marks the
node — and every transitive downstream descendant — as `skipped`; edges are
not re-routed. The single-construct isolation of this config-scope source
lives in the reference pack as `example-when-config.yaml`; this pipeline
shows it in the same end-to-end shape as `when-skip.yaml`, alongside an
ungated branch that keeps running, so the two config sources are directly
comparable.

**File**: [demo/pipelines/when-skip-config.yaml](../demo/pipelines/when-skip-config.yaml)

**Topology**:

```text
[main:start] --> [build] --+--> [preview_publish (when gate)] --> [announce]
                           +--> [summary]
```

**Nodes**:

- `main` (`start`) — manual trigger entry point.
- `build` (`script`) — no gate; always runs.
- `preview_publish` (`script`, `demo/scripts/publish_preview.py`) — carries
  `when: config.enable_preview_stage == true`. The pipeline's own
  `when-skip-config.config.json` ships `enable_preview_stage: false`, so the
  gate is falsy and the node is marked `skipped` at startup — the script is
  never invoked, unlike `when-skip.yaml`'s inline-`echo` gated node.
- `announce` (`script`) — downstream of `preview_publish`; pruned (marked
  `skipped`) along with it because its only producer was skipped.
- `summary` (`script`) — on the ungated branch off `build`; always runs,
  proving only the gated subgraph is pruned rather than the whole tail of the
  DAG.

**What to look for**:

- This pipeline has no agent/workflow nodes and declares no `binding_profile`,
  so it runs out of the box without an LLM. Trigger it (`artalized run
  when-skip-config`, per the CLI-invocation convention above).
- In the run monitor, `build` and `summary` render as completed while
  `preview_publish` and `announce` render as distinct grayed-out `skipped`
  cards; selecting a skipped node shows a read-only "Node skipped" card
  rather than a stuck "pending" or a live input box.
- Flip `enable_preview_stage` to `true` in the pack-shipped
  `when-skip-config.config.json` (or supply a per-trigger config override) and
  re-trigger: `preview_publish` now actually runs `publish_preview.py`
  (printing `[publish_preview] preview build published.` in the run output)
  and `announce` runs alongside it — demonstrating that the gate is the only
  thing pruning them, and that `.artalized/config.json` is never consulted for
  this key.
- The offline demo build (`cd ../artalized-ui && flutter run -d linux -t lib/main_demo.dart`)
  surfaces the same rendering without a server: its monitor DAG carries a
  `skipped` `preview_publish` node and its pruned `announce_config`
  descendant, alongside `when-skip`'s `publish`/`announce` pair, so both
  config sources' grayed-out skipped cards are demonstrable side by side
  offline.

---

## bounded-retry

**Purpose**: Demonstrates a node-level `retry:` block (REQ-EXTENSION-026) in
an end-to-end flow. `validate` re-enters at `prepare` up to a fixed number of
extra times while its own just-stored typed output stays truthy, then falls
through to `publish` once the bound is hit or the condition clears — never
stalling or raising. An unconditional sibling branch off `main` (`audit`)
proves only the retried region (`prepare` -> `validate`) re-executes, not the
whole pipeline. The single-construct isolation of the same feature lives in
the reference pack as `example-bounded-retry.yaml`; this pipeline shows it
alongside an unrelated branch that keeps running exactly once.

**File**: [demo/pipelines/bounded-retry.yaml](../demo/pipelines/bounded-retry.yaml)

**Topology**:

```text
[main:start] --+--> [prepare] --> [validate] --> [publish]
               |        ^             |
               |        +--- retry ---+
               +--> [audit]
```

**Nodes**:

- `main` (`start`) — manual trigger entry point.
- `audit` (`script`) — on the unconditional branch off `main`; always runs
  exactly once, proving the retry region is scoped to `prepare`/`validate`
  only.
- `prepare` (`script`) — re-executed on every retry attempt.
- `validate` (`script`, `demo/scripts/bounded_retry_validate.py`) — declares
  typed output `verdict` and carries `retry: {max_attempts: 2, from:
  prepare, when: nodes.validate.verdict == 'retry'}`. A scripted counter file
  answers "retry" on the first two attempts and "ok" on the third, then
  clears itself so a later, independent trigger starts counting from zero
  again.
- `publish` (`script`) — downstream of `validate`; runs exactly once, after
  the final attempt settles.

**What to look for**:

- This pipeline has no agent/workflow nodes and declares no `binding_profile`,
  so it runs out of the box without an LLM. Trigger it (`artalized run
  bounded-retry`, per the CLI-invocation convention above).
- In the run monitor, `prepare` and `validate` each render three distinct
  attempt cards (short_id suffixed with the attempt number) before
  `publish` completes; `audit` renders as a single completed card the whole
  time, unaffected by the retry region.
- Re-trigger the pipeline: the same three-attempt sequence repeats, because
  the scripted counter file resets itself once `validate` settles on "ok".

---

## continue-failed-run

**Purpose**: Demonstrates `artalized runs continue` (REQ-PIPELINE-134). A run that ended `failed` or
`cancelled` is continued by a new run that reuses the recorded result of every node still valid and
runs the failed node and everything after it, instead of launching the pipeline again from the first
node. The pipeline's `publish` node fails until a file exists; the walkthrough fails the run,
creates the file and continues the run, which reuses the node that ran before it.

**File**: [demo/pipelines/continue-failed-run.yaml](../demo/pipelines/continue-failed-run.yaml);
the failing script is [demo/scripts/continue_demo_publish.py](../demo/scripts/continue_demo_publish.py).

**Topology**:

```text
[main:start] --> [prepare] --> [publish] --> [announce]
                               (fails until .artalized/continue-demo/ready exists)
```

**Nodes**:

- `main` (`start`) -- manual trigger entry point.
- `prepare` (`script`) -- stands for work already paid for (an agent node in a real pipeline); its
  recorded result is what the continuation reuses.
- `publish` (`script`, `demo/scripts/continue_demo_publish.py`) -- fails until the file
  `.artalized/continue-demo/ready` exists in the workspace. The file sits under `.artalized/`, which
  the workspace record leaves out, so creating it is not a workspace change.
- `announce` (`script`) -- runs only once `publish` succeeded.

**Walkthrough**:

1. Trigger the pipeline (`artalized run continue-failed-run`, per the CLI-invocation convention
   above). `prepare` completes and `publish` fails; the run ends `failed` and the error line tells
   what to create.
2. Create the file that fixes the cause: `mkdir -p .artalized/continue-demo && touch
   .artalized/continue-demo/ready` in the demo workspace.
3. Preview the continuation: `artalized runs continue <run-id> --dry-run`. The plan lists `prepare`
   (and `main`) as `reuse`, `publish` as `rerun` with the reason `failed` and `announce` as `rerun` with
   `upstream_rerun`; no run is created.
4. Continue the run: `artalized runs continue <run-id>`. The verb prints the plan and the
   continuation's run id, attaches to it and exits 0 when it completes.

**What to look for**:

- In the run monitor or `artalized runs status <continuation-run-id> --json`, `prepare` is
  `completed` with `reused_from_node_run_id` naming its node run in the failed run: it executed
  nothing and left no usage row. `publish` and `announce` ran as new node runs.
- The failed run is untouched, still `failed` with its own node runs. The continuation's `runs.get`
  carries `continuation_of` and `attempt_chain` (the failed run with its own `usage_total`).
- Edit a tracked file in the workspace between steps 1 and 4: the continuation is refused with
  `workspace_changed`, naming the directory and what differs, and no run is created.
  `--accept-workspace-changes` proceeds and records the acceptance, shown by `runs status --json`.
- Run `artalized runs continue <run-id>` again after the continuation completed: it is refused with
  `superseded`, naming the latest run of the chain.
- A continuation uses the settings the failed run recorded, so `artalized runs continue`, also with
  `--dry-run`, lists each setting that changed since then with both values. This pipeline declares no
  setting, so the verb prints nothing about settings here (see
  [Continuing a failed or cancelled run](configuration.md#continuing-a-failed-or-cancelled-run)).

---

## failing-script-fix

**Purpose**: Demonstrates `artalized runs fix` (REQ-PLATFORM-083). A run that ended `failed` is handed
to the AI run-fix helper, which names the failing node, the cause and the remedy and proposes one
reviewable diff. The pipeline's `deploy` node fails on a typo in its script; the walkthrough fixes it
through the helper, approves the diff and continues the run.

**File**: [demo/pipelines/failing-script-fix.yaml](../demo/pipelines/failing-script-fix.yaml);
the failing script is [demo/scripts/failing_script_fix_deploy.py](../demo/scripts/failing_script_fix_deploy.py).

**Topology**:

```text
[main:start] --> [prepare] --> [deploy] --> [announce]
                               (fails: DEPLOY_TARGET = "stagging")
```

**Nodes**:

- `main` (`start`) -- manual trigger entry point.
- `prepare` (`script`) -- stands for work already paid for; its recorded result is reused by the
  continuation.
- `deploy` (`script`, `demo/scripts/failing_script_fix_deploy.py`) -- exits non-zero because
  `DEPLOY_TARGET` is `stagging`, not one of `staging` or `production`. One diff to the script fixes it.
- `announce` (`script`) -- runs only once `deploy` succeeded.

**Walkthrough**:

1. Trigger the pipeline (`artalized run failing-script-fix`, per the CLI-invocation convention above).
   `prepare` completes and `deploy` fails; the run ends `failed`.
2. Hand the run to the helper: `artalized runs fix <run-id>` (add `--node deploy` to name the node when
   several failed). The verb prints the node label, the cause and the remedy, and shows the proposed diff.
3. Decide on the proposal: approve it to apply the diff to the script, edit it first, or reject it.
   Approving prints the offer to continue the run.
4. Continue the run: `artalized runs continue <run-id>`. `prepare` is reused, `deploy` and `announce` run
   and the run completes.

**In the client** (REQ-UI-134; offline with `lib/main_demo.dart`, or against a server):

1. Open **Runs** and choose the failed `failing-script-fix` run. The failure banner, the `deploy` card
   and its failure detail offer **Ask the AI helper**.
2. Choose it. The panel shows the progress, then "Fix proposed", the cause and the diff to
   `demo/scripts/failing_script_fix_deploy.py`.
3. **Open helper run** shows the helper's own steps and tokens. Go back and choose **Back to the AI
   helper**: the proposal is still open.
4. **Edit** changes the file's new text and shows a new diff. **Reject** or closing the panel changes
   nothing.
5. **Approve**, then **Continue run**. The continuation opens and completes.

Offline only: on run `#2` of `development` the banner asks which failed node to look at. `deploy` gets
corrected inputs, `publish_docs` a capability grant, and the others an explanation only.

**What to look for**:

- A refusal (for example a run that did not fail) prints `error[<code>]` with the server's code and exits
  non-zero.
- `artalized runs fix <run-id> --json` prints the helper's result, decides no gate and cancels the helper
  run, so nothing in the workspace changes.
- Rejecting the proposal leaves the script untouched, and the run can be handed to the helper again.
- In the client, a completed run, a run of the helper itself and a server without the helper offer no
  **Ask the AI helper**.

---

## enter-existing-work

**Purpose**: Demonstrates starting a run from work that already exists (REQ-PIPELINE-136). The
pipeline declares a `state_probe:` script that looks for a notes file written outside any run. With
the file present a plain trigger is refused as `work_exists`; `artalized run enter-existing-work
--enter` assumes the `research` node the probe reports done and starts the run at `report`;
`--fresh` starts at `research` anyway and records that work existed.

**File**: [demo/pipelines/enter-existing-work.yaml](../demo/pipelines/enter-existing-work.yaml); the
probe is [demo/scripts/enter_demo_probe.py](../demo/scripts/enter_demo_probe.py) and the helper that
writes the work is [demo/scripts/enter_demo_write_work.py](../demo/scripts/enter_demo_write_work.py).
The single-construct isolation is `example-state-probe.yaml` in the reference pack.

**Topology**:

```text
[research] --> [report]
(state_probe: demo/scripts/enter_demo_probe.py)
```

**Nodes**:

- `research` (`script`) -- stands for work a developer did by hand; reports `notes_path`, a typed
  output.
- `report` (`script`) -- reads `notes_path`, the value the entry plan supplies when `research` is
  assumed.

**Walkthrough**:

1. Write the work outside any run: `python3 demo/scripts/enter_demo_write_work.py` in the demo
   workspace.
2. Trigger the pipeline (`artalized run enter-existing-work`, per the CLI-invocation convention
   above). It is refused as `work_exists`: the error prints the probe result and the two commands.
3. Preview the entry: `artalized run enter-existing-work --enter --dry-run` prints the plan, with
   `research` assumed (origin `probe`, the notes file as verified evidence) and the entry at `report`;
   no run is created.
4. Enter: `artalized run enter-existing-work --enter`. The run executes `report` only.
5. Optionally start over: `artalized run enter-existing-work --fresh` starts at `research`.

**What to look for**:

- In the run monitor or `artalized runs status <run-id> --json`, the run carries
  `started_from_entry_plan: true` and `entry_plan` with each node's decision, origin and evidence;
  `research` is a node run with `assumed: true` that executed nothing and left no usage row.
- The `--fresh` run carries `fresh_over_existing_work: true`.
- Remove the notes file and trigger again: the probe reports `research` not done and the pipeline
  starts as any other.

---

## flat-orchestration

**Purpose**: Demonstrates, in one end-to-end flow, the engine behaviors that let a generated
pipeline run flat orchestration without workarounds (REQ-PIPELINE-126): an empty dynamic fan-out
is zero branches, a script routes on its exit code and returns typed outputs in one node, a gate
takes its declared outcome when the run is non-interactive, and a node ends the run with a status
and a message. The ledger also rolls the cost of any child pipeline up to its call node
(`node_run_usage` per call node), which is what the skill/pipeline parity tool reads. The
single-construct isolations live in the reference pack as `example-fan-out-empty.yaml`,
`example-script-routing-typed.yaml`, `example-non-interactive-gate.yaml`, `example-ends-run.yaml`,
`example-ends-run-when.yaml` and `example-working-directory.yaml`.

**File**: [demo/pipelines/flat-orchestration.yaml](../demo/pipelines/flat-orchestration.yaml)

**Topology**:

```text
[main:start] --> [list_items] --> [regions: fan-out, 0 branches] --> [sync: merge]
                                                                          |
[verify] --needs_work--> [on_needs_work] --> [confirm: gate] --> [finish: ends_run]
   +--passed------> [on_passed]
```

**Nodes**:

- `main` (`start`) -- manual trigger entry point.
- `list_items` (`script`) -- prints an empty list.
- `regions` (`fan-out`, dynamic) -- runs zero branches; `sync` (`merge`) still completes.
- `verify` (`script`, `demo/scripts/flat_orchestration_verify.py`) -- routes on exit code 3 to
  `needs_work` and returns typed outputs `count` and `summary`.
- `on_needs_work` (`script`) -- reads both typed values and publishes a report; `on_passed` runs instead when the exit code is `0`.
- `confirm` (`script`, `interactive: true`) -- a gate asking "Proceed?", declaring
  `non_interactive: {outputs: {decision: auto}}` and a conditional ending, `ends_run: {status:
  halted, message: "...answered no", when: {output: decision, equals: "no"}}` (REQ-PIPELINE-127):
  answering "no" ends the run `halted` at the gate, any other answer routes on to `finish`.
- `finish` (`script`, `ends_run`) -- ends the run `completed` with the message "flat
  orchestration finished with decision <decision>".

**What to look for**:

- The pipeline declares no agent nodes, so it runs without an LLM. `artalized run
  flat-orchestration` asks "Proceed?" in the terminal; `artalized run flat-orchestration
  --non-interactive` takes `decision=auto` with no prompt.
- In the run monitor, `regions` is skipped with no branch cards while `sync` and everything after
  it complete; the header shows the run ending message from `finish`, and `artalized runs status`
  prints the same message.
- `artalized runs status` (and the monitor) read `end_status` and `end_message` from the run
  record; a `halted` ending settles as the terminal `incomplete` status.
- Answer "no" at `Proceed?`: the run ends `incomplete` (halted) at `confirm` with its own
  message and `finish` does not run; answer "yes" or pass `--non-interactive` and the condition does
  not hold, so `finish` ends the run `completed`. The isolation is
  `example-ends-run-when.yaml` in the reference pack.
- The offline demo build (`cd ../artalized-ui && flutter run -d linux -t lib/main_demo.dart`) serves the same
  pipeline from its fake services, with a run that carries an ending message.

---

## script-reference

**Purpose**: Demonstrates, end to end, that a `script` node's `reference:` document costs nothing
on a successful run and reaches the Agent Watchdog's repair when the node fails (REQ-PIPELINE-125).
The single-construct isolation is `example-script-reference.yaml` in the reference pack. The
scenario runs on the mock profile with no LLM.

**File**: [demo/pipelines/script-reference.yaml](../demo/pipelines/script-reference.yaml); the
reference document is [demo/references/script-reference/deploy.md](../demo/references/script-reference/deploy.md),
which `demo/setup.sh` copies to `.artalized/references/`.

**Topology**:

```text
[main:start] --> [prepare] --> [deploy] --> [announce]
                               (fails; the repair receives deploy's reference text,
                                the node is re-run from the patched copy)
```

**Nodes**:

- `main` (`start`) -- manual trigger entry point.
- `prepare` (`script`) -- always succeeds and declares no reference.
- `deploy` (`script`, `reference: .artalized/references/script-reference/deploy.md`) -- runs the
  reference pack's always-failing `flaky-deploy.sh`; the bound repair pipeline
  `reference:example-script-reference-patch` publishes a patched copy and the engine re-runs the node.
- `announce` (`script`) -- reached because the repaired `deploy` succeeded.

**Running it**:

```bash
./demo/launch.sh --no-auth
python3 demo/scripts/script_reference_demo.py --workspace <demo workspace>
```

The script triggers the pipeline, waits for the run and prints the reference text the repair was
handed (read from the failed node's repair evidence file):

```text
Final status: completed
the repair received this reference text:
Deploys the release to the demo target.
...
Retry guidance: retry once when the target is busy, never when credentials are refused.
```

**What to look for**:

- The run ends `completed`; `deploy`'s `output_detail` carries `"recovered_by_watchdog": true`.
- Startup refuses the pipeline when the reference file is missing: delete
  `.artalized/references/script-reference/deploy.md` and the run does not start, naming the node.
- On a run where `deploy` succeeds (replace its script with `true`) the file is never read.
- The offline demo build (`cd ../artalized-ui && flutter run -d linux -t lib/main_demo.dart`) serves the same
  pipeline from its fake services.
- Engine tests: `pipeline/tests/test_script_node_reference.py` and
  `pipeline/tests/test_watchdog_reference_repair.py`.

---

## fan-out-item-runs

**Purpose**: Demonstrates that every execution of a node inside a fan-out leaves
its own node-run record (REQ-BUG-021). Three interior nodes run once per
fan-out item, and a fourth is gated by an edge condition, so the run view shows
each node with its real status across the items and opens one item's execution
-- never pending or skipped for a node that ran.

**File**: [demo/pipelines/fan-out-item-runs.yaml](../demo/pipelines/fan-out-item-runs.yaml)

**Topology**:

```text
[main] -> [by_language (fan-out: en, fr, de)]
              draft -> check -> fix (edge condition) -> record
          -> [sync (merge)] -> [report]
```

**Nodes**:

- `main` (`start`) -- pipeline entry on the `main` branch.
- `by_language` (`fan-out`) -- one branch per language (`en`, `fr`, `de`).
- `draft` (`script`, interior) -- runs once per branch.
- `check` (`script`, interior) -- runs once per branch; its typed output
  `verdict` is `refused` for the French draft and `accepted` for the other two
  (`demo/scripts/check_translation.py`).
- `fix` (`script`, interior) -- its edge is gated on `nodes.check.verdict ==
  'refused'`, so it runs for the French branch only and is skipped for the
  other two.
- `record` (`script`, interior) -- runs once per branch after `check` and `fix`.
- `sync` (`merge`) and `report` (`script`) -- the barrier after the fan-out and
  its parent-side consumer.

**What to look for**:

- The pipeline has no agent nodes and declares no `binding_profile`, so it runs
  out of the box without an LLM (`artalized run fan-out-item-runs`).
- In the run monitor, `draft`, `check`, `fix` and `record` all render as
  completed: `fix` ran for one item, so it reads completed rather than pending
  or skipped.
- **Open one item's execution**: select `fix` (or any interior node) and open
  the Overview tab. The "Executions per item" section lists one entry per item,
  labeled with its item key (`by_language/0`, `by_language/1`,
  `by_language/2`) and its status. Click an entry to open that item's
  execution: its status, start and end time and output. Click
  `by_language/1` of `fix` to see the French rewrite; click `by_language/0` to see
  that item was skipped because its edge condition did not hold.
- `artalized runs status <run-id>` lists each interior node's execution per
  item, labeled `fix [by_language/1]: completed`.
- `artalized runs usage <run-id>` groups usage by node and item (an `item`
  column; `--json` carries `item_key` on every invocation), so cost per item
  reads straight from the table.
- In the offline demo (`Demo Project`), the `demo-fan-out-item-runs` pipeline's
  seeded run serves the same run through the fake services, so the per-item
  executions open without a server.

---

## conditional-edge

**Purpose**: Demonstrates the deterministic edge condition (REQ-EXTENSION-026)
in an end-to-end flow: the `input:` map entry's object form `{from, when}`
gates a consumer's edge on an upstream node's own typed output, evaluated at
edge-traversal time (once the producer has completed and its outputs are
stored) — contrast `when-skip.yaml`'s node-level gate, evaluated once at
startup against `.artalized/config.json` and applying to every edge into the
gated node. `assess` also carries a `retry: {max_attempts: 0, from: main,
when: nodes.assess.verdict == 'escalate'}` block reading the SAME key its
two edge conditions read; `max_attempts: 0` means it never actually
retries -- it is declared solely so this repository's stub-run
path-enumeration tooling can independently steer each condition's own
outcome (static path enumeration otherwise models a conditional producer's
outcome as one shared true/false flag, which cannot express two
complementary conditions over one producer on its own), the same
combination a delivery `lifecycle.yaml`'s `call_review` node uses for real.
An unconditional sibling branch off `main` (`audit`) proves only the gated
edges are affected, not the whole pipeline. The single-construct isolation
of the same feature lives in the reference pack as
`example-conditional-edge.yaml`; this pipeline shows it alongside an
unrelated branch that keeps running.

**File**: [demo/pipelines/conditional-edge.yaml](../demo/pipelines/conditional-edge.yaml)

**Topology**:

```text
[main:start] --+--> [assess] --+--> [approved (edge condition)] --> [publish]
               |                +--> [escalate (edge condition)] --> [notify_escalation]
               +--> [audit]
```

**Nodes**:

- `main` (`start`) — manual trigger entry point.
- `audit` (`script`) — on the unconditional branch off `main`; always runs
  exactly once.
- `assess` (`script`) — declares typed output `verdict`, scripted to
  "approve"; carries the inert `retry:` block described above.
- `approved` (`script`) — its only `input:` entry carries `{from:
  "${nodes.assess.output}", when: "nodes.assess.verdict == 'approve'"}`;
  true against this run's output, so it runs.
- `publish` (`script`) — downstream of `approved`; an ordinary, unconditional
  edge, so it runs because its producer ran.
- `escalate` (`script`) — its only `input:` entry carries `{from:
  "${nodes.assess.output}", when: "nodes.assess.verdict == 'escalate'"}`;
  false against this run's output, so it and its descendant
  `notify_escalation` are suppressed via branch-suppression (a `skipped`
  node_run row, not a hard error).
- `notify_escalation` (`script`) — downstream of `escalate`; suppressed along
  with it.

**What to look for**:

- This pipeline has no agent/workflow nodes and declares no `binding_profile`,
  so it runs out of the box without an LLM. Trigger it (`artalized run
  conditional-edge`, per the CLI-invocation convention above).
- In the run monitor, `audit`, `assess`, `approved`, and `publish` render as
  completed while `escalate` and `notify_escalation` render as distinct
  grayed-out `skipped` cards; selecting a skipped node shows a read-only
  "Node skipped" card rather than a stuck "pending" or a live input box.
- Unlike `when-skip.yaml`'s startup-time gate, the suppression here is
  decided only after `assess` completes — the run monitor shows `assess`
  complete before its two gated edges resolve, rather than every skipped
  node being marked before the run starts.

---

## example-required-edge

**Purpose**: Demonstrates the `required` edge, the extension of the deterministic edge condition
(REQ-EXTENSION-026) a generated pipeline needs to project a choice as branches (REQ-EXTENSION-148). The condition
of an arm is declared once, on the arm's first node; every later node of the arm reads its predecessor through
`{from, required: true}` and is skipped with it, even when it also reads a value from a node before the choice.
Without `required`, that second read keeps the node live and it runs although its arm was not taken.

**File**: `packs/reference/pipelines/example-required-edge.yaml` (reference pack; no model call, so it runs out of the
box)

**Topology**:

```text
[begin] -> [context] -> [select] --+--> [left_first (edge condition)] --> [left_second (required)] --+
                                   |                                                                  +--> [join]
                                   +--> [right_first (edge condition)] --> [right_second (required)] -+
```

**Nodes**:

- `begin` (`start`) -- manual trigger entry point.
- `context` (`script`) -- publishes a value `left_second` and `right_second` also read.
- `select` (`script`) -- declares typed output `arm`, scripted to `right`.
- `left_first` (`script`) -- carries `nodes.select.arm == 'left'`; false, so it is skipped.
- `left_second` (`script`) -- a `required` edge from `left_first` plus a read of `context`; skipped with its arm.
- `right_first` (`script`) -- carries `nodes.select.arm == 'right'`; true, so it runs.
- `right_second` (`script`) -- a `required` edge from `right_first`; runs.
- `join` (`script`) -- ordered after the last node of each arm; runs once, after `right_second`.

**What to look for**: trigger it (`artalized run example-required-edge`). The run monitor shows `context`, `select`,
`right_first`, `right_second` and `join` completed and `left_first` and `left_second` as grayed-out `skipped`
cards. `join` has exactly one node run.

---

## example-group

**Purpose**: Demonstrates named node groups (REQ-UI-131). A node names its group with `group: <name>`, and the
pipeline-level block `groups: {<name>: {parent: <name>}}` nests one group in another. The run monitor draws a
group as one node that opens and closes, and folds skipped nodes into a marker with their count. Groups change
nothing about how the pipeline runs.

**File**: `packs/reference/pipelines/example-group.yaml` (reference pack; no model call, so it runs out of the box).
The pack declares `node.group` under `requires` in its manifest, so a platform without groups refuses the pack
with a clear message.

**Topology**:

```text
[begin] -> [compile] -> [check] --+--> [package] -----------------------------------------+--> [report]
                                  |                                                       |
                                  +--> [sign (edge condition)] --> [upload] --> [announce] +

Build:             compile, check
Release:           package, announce
Release > Publish: sign, upload
no group:          begin, report
```

**Nodes**:

- `begin` (`start`) -- manual trigger entry point; in no group.
- `compile` (`script`, `Build`) -- runs.
- `check` (`script`, `Build`) -- declares typed output `publish`, scripted to `no`.
- `package` (`script`, `Release`) -- runs.
- `sign` (`script`, `Publish`) -- carries `nodes.check.publish == 'yes'`; false, so it is skipped.
- `upload` (`script`, `Publish`) -- a `required` edge from `sign`; skipped with it.
- `announce` (`script`, `Release`) -- a `required` edge from `upload`; skipped with it.
- `report` (`script`) -- ordered after `package` and `announce`; runs. In no group.

**What to look for**: trigger it (`artalized run example-group`) and open the finished run in the run monitor, with
a client that draws groups.

1. The canvas shows four nodes: `begin`, `Build` (completed, 2 completed), `Release` (completed, 1 completed and
   3 skipped, because the nodes of `Publish` count too) and `report`.
2. Open `Release`: it shows `package`, the closed group `Publish` (skipped, 2 skipped) and a marker for 1 skipped
   node, which is `announce`.
3. Open `Publish`: `sign`, `upload` and `announce` are connected, so they are now one marker for 3 skipped nodes
   inside `Release`, and the frame of `Publish` states that its skipped nodes are folded outside it.
4. Turn on the show-skipped control: the three skipped nodes are drawn as cards.

Change the script of `check` to `echo yes` and run it again: every group completes and nothing folds.

---

## incident-store

**Purpose**: Demonstrates the native incident store for terminal failures. A
script node fails terminally (non-zero exit with no return-code routing), and
the engine automatically records an incident in the shared SQLite state store
at the moment of failure — headless, with no server or UI attached. Incidents
are deduplicated per run by failure signature: an identical repeat failure
within the same run (a resume, or a retry/fan-out construct re-failing the
node) increments the existing incident's occurrence count instead of creating
clone records, and the server broadcasts `incident_created` only for the first
occurrence within a run. A fresh trigger is a new run and opens its own
incident. Operators review and resolve the backlog from
the run monitor's failure detail, the `incidents.list`/`incidents.resolve`
server API, or the headless CLI.

**File**: [demo/pipelines/incident-store.yaml](../demo/pipelines/incident-store.yaml)

**Topology**:

```text
[main:start] --> [prepare] --> [flaky_deploy (exits 2)] --> [announce]
```

**Nodes**:

- `main` (`start`) — manual trigger entry point.
- `prepare` (`script`) — always succeeds, proving the run starts normally.
- `flaky_deploy` (`script`) — runs `demo/scripts/crash.py`, which prints a
  diagnostic to stderr and exits 2. It declares a `deploy_status` output it
  never gets the chance to produce (REQ-PIPELINE-072), so the failure is
  terminal and the engine records an incident carrying the failure reason and
  captured stderr, plus a composed declared-contract-vs-observed diagnostic.
- `announce` (`script`) — downstream of the failure; never runs.

**What to look for**:

- This pipeline has no agent/workflow nodes and declares no `binding_profile`,
  so it runs out of the box without an LLM. Trigger it (`artalized run incident-store`, per the CLI-invocation convention
  above); the run ends `failed`.
- List the backlog headlessly: `pipeline/.venv/bin/artalized-engine incidents
  --db ~/.artalized/state.db` shows the incident with its resolved state,
  occurrence count, failure reason, captured node context, and the
  content-derived `incident key` — the same stable identity the server puts on
  the wire, so a headless consumer keys its escalation on the value a connected
  one would see. Resume the SAME
  run through the server (the internal `run --run-id` worker) and list again: the same
  incident's occurrence count climbs (`x2`, `x3`, ...) — no clone records
  appear. A fresh trigger is a new run and opens a separate incident.
- In the run monitor, select the failed `flaky_deploy` node: the Failure Detail
  section gains an **Incidents** block showing severity, an occurrence-count
  badge, and an Open/Resolved chip. Press **Resolve** and the chip flips to
  Resolved in place — one resolve action per distinct failure, persisted via
  the server's `incidents.resolve` message into the same engine store.
- REQ-PIPELINE-072: the same Failure Detail section also gains a **Declared
  Contract** block, composed exactly once by the engine at the moment of
  failure — `flaky_deploy`'s declared `deploy_status` output paired with
  "not produced" (it never ran long enough to write it), and the node's
  granted-capability boundary (script nodes run with no network grant by
  default, so this reads "Granted capabilities: none"). The same composed
  payload also reaches the Agent Watchdog recovery prompt (see
  `agent-watchdog` below) and any add-on client reading the same
  `runs.get` public API — one composition, three renderers.
- A WebSocket subscriber (any authenticated client) receives one
  `incident_created` broadcast when the incident is first recorded; repeat
  identical failures update the record without re-emitting the event.
- The offline demo build (`cd ../artalized-ui && flutter run -d linux -t lib/main_demo.dart`)
  seeds a failed `deploy` node with one open (x3) and one resolved incident,
  plus a seeded Declared Contract diagnostic, so the Incidents block, the
  Resolve flow, and the declared-contract-vs-observed view are all
  demonstrable without a server.

---

## incident-escalation

**Purpose**: A pipeline whose only job is to fail terminally, so the engine records an incident
that an escalation consumer can read through the public `incidents.list` request and the
`incident_created` event. The consumer is shipped by an extension and is not part of this tree; the
demo workspace deploys none.

**File**: [demo/pipelines/incident-escalation.yaml](../demo/pipelines/incident-escalation.yaml)

**Topology**:

```text
[main:start] --> [prepare] --> [flaky_deploy (exits 2)]
```

**Nodes**:

- `main` (`start`) -- manual trigger entry point, no inputs.
- `prepare` (`script`) -- always succeeds.
- `flaky_deploy` (`script`) -- runs `demo/scripts/crash.py`, exits 2, and so records the incident.

**What to look for**:

- Trigger `incident-escalation` (`artalized run incident-escalation`): the run ends `failed` and the
  Incidents backlog lists one open incident for the pipeline.
- Flutter demo: the Incidents screen's `incident-escalation` fixture (the client repository's
  `lib/src/demo/`) seeds an already escalated incident shown as resolved.

---

## failure-reasons

**Purpose**: Demonstrates that a failed run records why it failed, and that a
non-zero exit is not automatically a failure. Two script nodes exit non-zero in
the same run; the only difference is whether the node declares return-code
routing covering the code it exits with. The routed one is control flow — the
node completes and traversal follows the mapped edge. The unrouted one is
terminal, and the engine records the node's captured stderr as its
`node_runs.failure_reason`, so the operator sees the real cause instead of the
generic `subprocess_died` literal.

**File**: [demo/pipelines/failure-reasons.yaml](../demo/pipelines/failure-reasons.yaml)

**Topology**:

```text
[main:start] --> [precheck (exits 1, routed)] --> [deploy (exits 2, unrouted)] --> [announce]
```

**Nodes**:

- `main` (`start`) — manual trigger entry point.
- `precheck` (`script`) — runs `demo/scripts/routed_exit.py`, which exits 1.
  The node's `outputs:` map covers exit 1 (`"1": blocked`), so the exit is a
  routed branch: the node does NOT go `failed` and its `failure_reason` stays
  empty.
- `deploy` (`script`) — runs `demo/scripts/crash.py`, which prints a diagnostic
  to stderr and exits 2. No `outputs:` block is declared, so nothing matches
  and the failure is terminal.
- `announce` (`script`) — downstream of the failure; never runs.

**What to look for**:

- This pipeline has no agent/workflow nodes and declares no `binding_profile`,
  so it runs out of the box without an LLM. Trigger it from **inside the demo
  workspace** — the CLI resolves pipelines by the caller's owning workspace, so
  running from the repo root finds none:

  ```bash
  cd "$(python3 -c "import json;print(json.load(open('.artalized/dev.json'))['workspace_path'])")"
  uv run --project <repo>/cli artalized run failure-reasons
  ```

  The run ends `failed`. (The console script is `artalized`; `ai <name>` is
  sugar for `artalized run <name>`.)
- Compare the two nodes in the state store — the routed exit carries no failure
  reason, the unrouted one carries the script's stderr:

  ```bash
  DB=$(python3 -c "import json;print(json.load(open('.artalized/dev.json'))['state_db_path'])")
  sqlite3 "$DB" \
    "SELECT node_id, status, failure_reason FROM node_runs WHERE run_id = '<run>';"
  ```

  `precheck` reads `completed` with an empty reason; `deploy` reads `failed`
  with `connection refused on port 8443` from the script's own stderr.
- Inspect the run row for the classification, which distinguishes a runtime
  node failure from a pipeline that refused to start:

  ```bash
  sqlite3 "$DB" \
    "SELECT status, failure_kind, failure_reason FROM runs ORDER BY start_timestamp DESC LIMIT 1;"
  ```

  `failure_kind` reads `node_failure`. A pipeline rejected by startup
  validation records `configuration_error` instead, and `subprocess_died` is
  reserved for a genuine crash that produced no captured reason at all.
- In the run monitor, the failure banner shows a **Node failure** label above
  the reason text, and selecting the failed `deploy` node shows its captured
  stderr in the Failure Detail section.

---

## agent-watchdog

**Purpose**: Demonstrates the Agent Watchdog -- an optional, run-level
`watchdog:` pipeline block (analogous to `schedule:`, not a positional DAG
node) that binds a recovery skill invoked whenever a node reaches a terminal
failed state from an unhandled runtime failure, after its own retry budget is
exhausted. A script node fails terminally (non-zero exit, no return-code
routing); the engine invokes the bound recovery skill through the existing
agent execution path with the failed node's identity, `failure_reason`, and
captured `output_detail` injected as context. The skill signals confidence
via `signal_confidence`; once the confidence gate clears, the node completes
with the repaired output and a durable `recovered_by_watchdog` marker in its
`output_detail`, and the run proceeds to the next node instead of failing.
Distinct from the unrelated `watch:`-node condition monitor, which this
codebase separately calls the "server watchdog" -- see the `agent-dialogue`
and reference-pack `example-conditional-watchdog` sections for that one.
The `watchdog:` block declares `max_attempts: 2` with `max_budget` left
unset (REQ-PIPELINE-063's subscription profile: unlimited spend, because a
subscription has no per-call cost to cap, and a second recovery cycle that
costs nothing extra). The scripted skill clears the confidence gate on the
first cycle, so `deploy` recovers on attempt 1 and the second cycle is never
needed. The documented default -- both fields omitted, resolving to one
attempt and an unlimited budget -- is what
[agent-watchdog-environmental](#agent-watchdog-environmental) declares. See
[agent-watchdog-unrecoverable](#agent-watchdog-unrecoverable) for the
API-metered profile, which sets both fields and actually exercises a second
attempt.

**File**: [demo/pipelines/agent-watchdog.yaml](../demo/pipelines/agent-watchdog.yaml)

**Topology**:

```text
[main:start] --> [prepare] --> [deploy (exits 2, recovered)] --> [announce]
```

**Nodes**:

- `main` (`start`) — manual trigger entry point.
- `prepare` (`script`) — always succeeds, proving the run starts normally.
- `deploy` (`script`) — runs `demo/scripts/deploy_needs_recovery.py`, which
  prints a diagnostic to stderr and exits 2. No `outputs:` routing is
  declared, so the failure is an unhandled runtime failure after the node's
  own (zero, for a script node) retry budget is exhausted -- exactly the
  Agent Watchdog's trigger. The pipeline's `watchdog:` block binds
  `mock:agent-watchdog-recovery`, whose scripted scenario always signals high
  confidence, so `deploy` completes with the repaired output.
- `announce` (`script`) — downstream of `deploy`; reached only because
  recovery succeeded (contrast with `incident-store`, where the sibling node
  is never reached).

**What to look for**:

- `binding_profile: mock` keeps this pipeline runnable out of the box: the
  Agent Watchdog's synthetic recovery invocation runs the scripted mock
  workflow instead of a real LLM. Trigger it (`artalized run agent-watchdog`);
  the run ends `completed`, not `failed`.
- Inspect the recovered node headlessly:

  ```bash
  DB=$(python3 -c "import json;print(json.load(open('.artalized/dev.json'))['state_db_path'])")
  sqlite3 "$DB" \
    "SELECT status, output, output_detail FROM node_runs WHERE node_id = 'deploy' ORDER BY start_timestamp DESC LIMIT 1;"
  ```

  `status` reads `completed`; `output_detail` carries
  `"recovered_by_watchdog": true` alongside the node's usual per-kind detail,
  so a recovered run is never indistinguishable from a clean one.
- **UI-facing walkthrough (REQ-UI-078)**: in the run monitor's DAG graph, the
  completed `deploy` node card carries a distinct teal recovered badge (a
  shield icon, top-right corner) — visible as soon as the run is selected,
  no click needed — that an ordinary completed node's card does not show.
  Select `deploy`: its detail panel shows a "Recovered by Agent Watchdog"
  label with the confidence score as a percentage (e.g. "confidence: 87%")
  directly above the node's regular output, instead of requiring the raw
  `output_detail` JSON to be inspected to notice the recovery.
- **While recovery runs (REQ-UI-114)**: the engine records `deploy` as
  `recovering` before each recovery cycle, so for the whole recovery window
  the run monitor no longer shows it as a plain running node. Watch the run
  live: the `deploy` card turns orange with the `Recovering` state label, and a
  watchdog marker in its top-right corner reads `attempt 1 of 2` (this
  pipeline declares `max_attempts: 2`). Select `deploy`: the Output tab opens
  on an "Agent Watchdog recovering" block with the recovery attempt counter
  and binding (`Recovery attempt 1 of 2 (recovery skill)`) above the original
  failure reason. The run header reads "Agent Watchdog recovery in progress —
  Deploy" while any node of the run recovers. When the cycle succeeds the card
  switches without a reload to `Succeeded` with the recovered badge, and the
  marker and the header line disappear. `artalized run agent-watchdog` prints the
  same state as `deploy: recovering (attempt 1 of 2, skill)` before
  `deploy: completed`. Everything comes from the public run state (`status:
  "recovering"` plus the `recovery` object on `runs.get`, `runs.dag` and
  `node_run_state_changed`), never from timing. A recovery that starts and
  ends between two server polls is still announced: the persisted counter
  proves the node was recovering, so subscribers receive the `recovering`
  frame before the terminal one. The mock recovery runs in
  well under a second, so the window is short on this pipeline; the offline
  demo (`flutter run -d linux -t lib/main_demo.dart`) holds a run of the
  reference-pack `example-agent-watchdog` mid-recovery at `attempt 1 of 2`
  so the recovering card can be studied at leisure. This requirement raises
  this pipeline's `max_attempts` from 1 to 2 so the live capture shows a real
  bound; the demo scripts are unchanged.
- REQ-PIPELINE-072: the recovery skill's own injected prompt also carries the
  composed declared-contract-vs-observed evidence (`deploy` declares no typed
  contract in this pipeline, so this reads "none declared for this node" for
  both directions, plus "Granted capabilities: none") -- the same payload the
  `incident-store` walkthrough shows rendered in the UI's Declared Contract
  block, here reaching the recovery skill as evidence rather than an
  instruction to produce a specific value.
- **Patched re-run (REQ-PIPELINE-097)**: the recovery funnel also lets a
  recovery write a patched copy of the failed node's own script,
  `context.md` or `contract.json` to
  `<config_root>/runs/<run_id>/patched/<node_id>/` (for `deploy`, a
  `deploy_needs_recovery.py` copy). Once the recovery invocation returns, and
  before its candidate output meets the confidence gate, the engine finds that
  copy and re-runs the node from it with its original resolved inputs. When
  the re-run passes, the node completes through the normal completion path and
  the run continues from it; the confidence gate is not consulted, because a
  passing re-run on the original inputs is the proof. The installed pack and
  the work tree are never modified, and every later use of the node in the run
  (a loop iteration, a fan-out instance, a retry) resolves the patched copy.
  The recovered node run's `output_detail` carries `"recovered_by_watchdog":
  true` plus a `patched_copy` key naming the run-scoped path and the files it
  replaced, while the attempt's `pack_revision` still names the installed pack.
  A nested pipeline shares its parent's run id, so a node of the child keeps
  its copies under `patched/sub-runs/<scope path>/<node_id>/` and never
  resolves the parent's copy. A re-run that itself fails leaves the skill's
  own candidate output to the confidence gate, as before.
  A copy carrying any other path (a helper script, `node.yaml`, a nested file,
  a link) is refused before the re-run: the node fails terminally and the
  incident's `suggested_fix` names the refused path. This pipeline's scripted
  recovery writes no patched copy, so this path is exercised by the engine
  test `pipeline/tests/test_patched_node_rerun.py`, not by this scenario.
- **Repair pipeline binding (REQ-EXTENSION-084)**: the `watchdog:` block can
  bind a pipeline (`pipeline: <pack>:<id>`) instead of a skill; exactly one of
  the two is required, validated at startup together with the pipeline's
  declared repair inputs. The engine starts the pipeline as a nested run inside
  the recovery cycle, passes it the failed node's identity, `failure_reason`,
  resolved inputs, recorded output and `output_detail`, the installed files its
  script, `context.md` and `contract.json` resolve to, and the run-scoped
  directories for the patched copy and the repair worktree, then runs the
  patched re-run above. Values longer than a script input may carry are cut in
  the typed inputs and held whole in a run-scoped evidence file
  (`<config_root>/runs/<run_id>/repair-evidence/<node_id>.json`, with a staged
  copy of each installed file beside it). This scenario's recovery is a skill,
  so see the reference-pack `example-watchdog-repair` entry for the pipeline
  binding; its engine tests are `pipeline/tests/test_watchdog_repair_pipeline.py`.
- See [agent-watchdog-unrecoverable](#agent-watchdog-unrecoverable) for the
  sibling scenario where the recovery confidence gate does not clear.

---

## agent-watchdog-unrecoverable

**Purpose**: Sibling scenario to `agent-watchdog`: the recovery skill
attempts a repair but signals LOW confidence, so the engine's recovery
confidence gate never clears and the candidate output is not trusted. The run
fails terminally exactly as it would with no watchdog attached, but only
after a watchdog incident -- the diagnosis, the action attempted, and the
recovered-versus-failed outcome -- is written to the incident store on top of
the plain failure_reason a watchdog-less run would have recorded on its own.
The watchdog never opens a mid-run human interaction, whether recovery
succeeds or not.

This scenario also demonstrates the REQ-PIPELINE-063 API-metered cap
profile: the `watchdog:` block sets `max_attempts: 2` and `max_budget: 5000`
(contrast with `agent-watchdog`'s subscription profile, `max_attempts: 2`
with `max_budget` unset, whose recovery succeeds on the first cycle).
Because the scripted recovery skill signals low confidence deterministically
every time, both attempts run and both fail the gate, so the run still fails
terminally -- but the incident's `attempts` field reads `2`, proving
`max_attempts` bounds a real multi-cycle loop rather than a single try. No token/cost-usage signal exists anywhere in the
codebase today (the requirement's own resolved Open Question), so the
incident's `budget_consumed` field reads unmeasured even though a
`max_budget` is configured -- an absent cost signal never trips the budget
cap on its own.

**File**: [demo/pipelines/agent-watchdog-unrecoverable.yaml](../demo/pipelines/agent-watchdog-unrecoverable.yaml)

**Topology**:

```text
[main:start] --> [prepare] --> [deploy (exits 2, not recovered)] --> [announce]
```

**Nodes**:

- `main` (`start`) — manual trigger entry point.
- `prepare` (`script`) — always succeeds, proving the run starts normally.
- `deploy` (`script`) — runs `demo/scripts/deploy_needs_recovery.py`, same as
  `agent-watchdog`. The pipeline's `watchdog:` block binds
  `mock:agent-watchdog-unrecoverable`, whose scripted scenario signals LOW
  confidence, so recovery does not clear the gate and the run fails
  terminally.
- `announce` (`script`) — downstream of the failure; never runs.

**What to look for**:

- Trigger it (`artalized run agent-watchdog-unrecoverable`); the run ends
  `failed`, same as a watchdog-less failure.
- List the backlog headlessly and inspect the enriched incident:

  ```bash
  pipeline/.venv/bin/artalized-engine incidents --db ~/.artalized/state.db
  ```

  The incident's `suggested_fix` carries the watchdog's own diagnosis
  (`agent watchdog diagnosis: ...`), the action it attempted
  (`repair or synthesize output`), the outcome (`outcome: failed`), and the
  actual `attempts: 2`/`budget_consumed: unmeasured` counts (REQ-PIPELINE-063
  AC-003) -- alongside the plain `failure_reason` a watchdog-less run records
  on its own. `--format json` surfaces the same `attempts`/`budget_consumed`
  values as their own typed incident row columns, not just prose in
  `suggested_fix`.
- **UI-facing walkthrough (REQ-UI-078)**: in the run monitor, select the
  failed `deploy` node. Once its incident loads, the node's DAG card gains a
  distinct amber "attempted recovery" badge (a wrench icon, top-right
  corner) -- visually different from an ordinary unhandled failure's plain
  red card, which carries no such badge. The Failure Detail sub-section's
  Incidents block gains an "Agent Watchdog attempted recovery" note beneath
  the incident's severity/occurrence/state row, showing the parsed
  Diagnosis and Action attempted text -- no need to read the raw
  `suggested_fix` string to see what the watchdog tried. Contrast this with
  a watchdog-less failure (e.g. `incident-store`'s `flaky_deploy`), whose
  incident carries no such note and whose card carries no such badge.
- **While recovery runs (REQ-UI-114)**: as in
  [agent-watchdog](#agent-watchdog), `deploy` shows the orange `Recovering`
  card while the watchdog works on it, but here the marker counts out of
  two: `attempt 1 of 2`, then `attempt 2 of 2` as the second cycle starts
  (`artalized run` prints `deploy: recovering (attempt 1 of 2, skill)` and
  `(attempt 2 of 2, skill)`). The mock cycles are quick, so a one-second
  server poll may only catch the second. When both cycles fail the gate, the card
  switches without a reload to `Failed`, and the attempted-recovery badge
  follows as soon as the incident is recorded.
- No `human_input` dialogue ever opens during the recovery attempt, whether
  it succeeds or fails: the Agent Watchdog is fully autonomous by design
  (PRD "Human-in-the-Loop by Design" -- autonomous up to the point it cannot
  safely proceed).

---

## agent-watchdog-environmental

**Purpose**: Demonstrates that the Agent Watchdog does not dispatch an LLM
repair for an environmental failure (REQ-PIPELINE-113). Before recovery, the
engine classifies every node failure into a named failure class. Four classes
are environmental -- `tool_permission_denied`, `assistant_login_missing`,
`git_remote_unavailable` and `sandbox_refusal` -- because no edit to the node's
code or definition can repair them, and they hold whatever the node was
granted. A failure in one of them ends the node `failed` with the class and
cause named, and no repair starts. A failure from the node's own code is
`code_or_definition` and is still repaired exactly as in `agent-watchdog`.

This scenario arms the same `watchdog:` block as `agent-watchdog`, but the
failing node's cause is the git remote rejecting its credentials, so the node
fails with class `git_remote_unavailable` and the bound recovery skill is
never invoked.

**File**: [demo/pipelines/agent-watchdog-environmental.yaml](../demo/pipelines/agent-watchdog-environmental.yaml)

**Topology**:

```text
[main:start] --> [prepare] --> [push_release (git auth rejected, not repaired)] --> [announce]
```

**Nodes**:

- `main` (`start`) -- manual trigger entry point.
- `prepare` (`script`) -- always succeeds, proving the run starts normally.
- `push_release` (`script`) -- runs `demo/scripts/push_release_denied.py`,
  which prints git's `fatal: Authentication failed` message and exits 128. The
  pipeline's `watchdog:` block binds `mock:agent-watchdog-environmental`, a
  recovery skill that would succeed if it ever ran -- the demo shows it does not.
- `announce` (`script`) -- downstream of the failure; never runs.

**What to look for**:

- Trigger it (`artalized run agent-watchdog-environmental`); the run ends
  `failed`.
- `artalized runs status <run-id>` prints, beneath the failed node,
  `failure_class: git_remote_unavailable -- a git remote is unreachable or
  rejected the node's authentication ...`. `artalized node-history show
  <node-run-id>` prints the same line beside `failure_diagnostic`.
- The incident's `suggested_fix` reads `configuration finding: failure class
  git_remote_unavailable: ...; not attempted by Agent Watchdog recovery`, in
  contrast with `agent-watchdog-unrecoverable`, whose incident carries the
  watchdog's diagnosis and attempt count.
- **Not-attempted marker (REQ-UI-115)**: the run monitor tells a failure the
  Agent Watchdog deliberately did not attempt apart from one it tried to
  recover. The failed `push_release` card carries a `Recovery not attempted:
  Environmental` marker (hover it for the full reason) instead of the
  attempted-recovery badge, and its incident detail states the reason in words,
  naming the class: `Agent Watchdog recovery not attempted: environmental
  failure class git_remote_unavailable: ...`. `artalized node-history show
  <node-run-id>` prints the same sentence on a `watchdog_not_attempted:` line.
  The marker names one of three reasons: `Environmental` (a class no code edit
  can repair), `Config finding` (a configuration finding, such as a capability
  the node was never granted) or `Budget cap` (the run budget cap was already
  reached before the first attempt). It appears only when the pipeline declares
  an enabled `watchdog:`; a failed node in a pipeline without one shows neither
  the marker nor the attempted badge, and a failure whose cap was reached after
  one or more attempts is an attempted recovery and keeps its badge.
- **Offline demo**: the seeded run carries both reasons the demo pipelines can
  produce. `Push release` shows `Environmental` (mirroring this pipeline), and
  `Publish docs` shows `Budget cap` -- no shipped demo pipeline reaches the run
  budget cap before its first attempt, so that node exists in the Flutter demo
  fakes only. Select either node and open the Incidents tab to read the reason.
- No repair run starts: the run has no `push_release__agent_watchdog_recovery`
  node run, no nested repair-pipeline run, and no `watchdog_recovery` row in
  the Tokens tab.
- **UI-facing walkthrough**: in the run monitor, select the failed
  `push_release` node. Its Failure Detail's Declared Contract sub-section ends
  with `Configuration finding (git_remote_unavailable): ...`, naming the class
  beside the cause. The offline demo seeds the same node (`Push release`) so
  the view renders without a live server. Contrast with `deploy`, whose
  failure class is `code_or_definition` and shows no finding line.
- **E2E scenarios**: `./demo/run-tests.sh --no-auth --scenario
  environmental_not_repaired` drives this pipeline on a real server and asserts
  `push_release` fails, `announce` never starts and the run ends `failed`. Its
  contrast, `--scenario code_defect_repaired` (under
  `demo/pipelines/agent-watchdog/tests/`), asserts that a failure from the node's
  own code is still repaired and the run completes. The scenario runner cannot
  count repair rows; query the state database for the absence of a
  `watchdog_recovery` usage row, as `pipeline/tests/test_failure_class.py` does.

---

## agent-watchdog-integration

**Purpose**: End-to-end demonstration of the hand-off from a proven watchdog repair to its patch
integration (REQ-PIPELINE-123). The pipeline-level `watchdog:` block binds a repair pipeline and
names an integration pipeline (`integration: <pack>:<id>`). `deploy` runs a broken installed script;
the bound repair pipeline publishes a patched copy and a repair finding; the engine re-runs `deploy`
from the copy, the re-run passes, and the repair is proven. The engine records `repair_finding` on the
recovered node run, and once the run has ended the server starts the integration pipeline as a run of
its own, passing it only `finding_path`. The engine never starts it, and the recovering run neither
waits for it nor depends on its outcome. Distinct from the single-construct reference
`example-watchdog-integration` (see the reference pack entries), which isolates the `integration:`
field; this scenario adds the surrounding run and the demo script that reads the result.

**File**: [demo/pipelines/agent-watchdog-integration.yaml](../demo/pipelines/agent-watchdog-integration.yaml)
(mock binding: [demo/bindings/agent-watchdog-integration.mock.binding.yaml](../demo/bindings/agent-watchdog-integration.mock.binding.yaml))

**Topology**:

```text
[main:start] --> [prepare] --> [deploy (fails, repaired and proven)] --> [announce]
                                  after the run ends: server starts reference:example-watchdog-integrate
```

**Nodes**:

- `main` (`start`) -- manual trigger entry point.
- `prepare` (`script`) -- always succeeds, proving the run starts normally.
- `deploy` (`script`) -- runs the reference pack's installed `flaky-deploy.sh`, which always exits
  non-zero. The `watchdog:` block binds `reference:example-watchdog-finding-patch`, which publishes a
  patched `flaky-deploy.sh` and a minimal finding; the patched re-run passes, so `deploy` completes
  with `"recovered_by_watchdog": true` and a `repair_finding` in its `output_detail`.
- `announce` (`script`) -- downstream of `deploy`; reached because the repair succeeded.

The integration pipeline, `reference:example-watchdog-integrate`, is a stand-in for a real
integration pipeline: one script node reads the finding, merges nothing and calls no
agent, and refuses a finding without `schema_version` with the marker `patch-integration
refused: guard schema_version: ...`, so a refusal reaches incident escalation. The
whole scenario runs on the mock profile with no LLM.

**The two switches**: a run starts the integration only when both are on.

1. The block field `integration:` -- the pipeline author names the integration pipeline (set here).
2. The operator setting `"watchdog_integration": true` in `.artalized/server.json`, off by default
   because the production integration merges without a pull request and needs branch protection that
   admits its identity (see
   [Branch protection for patch integration](repair-finding.md#branch-protection-for-patch-integration)).
   See [configuration.md](configuration.md#watchdog-integration-watchdog_integration).

With the setting off, the recovered node run says the integration was not started and why.

**Running it**:

```bash
./demo/launch.sh --no-auth                       # integration off: the default
python3 demo/scripts/watchdog_integration_demo.py
```

The script triggers the pipeline, waits for the run, reads `runs.get` and prints the recovered node's
integration line, then exits 0 whichever answer it gets:

```text
Recovered node integration (reference:example-watchdog-integrate):
  not started: watchdog_integration is off in the server settings (operator opt-in, off by default)
  Set "watchdog_integration": true in .artalized/server.json and restart the server to start it.
```

To see the started case, add `"watchdog_integration": true` to `.artalized/server.json`, restart the
server and run the script again:

```text
Recovered node integration (reference:example-watchdog-integrate):
  started run <id> (completed)
```

The `.artalized/server.json` key is for trusted development only: the production integration runs with
`ARTALIZED_SANDBOX=disabled`, and this scenario's stand-in is the only integration that is safe to
start on a demo workspace.

**What to look for**:

- The run ends `completed` whether or not the setting is on.
- **UI**: select `deploy` in the run monitor; its detail panel shows a `Patch integration: run <id>`
  link that opens the integration run when one started, `Patch integration starting` while the
  decision is being recorded, and `Patch integration not started: <reason>` otherwise. The decision
  lands a moment after the run ends, so the line updates without a reload.
- **CLI**: `artalized runs status <run-id>` prints the same state under the recovered node:
  `integration: started run <id> (reference:example-watchdog-integrate)` or `integration: not started
  (reference:example-watchdog-integrate) - <reason>`.
- **Once per finding**: the server records each finding path once (a unique key), so a finding starts
  at most one integration run however many times the server restarts or the run is re-read.
- **E2E exercise**: `./demo/run-tests.sh --no-auth --scenario proven_repair_integration` (under
  `demo/pipelines/agent-watchdog-integration/tests/`) drives this pipeline on a real server and asserts
  the repair completes the run; it leaves the setting at its default, so it does not assert the
  integration run.
- Engine and server tests: `pipeline/tests/test_watchdog_integration.py`,
  `server/tests/test_repair_integration.py` and `server/tests/test_watchdog_integration_demo.py`.

---

## fanout-merge

**Purpose**: End-to-end demonstration of the fan-out per-branch scope and
explicit aggregation contract on top of the static fan-out + merge primitive.
Each fan-out branch runs an interior node in its own variable subscope, the
fan-out declares an `outputs:` aggregation block that collects the interior
output across branches into an ordered list, and a downstream node outside the
fan-out consumes that aggregated output through a parent-side reference.

**File**: [demo/pipelines/fanout-merge.yaml](../demo/pipelines/fanout-merge.yaml)

**Topology**:

```text
[main] -> [regions (fan-out)] -> [assess] -> [sync (merge)] -> [report]
```

**Nodes**:

- `main` (`start`) — pipeline entry on the `main` branch.
- `regions` (`fan-out`) — one branch per region (`us-east`, `eu-west`,
  `ap-south`). Declares `outputs: { assessments: "${nodes.assess.output}[]" }`;
  the `[]` suffix collects each branch's `assess` output into an ordered list
  written to `nodes.regions.output.assessments`.
- `assess` (`script`, interior) — runs once per branch in an isolated subscope
  (`assess_region.py`). Reads `${item.value}` as the branch's region and emits a
  one-line assessment, proving inner short IDs do not collide across branches.
- `sync` (`merge`) — synchronization barrier; waits for every branch to reach a
  terminal state and performs no aggregation of its own.
- `report` (`script`) — parent-side consumer (`summarize_assessments.py`). Reads
  the aggregated list via `${nodes.regions.assessments}` and prints a roll-up.

**What to look for**:

- After the run, `nodes.regions.output.assessments` holds one element per branch
  in declared order (`us-east`, `eu-west`, `ap-south`).
- `report` receives the aggregated list even though it never references the inner
  `assess` node directly — the aggregated output is the only supported
  cross-boundary channel.
- Rewriting `report` to reference `${nodes.assess.output}` (an inner node) from
  outside the fan-out is rejected at startup with a hint to use the fan-out's
  aggregated output.

The single-construct counterpart in the `reference` pack is
[example-fan-out-aggregation.yaml](../packs/reference/pipelines/example-fan-out-aggregation.yaml),
which additionally isolates the optional `as:` named iteration scope.

---

## scoped-review-fanout

**Purpose**: End-to-end demonstration of a fan-out interior `pipeline` node —
dynamically spawning N scoped sub-workflows, the primary real-world fan-out
use case REQ-PIPELINE-062 unblocks. An upstream node emits a runtime-computed
list of review scopes; the dynamic fan-out spawns one branch per scope; each
branch invokes the `scoped-review` sub-pipeline scoped to that branch's value;
the fan-out aggregates the per-branch review reports; a downstream node
outside the fan-out consumes the aggregated list.

**File**:
[demo/pipelines/scoped-review-fanout.yaml](../demo/pipelines/scoped-review-fanout.yaml)
(subpipeline:
[demo/pipelines/scoped-review.yaml](../demo/pipelines/scoped-review.yaml))

**Topology**:

```text
[begin] -> [producer] -> [regions (fan-out: dynamic, partial_success)] -> [review] -> [sync (merge)] -> [report]
```

**Nodes**:

- `begin` (`start`) — pipeline entry on the `main` branch.
- `producer` (`script`) — emits a newline-delimited, runtime-computed list of
  review scopes (`list_review_scopes.py`); the dynamic fan-out resolves its
  branch count and per-branch values from this output at runtime
  (REQ-PIPELINE-017), never from a hardcoded `items:` list.
- `regions` (`fan-out`, `dynamic: true`, `policy: partial_success`) — one
  branch per scope. Declares
  `outputs: { reports: "${nodes.review.report}[]" }`; a scope that fails
  review does not block the others -- its slot in `reports` is `null`, aligned
  with an envelope in the parallel `reports_errors` list.
- `review` (`pipeline`, interior) — runs once per branch
  (REQ-PIPELINE-062 AC-001): the call-site binding
  `inputs: { scope: "${item.value}" }` resolves to the active branch's scope
  before `scoped-review` is invoked, so the sub-pipeline sees it as
  `${pipeline.scope}`. Its declared `report` output collects into the
  fan-out's `reports` aggregation exactly like a `script` interior node's
  output would.
- `sync` (`merge`) — synchronization barrier; waits for every branch to reach
  a terminal state.
- `report` (`script`) — parent-side consumer (`summarize_reviews.py`). Reads
  the aggregated list via `${nodes.regions.reports}` and prints a roll-up.

**What to look for**:

- After the run, `nodes.regions.output.reports` holds one review report per
  scope, in the order `producer` emitted them.
- `scoped-review`'s own `assess` node ran once per branch, in an isolated
  `nodes.regions.branches.<i>.nodes.review.*` sub-run scope — two branches
  never see each other's `${pipeline.scope}` value.
- Each branch's sub-pipeline invocation is a genuinely separate sub-run: it
  cannot reach the parent's `${pipeline.*}` or any other branch's `${nodes.*}`,
  matching the REQ-PIPELINE-030 subpipeline I/O boundary.

The single-construct counterpart in the `reference` pack is
[example-fan-out-interior-pipeline.yaml](../packs/reference/pipelines/example-fan-out-interior-pipeline.yaml)
(AC-001), alongside
[example-fan-out-interior-agent.yaml](../packs/reference/pipelines/example-fan-out-interior-agent.yaml)
(AC-002/AC-003) — an `agent` interior node isolated the same way, reusing the
existing `example-analyse` mock contract so it runs with no real LLM.
Two branch instances of that same `review` agent node write `write_output` to
distinct variable-store scopes: the engine spawns each branch's MCP server
under a branch-qualified `ARTALIZED_NODE_ID`
(`<fan-out>.branches.<index>.nodes.<inner>`), so
`server/artalized_server/mcp.py::_resolve_node_run_id`'s `(run_id, node_id)`
lookup resolves each branch's own `node_runs` row by construction rather than
the two branches' shared most-recent row (closing the REQ-PIPELINE-033
arch-001 gap).

---

## deep-audit-target

**Purpose**: The pipeline a **deep audit** (REQ-PIPELINE-152, user guide:
[run-audit.md](run-audit.md)) is planned for. The deep audit has an auditor model judge
chosen nodes of a pipeline from its recorded runs, against the scopes `intent`,
`correctness`, `efficiency`, `fit` and `robustness`. It is never switched on per run and
re-executes nothing: you plan it from history (no model is called), read the plan with its
estimate and cap, and only an approved plan starts the `artalized/run-auditor` pipeline
(on the mock binding here) as a run of its own, so its cost never enters this pipeline's
runs.

**File**: [demo/pipelines/deep-audit-target.yaml](../demo/pipelines/deep-audit-target.yaml)

**Topology**:

```text
[main:start] --> [prepare] --> [draft (agent)] --> [check: sub-validate] --> [deploy (exits 2, recovered)] --> [announce]
```

**Nodes**:

- `main` (`start`) -- manual trigger entry point.
- `prepare` (`script`) -- prints the release notes the next node summarizes.
- `draft` (`agent`, `output_delivery: final_message`) -- summarizes them in one sentence.
  The run-auditor's mock workflow places a verdict by an `audit-demo-<scope>` marker in the
  audited node's recorded input; `draft`'s input carries the intent, efficiency and fit
  markers, so those three findings are on it.
- `check` (`pipeline`) -- runs [sub-validate](#sub-validate) as a sub-run; the call site
  binds the correctness marker into the sub-run node's `analysis` input, so that finding sits
  inside the sub-run.
- `deploy` (`script`) -- exits 2; the pipeline-level `watchdog:` block recovers it
  (`mock:agent-watchdog-recovery`), so the robustness scope has a recovery to judge. Its
  input carries the robustness marker.
- `announce` (`script`) -- reached only because recovery succeeded.

**How to run it**:

- `demo/init.sh` (run by `demo/launch.sh`) runs `demo/scripts/seed_audit_history.py`, which
  triggers `deep-audit-target`, `example-deep-audit` and
  [`audit-patch-target`](#audit-patch-target) for real until every node definition
  has `analytics_min_sample` recorded executions, which the efficiency scope needs, and
  triggers nothing when the server already holds them. Nothing is written to the state database by the script.
- Run the commands below from the demo workspace. Each step prints the id the next one needs.

**1. Plan**. No model is called:

```bash
artalized deep-audit plan deep-audit-target \
    --node workspace:deep-audit-target/draft \
    --node workspace:deep-audit-target/check/check \
    --node workspace:deep-audit-target/deploy \
    --node workspace:deep-audit-target/announce
```

The plan lists the nodes and, under `Evidence`, the scopes to judge and what the auditor will read.
Sizes and estimates vary
with the recorded history:

```text
Deep-audit plan <plan-id> [proposed]
Spending cap: 10020 tokens (the estimate; lower it with approve --cap)

node_identity                            executions  sessions  tier    estimate_tokens  basis
workspace:deep-audit-target/draft        2           1         sonnet  2111             evidence_size
workspace:deep-audit-target/check/check  2           1         sonnet  2836             evidence_size
workspace:deep-audit-target/deploy       2           1         sonnet  3202             evidence_size
workspace:deep-audit-target/announce     2           1         sonnet  1871             evidence_size
```

In a terminal the command then asks for confirmation. Answer `n` to approve by id in the next step,
which is also how a script or an agent leaves the decision to a person.

**2. Approve**, leaving out `announce`. This is the only step that starts the auditor:

```bash
artalized deep-audit approve <plan-id> --drop workspace:deep-audit-target/announce
```

**3. Read the verdicts**. Repeat until the status is `completed`:

```bash
artalized deep-audit show <plan-id>
```

The output ends with the nodes not covered, the measured tokens and the verdicts. The findings
among them, without the `verdict id` line that closes each verdict:

```text
Not covered:
  workspace:deep-audit-target/announce: dropped at approval

Measured tokens: not measured

Verdicts:
  workspace:deep-audit-target/draft intent: finding (warn) - Mock: the recorded output does not serve the stated purpose of the node.
  workspace:deep-audit-target/check/check correctness: finding (fail) - Mock: the recorded output does not follow from the inputs of the node.
  workspace:deep-audit-target/draft efficiency: finding (warn) - Mock: token usage is well above the baseline of the definition.
    origin: workspace_or_framework_context, handbook rule: agent-session-context
  workspace:deep-audit-target/draft fit: finding (info) - Mock: the recorded work was mechanical and needed no judgement.
    origin: projection_or_topology, handbook rule: node-type-selection
    proposal: Replace this agent node with a script node; hand the change to the pipeline generator.
  workspace:deep-audit-target/deploy robustness: finding (warn) - Mock: the execution did not succeed on its first attempt; it needed a retry or a watchdog recovery.
```

**4. Plan from suspects, and hit the cap**. `bounded-retry` has a node the free
[pipeline audit](#pipeline-audit-req-pipeline-151) ranks as a suspect, because its attempts end in
different outputs:

```bash
artalized deep-audit plan bounded-retry --suspects
artalized deep-audit approve <plan-id> --cap 1
artalized deep-audit show <plan-id>
```

The plan holds `workspace:bounded-retry/validate` with two `diverging` executions. A cap of 1 token
admits no session, so the audit completes with no verdict and lists the node as not covered:
`spend cap reached`.

**What to look for**:

- There is one finding per scope, on the node it is about: intent, efficiency and fit on `draft`,
  correctness on the sub-run's `check` node, robustness on the recovered `deploy`.
- `deep-audit-target` behaves the same in every run, so it has no suspects and
  `deep-audit plan deep-audit-target --suspects` returns an empty plan.
- Planning `draft` again lists it as already judged. Add
  `--rejudge workspace:deep-audit-target/draft` to plan it anyway.
- If the pipeline runs again between the plan and the approval, nothing starts: `approve` returns a
  rebuilt plan with a new id.
- The mock auditor reports no token usage, so the cost reads `not measured`, never zero. A real
  binding measures each session and counts it against the cap.
- In the client's offline demo (`lib/main_demo.dart`), open `deep-audit-target`, choose the pipeline
  audit, plan a deep audit of the suspects, drop a node or lower the cap, and approve. After a few
  seconds the verdicts and the measured spend appear, and the judged nodes carry a badge on the
  run's graph. Unlike the real pipeline, the offline one has suspects.
- The single-construct counterpart in the `reference` pack is
  [example-deep-audit.yaml](../packs/reference/pipelines/example-deep-audit.yaml).

---

## audit-patch-target

**Purpose**: The pipeline whose deep-audit findings become **audit patches** (REQ-PIPELINE-109). An
author model writes a patched copy of the node, the platform replays the finding's executions with
the original and with the patched files, and the patch counts as proven only when the replay shows it
is better. This pipeline gives one proven and one unproven patch on the mock binding. The installed
files and the audited runs never change.

**File**: [demo/pipelines/audit-patch-target.yaml](../demo/pipelines/audit-patch-target.yaml)

**Topology**:

```text
[main:start] --> [total (script)] --> [summary (agent)]
```

**Nodes**:

- `main` (`start`) -- manual trigger entry point.
- `total` (`script`, `side_effects: none`) -- prints the total of `12,30,8`. Its script leaves the
  last amount out, so it prints 42 instead of 50. The script file carries the
  `audit-demo-correctness` marker, by which the mock auditor places a correctness finding.
- `summary` (`agent`, `side_effects: none`) -- puts the total in a sentence. Its brief, a
  `context.md` named through `prompt_file:`, asks for needless reading and carries the
  `audit-demo-efficiency` marker.

Both files are in `demo/nodes/`, which `demo/setup.sh` copies to the project's `.artalized/nodes/`. A
replay runs in a clone of the workspace plus its configuration, so it finds them there. The demo
workspace git-ignores `demo/`, so a script under `demo/scripts/` would be missing in the clone.

**How to run it**:

`demo/init.sh` (run by `demo/launch.sh`) records the history the deep audit needs. Run the commands
below from the demo workspace. Each step prints the id the next one needs; ids, sizes and estimates
differ on your machine. Answer `n` where a command asks to approve, and approve by id in the step
after it.

**1. Run a deep audit** of the two nodes and read its verdicts:

```bash
artalized deep-audit plan audit-patch-target \
    --node workspace:audit-patch-target/total \
    --node workspace:audit-patch-target/summary
artalized deep-audit approve <deep-audit-id>
artalized deep-audit show <deep-audit-id>
```

Repeat `show` until the status is `completed`. Two of the ten verdicts are findings:

```text
  workspace:audit-patch-target/total correctness: finding (fail) - Mock: the recorded output does not follow from the inputs of the node.
    verdict id: <total-verdict-id>
  workspace:audit-patch-target/summary efficiency: finding (warn) - Mock: token usage is well above the baseline of the definition.
    origin: workspace_or_framework_context, handbook rule: agent-session-context
    verdict id: <summary-verdict-id>
```

**2. Plan the patches**. No model is called:

```bash
artalized audit-patch plan <deep-audit-id> \
    --finding <total-verdict-id> --finding <summary-verdict-id>
```

On the demo server (a sketch, not a runnable example) it prints:

```text
Audit-patch plan <plan-id> [proposed] of deep audit <deep-audit-id>
Spending cap: 38467 tokens (the estimate; lower it with approve --cap)

verdict_id            node_identity                         scope        executions  estimate_tokens
<total-verdict-id>    workspace:audit-patch-target/total    correctness  2           6044
<summary-verdict-id>  workspace:audit-patch-target/summary  efficiency   2           32423

Findings:
  <total-verdict-id>: Mock: the recorded output does not follow from the inputs of the node.
    patchable files: audit_patch_total.py
    estimate: authoring 2272 (evidence_size), replay 0 (no_model), judging 3772 (evidence_size)
  <summary-verdict-id>: Mock: token usage is well above the baseline of the definition.
    patchable files: context.md
    estimate: authoring 2379 (evidence_size), replay 22284 (evidence_size), judging 7760 (evidence_size)
```

**3. Approve**. Only this step starts the author, the replays and the auditor, all under one cap:

```bash
artalized audit-patch approve <plan-id>
artalized audit-patch show <plan-id>
```

Repeat `show` until the status is `completed`, about half a minute. It also lists the cost per step.

**4. List the patches** of the deep audit:

```bash
artalized audit-patch list --deep-audit <deep-audit-id>
```

On the demo server (a sketch, not a runnable example) it prints:

```text
Patch <patch-id> [proven]: workspace:audit-patch-target/total correctness
  verdict: <total-verdict-id>
  replay evidence:
    execution      comparison      side      completed  median_tokens  verdict
    <execution-1>  <comparison-1>  original  1/1        not measured   not judged
    <execution-1>  <comparison-1>  patched   1/1        not measured   pass
    <execution-2>  <comparison-2>  original  1/1        not measured   not judged
    <execution-2>  <comparison-2>  patched   1/1        not measured   pass
  regression test: fails on the installed files, passes on the patched files
  repair finding: <workspace>/.artalized/runs/<author-run-id>/repair-findings/sub-runs/<patch-id>/total.json
  integration: not_started - not integrated because the pipeline of the node names no integration pipeline (watchdog.integration)

Patch <patch-id> [unproven]: workspace:audit-patch-target/summary efficiency
  verdict: <summary-verdict-id>
  reason: the tokens of execution <execution-3> were not measured on every sample
  replay evidence:
    execution      comparison      side      completed  median_tokens  verdict
    <execution-3>  <comparison-3>  original  3/3        not measured   not judged
    <execution-3>  <comparison-3>  patched   3/3        not measured   not judged
    <execution-4>  <comparison-4>  original  3/3        not measured   not judged
    <execution-4>  <comparison-4>  patched   3/3        not measured   not judged
```

**What to look for**:

- `total` is proven by a regression test: the author states the expected total of each execution, and
  the test fails on the installed script and passes on the patched one. The auditor then has to pass
  the patched output too.
- `summary` is unproven for a real reason. An efficiency patch needs fewer measured tokens, and the
  mock binding reports none. Its samples are not judged, because no verdict could still prove it.
- A script replay runs once per side, an agent replay three times (`replay_default_samples`).
- Only the proven patch has a repair finding. The server starts no integration for it, because this
  pipeline names none in `watchdog.integration`; see [repair-finding.md](repair-finding.md).
- Planning the `total` finding again is refused, because it has a proven patch. The `summary` finding
  can be planned again.
- The mock author returns fixed files from
  [audit-patch-author.yaml](../packs/artalized/mock-workflows/audit-patch-author.yaml). A change to
  the script, the brief or the input `amounts` has to be made there too.
- The end-to-end proof is `server/tests/test_audit_patch_e2e.py`.

**In the client's offline demo**: run `cd ../artalized-ui && flutter run -d linux -t
lib/main_demo.dart` and sign in. Open a run of `deep-audit-target`, choose **Pipeline audit**, plan a
deep audit of the suspects and approve it. When it has ended, choose findings under **Patches** and
press **Plan patches**. The plan shows the files a patch may change, the estimate by step and the cap;
nothing starts until you approve it.

- The `deploy` robustness finding is proven: the original fails where the recorded execution failed,
  and the patched script completes. It is shown as merged, with its commit, its integration run and
  the failure rate before and after.
- The `check` correctness finding stays unproven. Its node runs inside a called pipeline, which a
  replay refuses, and the plan warns about that before you approve.
- Select the `draft` node for the deep audit to see an efficiency patch that stays unproven because
  the median tokens rose, and a fit finding that cannot be chosen.
- On a desktop-width window the run's monitor lists the same patches in its **Audit patches** tab.

The fakes are in the client repository's `lib/src/demo/demo_audit_patches.dart`, and its
`integration_test/demo_run_audit_test.dart` runs this walkthrough.

---

## example-exercises

**Purpose**: Demonstrates the named exercises a pipeline ships beside its own
definition (REQ-PLATFORM-060, [doc/exercises.md](exercises.md)). The pipeline
is [packs/reference/pipelines/example-exercises.yaml](../packs/reference/pipelines/example-exercises.yaml);
its exercises are
[example-exercises.exercises.json](../packs/reference/pipelines/example-exercises.exercises.json).

**Topology**:

```text
[begin:start] --> [intake] --> [route (agent_router)] --escalate--> [escalate_handler]
                                      \--standard--> [standard_handler]
```

**What each node demonstrates**:

- `intake` -- a script that carries the `request` trigger input forward as
  `processed_output`.
- `route` -- an `agent_router` node on the mock binding. Its
  `example-exercises-router` mock workflow routes on the request text (a
  `contains: "urgent"` branch ahead of the default), so an exercise changes
  the branch by changing its trigger input alone.
- `escalate_handler` / `standard_handler` -- the two arms; each reports which
  one ran.

**What each exercise demonstrates**:

| Exercise | Declares | Demonstrates |
| -------- | -------- | ------------ |
| `urgent-request` | `branch: route=escalate` | An urgent request reaches `escalate_handler`; the run fails the exercise if it takes the other arm. |
| `routine-request` | `branch: route=standard` | The default request reaches `standard_handler`. |
| `origin-stays-local` | `mode: snapshot-only`, no branch | A mode asserted through checks alone: the run completes, the snapshot's files are present and its `origin` is still the local bare repository. |
| `prepared-git-identity` | `prepare` (`git_identity`) | State a recipe cannot describe, declared in the exercise and applied in the scratch repository before the run ([exercises.md](exercises.md#the-preparation-hook)): the scratch repository commits as one identity, and a `command` check reads it back from the `feature` branch. |

All four run on a snapshot *recipe* (a deterministic list of commits the
engine materializes into a git repository with a local bare origin), on the
mock binding, with `gh` stubbed -- no network, no LLM.

**Run them**:

```bash
artalized-engine exercise list packs/reference/pipelines/example-exercises.yaml
artalized-engine exercise run  packs/reference/pipelines/example-exercises.yaml --all --binding-profile mock
demo/scripts/run_exercises.sh   # this pipeline and the improver demo target
```

[demo/scripts/run_exercises.sh](../demo/scripts/run_exercises.sh) runs every
exercise of the reference pipeline and of
[demo/pipelines/improver-target-example.yaml](../demo/pipelines/improver-target-example.yaml)
(whose single `completes` exercise is also what the
[pipeline improver](#pipeline-improver) measures), printing for each exercise
the nodes that ran and were skipped and exiting non-zero if any fails.

**Why there is no UI or fake-service surface**: exercises are an engine and
CLI construct. The server API and the client do not surface them in this
requirement, so there is no the client repository's `lib/src/demo/` fake service to add, and no new
`NodeType` (so `doc/nodes/` is unchanged).

---

## example-schedule

**Purpose**: Isolates the pipeline-level `schedule:` block. The server registers the cron
expression a pipeline declares in its own YAML whenever it registers the pipeline -- through a
pack install (this pack is one), a referenced-pack registration or a direct `register_pipeline`
-- and again after every restart, so the pipeline fires without a client triggering it. The
YAML is the only source of the schedule: retiring or re-registering the pipeline drops or
replaces it, a `schedule` field on the `register_pipeline` message is not read, and a cron
expression that is not valid 5-field syntax refuses the pipeline at startup. The reference is
[pipeline-schedule.md](pipeline-schedule.md).

**File**: [packs/reference/pipelines/example-schedule.yaml](../packs/reference/pipelines/example-schedule.yaml)

**Topology**:

```text
[begin:start] --> [tick (script)]
```

**Nodes**:

- `begin` (`start`, `max_concurrent_runs: 1`, `on_cap_reached: drop`) -- a tick that finds a run
  active is dropped rather than queued behind it.
- `tick` (`script`) -- prints a line naming the schedule as the trigger.

**What to look for**:

- The pipeline carries the `artalized/reference` pack badge. Start the demo server and the
  pipeline is registered with its hourly schedule already armed: no client call set it.
- Change the pipeline's `cron` to `"* * * * *"` and re-install the pack (or restart the
  server); the next minute a run appears in the run history with the trigger source `scheduler`.
- Trigger it by hand (`artalized run example-schedule`) for a run that does not wait for the
  clock. A scheduled run supplies no inputs, as this one declares none.
- Set `cron: "every hour"` and the pipeline is refused at startup with a message naming
  `schedule` and `cron`.

The offline demo app lists `example-schedule` under the reference pack badge, mirroring what
`demo/register.sh` registers. A `watch` node's `schedule` condition is a different mechanism: it
gates a mid-pipeline step and is documented in [nodes/watch.md](nodes/watch.md).

---

## Artalized Pack

The `artalized` pack at [packs/artalized/](../packs/artalized/) ships the
platform's own native pipeline content — a general-purpose conversational chat
pipeline, `chat.yaml`, the Autonomous Pipeline Monitor, `monitor.yaml`
(see [below](#autonomous-pipeline-monitor)), a pipeline-authoring assistant,
`artalized-pipeline-generator.yaml`, the Pipeline Improver, `pipeline-improver.yaml`
(see [below](#pipeline-improver)), and the Editor Fix Helper, `editor-fix-helper.yaml`
(see [below](#editor-fix-helper)). Their agent nodes resolve to node bundles inside the
pack, so they run in any workspace that installs it with no other framework
deployed.

`chat.yaml` is distinct from every interactive-agent example above:
`example-interactive-agent` (Reference Pack) and `agent-dialogue` are scripted
mechanism demos that stay on `binding_profile: mock` and exchange a fixed, scripted
number of `human_input` turns. `chat.yaml` declares no `binding_profile:` override,
so triggering it out of the box resolves to the `default` profile — a real,
open-ended, multi-turn dialogue with an LLM-backed agent on any topic, ending only
when the human signals they are done (e.g. "bye", "done").

The agent wraps no specific framework's skill (contrast the `git-ops` pack
below, whose agent nodes carry Git workflow briefs), so it ships in its own native
`artalized` pack (`pack: artalized/artalized`) rather than a vendor-specific one.

### artalized-pipeline-generator

Designs one Artalized pipeline with a developer through three explicit gates —
Discover, Propose, Generate — and writes the resulting YAML to a destination the
developer chooses. Each gate is a binary checkpoint: Discover holds until the
picture is clear, Propose halts rather than substituting a node the deployment
does not have, and Generate holds until the developer has both approved the
proposal and named a destination. It writes a complete file or nothing. Before
proposing it reads [doc/pipeline-authoring.md](pipeline-authoring.md) and states each
agent-invoking node's session mode and model tier with the criterion it rests on.

**Topology**: `begin -> generate` (a `start` node and one interactive `agent`
node).

**Where it lives, and why here.** *This* repository authors the workflow, under
`packs/artalized/sources/pipeline.generator.workflow.md`. It is a self-contained node bundle
(`nodes/artalized-pipeline-generator/{context.md,contract.json}`, binding
resolving `artalized:artalized-pipeline-generator`), the same shape `chat` uses,
which is what makes it work with no framework deployment at all.

**Projected, not hand-copied.** The agent's brief is authored once, as the extended
workflow above; `context.md` is projected from it by `tools/project_node_bundle.py`,
not maintained as a second copy. Regenerate it with:

```bash
tools/project_node_bundle.py \
    --workflow packs/artalized/sources/pipeline.generator.workflow.md \
    --pipeline packs/artalized/pipelines/artalized-pipeline-generator.yaml \
    --node generate \
    --out packs/artalized/nodes/artalized-pipeline-generator/context.md
```

`pipeline/tests/test_node_bundle_projection.py` fails the suite when the committed
bundle diverges from a fresh projection of the source, so an edit to the workflow
document that is not carried into the bundle is caught automatically rather than
reaching review. One thing the projection does not cover: `contract.json` is still
hand-authored, because a workflow document declares no machine-readable interface to
project one from.

The first relocation predates the projection tool and got this wrong in the way
that motivated building it. The hand-copied brief silently dropped three of the
source's seven `NEVER` directives — validate the generated YAML against the
pipeline schema before writing, refuse to overwrite a destination without consent,
never auto-arm (`auto_start: false` unless asked) — along with the
Definition-of-Done checks and four of the eight Discover dimensions. It was not a
size trade-off: the hand-copied `context.md` was *longer* than its source, because
the fixed MCP segments grew while the authored logic was compressed. The projection
tool and its drift check are what closes that gap: the source is the only authored
copy, and a hand-edit of `context.md` now fails the suite instead of silently
diverging again.

**What to look for**: trigger `artalized-pipeline-generator` and confirm it
refuses to move past a gate until that gate's condition is met, and that it asks
for a destination rather than assuming one.

### artalized-pipeline-optimizer

Analyzes a single existing pipeline YAML across four lenses -- model sizing,
context-mode appropriateness, DAG structure, and `additional_context` prompt
quality -- and writes an optimized YAML plus a per-change, per-class rationale
document alongside the source. Unlike the Generator, it is non-interactive:
one invocation, one input path, one report, with no gated conversation.

**Topology**: `begin -> check_efficiency -> optimize` (a `start` node, a `script`
node that runs `artalized-engine check-efficiency "$PIPELINE_PATH" --format json`, and one
non-interactive `agent` node that receives the findings as additional context and takes them as
given). The path of the pipeline to analyze is the declared external text input `pipeline_path`;
both `check_efficiency` and `optimize` read it as `${pipeline.pipeline_path}`, because a `start`
node produces no output and a trigger carries a value only through `inputs:`. A trigger that
omits it resolves to an empty path, which the check refuses. The `optimize` node declares
`tools: [Read, Write, Bash]`: its deliverable is two files written beside the source, and a
non-interactive agent node can write nothing it has not been pre-allowed to.

`check_efficiency` prints its findings with `--format json-line`, the whole list on one line: the
node's `outputs.output: stdout` channel keeps only the last non-empty stdout line, so the indented
`--format json` form would reach `optimize` as its closing bracket. The agent reads the pipeline
authoring handbook from a copy the pack ships at `packs/artalized/docs/pipeline-authoring.md`
(generated from `doc/pipeline-authoring.md` by `tools/project_pack_handbook.py`, with a drift check
in `pipeline/tests/test_pack_handbook_projection.py`), because the agent runs in the user's
workspace and cannot read this repository's `doc/`. The `optimize` node's bundle comes from the
`artalized` pack, which the engine resolves from the platform and does not copy into the workspace,
so the engine grants that node read access to the pack's directory alone: read-only, the node's own
pack and no other, with the absolute path exported as `ARTALIZED_PACK_ROOT` and named in the
optimizer's instructions. A node whose bundle lives in the workspace gets no such grant. See the
handbook's
[Where the handbook reaches an agent](pipeline-authoring.md#where-the-handbook-reaches-an-agent) and
[the agent node's gotchas](nodes/agent.md#gotchas--common-misreads).
When a pipeline is analyzed from inside the workspace, keep its `contracts/<name>.json` beside it
(`<dir>/pipelines/<name>.yaml` and `<dir>/contracts/<name>.json`) so the check can read the
contract and report the no-outputs finding.

**Where it lives, and why here.** Same placement reasoning as
`artalized-pipeline-generator` above: the workflow it wraps is authored by
*this* repository, under
`packs/artalized/sources/pipeline.optimizer.workflow.md`, so it ships as a self-contained node bundle
(`nodes/artalized-pipeline-optimizer/{context.md,contract.json}`, binding
resolving `artalized:artalized-pipeline-optimizer`) rather than a
wrapper pipeline.

**Projected, not hand-copied.** Same projection convention as the Generator:
regenerate `context.md` with:

```bash
tools/project_node_bundle.py \
    --workflow packs/artalized/sources/pipeline.optimizer.workflow.md \
    --pipeline packs/artalized/pipelines/artalized-pipeline-optimizer.yaml \
    --node optimize \
    --out packs/artalized/nodes/artalized-pipeline-optimizer/context.md
```

`pipeline/tests/test_node_bundle_projection.py` carries an unconditional drift
check for this bundle alongside the Generator's, so an edit to the workflow
document that is not carried into the bundle is caught automatically.

**What to look for**: trigger `artalized-pipeline-optimizer` with `pipeline_path` set to
an existing pipeline YAML and confirm the source file is byte-identical
afterward, that an `<name>.optimized.yaml` and
`<name>.optimization-rationale.md` land alongside it, and that every entry in
the rationale document names a change class (`textual` or
`cost/semantics-affecting`) and a cited reason.

---

The `artalized` pack is part of the canonical demo workflow: `demo/setup.sh`
declares it alongside the other packs, and `demo/register.sh` names the pack so
the server registers `chat.yaml`, `artalized-pipeline-generator.yaml`, and
`artalized-pipeline-optimizer.yaml`. It
is first-party, so it resolves from the platform and is never installed. To use
it in another workspace, declare it:

```bash
# from the repo root, against an existing workspace
echo '{"packs": ["artalized"]}' \
    > /tmp/artalized-demo/.artalized/dependencies.json
```

**Topology**:

```text
[begin:start] --> [chat (agent, interactive: true)]
```

**Nodes**:

- `begin` (`start`) — manual trigger entry point. The pipeline declares no
  trigger-time `inputs:`, so it starts immediately from both CLI and UI with zero
  setup.
- `chat` (`agent`, `interactive: true`) — the open-ended conversation. Its `chat`
  contract resolves, under the real `default` profile, to the co-located node
  bundle [packs/artalized/nodes/chat/](../packs/artalized/nodes/chat/)
  (`contract.json` + `context.md`), whose instructions tell the agent to converse
  freely via repeated `human_input` calls with no hardcoded turn limit, ending with
  a closing message once the human signals they are finished. The contract declares
  no typed output — the conversation itself is the node's product.

The `default` binding
([packs/artalized/bindings/chat.default.binding.yaml](../packs/artalized/bindings/chat.default.binding.yaml))
sets `streaming: true`, so the agent's output surfaces in the run monitor live as it
is produced — the same streaming path the `example-agent-streaming` reference pipeline
demonstrates. Without it the chat panel stays blank while the agent composes its next
turn, which reads as a hang. The binding also sets `thinking_budget_tokens`, enabling
extended thinking so the agent's reasoning streams alongside its replies; the monitor's
thread view renders that reasoning as a distinct, subdued "Thinking" segment, separate
from the agent's answer text and from the HITL conversation bubbles.

**What to look for**:

- Trigger the pipeline (`artalized run chat`, per the CLI-invocation
  convention above, or from the UI launcher) with no parameters — it starts
  immediately.
- Against the real `default` binding, the `chat` node drives an actual LLM
  conversation rather than a scripted mock: reply in the monitor's inline input box
  and the agent's next message reflects the actual conversation, not a fixed
  script.
- Because the binding sets `streaming: true`, the monitor's chat panel shows the
  agent's activity live while it composes each turn — incremental output rather than
  a blank pane until the reply is complete.
- With extended thinking enabled, the agent's reasoning appears live as a distinct,
  italicized "Thinking" segment while it composes a turn — separate from its answer
  text, mirroring what the Claude Code terminal shows.
- Each `human_input` turn renders exactly once — a single coherent Agent/You bubble
  exchange, with no duplicate raw tool-call JSON dump alongside it.
- The dialogue continues for as many `human_input` round-trips as you want; ending
  it (e.g. replying "bye") produces a closing message and the run completes, with
  no fixed turn count anywhere in the pipeline or binding.
- A `mock` binding profile ([packs/artalized/bindings/chat.mock.binding.yaml](../packs/artalized/bindings/chat.mock.binding.yaml))
  and scripted [mock-workflows/chat.yaml](../packs/artalized/mock-workflows/chat.yaml)
  exist solely so the automated e2e scenario at
  [packs/artalized/tests/chat.yaml](../packs/artalized/tests/chat.yaml) can
  exercise the multi-turn pause/resume mechanics deterministically in CI; it is
  never selected by default.

### Autonomous Pipeline Monitor

`monitor.yaml` ([packs/artalized/pipelines/monitor.yaml](../packs/artalized/pipelines/monitor.yaml),
`pipeline.id: autonomous-pipeline-monitor`) is a first-class pipeline, registered
with the server like any other, that observes a live TARGET pipeline run
concurrently: trigger it alongside the target run, passing the target's
`runs.id` as the `target_run_id` input. Its `observe` node reads the target
run's completed node outputs from the SQLite state store via the MCP server as
they arrive (`list_target_run_node_outputs` — never polling the target
pipeline's own process or API), reasons freely about problems with no
predefined trigger list, and for anything worth acting on calls
`propose_or_apply_node_amendment`. That tool itself routes by the target
pipeline's own `confidence_threshold` field: below it, the proposal is queued
in `monitor_amendments` for human review (supervised mode) and nothing is
applied; at or above it, the patch is applied immediately — to a not-yet-started
node's queued `pending_node_patches` row, or via REQ-PIPELINE-073's
pause/patch/resume mechanism for a currently-running node (autonomous mode). A
patch may change only a node's `model` and/or `additional_context` — DAG
structure is never in scope, regardless of confidence.

**Topology**:

```text
[begin:start] --> [observe (agent)]
```

**Nodes**:

- `begin` (`start`) — manual trigger entry point.
- `observe` (`agent`) — the monitor's own reasoning loop. Its `monitor-observe`
  contract resolves to the co-located node bundle
  [packs/artalized/nodes/monitor-observe/](../packs/artalized/nodes/monitor-observe/)
  (`contract.json` + `context.md`), whose instructions describe the observe →
  reason → (propose or apply) loop and what counts as a problem worth acting
  on. Like `chat.yaml`, it declares no binding profile, so a plain run observes
  with a real agent; pass `--binding-profile mock` to try it with no live LLM —
  see the caveat below on what the mock path can and cannot demonstrate.

**What to look for**:

- The pack-level e2e scenario
  ([packs/artalized/tests/monitor.yaml](../packs/artalized/tests/monitor.yaml))
  triggers the pipeline with no `target_run_id` and asserts the `observe` node
  completes reporting nothing to observe — it proves the pipeline's own
  wiring (registration, contract, mock binding) end to end, not cross-run
  monitoring: the mock-scenario format has no mechanism to trigger a second
  pipeline and thread its `run_id` into this one's input.
- [demo/scripts/monitor-demo.py](../demo/scripts/monitor-demo.py) is where the
  real cross-run mechanism is demonstrated: it triggers
  [demo/pipelines/monitor-target-example.yaml](../demo/pipelines/monitor-target-example.yaml)
  (a small two-node target pipeline declaring `confidence_threshold: "0.5"`) as
  a live target run, then drives `list_target_run_node_outputs` and
  `propose_or_apply_node_amendment` directly — the same tool calls the
  `observe` node's real agent would make — against that genuine run. It shows
  a low-confidence proposal being queued into `monitor_amendments` (AC-004),
  and a high-confidence proposal racing the target's own execution and landing
  in `pending_node_patches` (AC-005), printing the actual database rows each
  time. Run it against a launched demo server:
  `python demo/scripts/monitor-demo.py --no-auth`.
- Why a direct-tool-call script rather than triggering `autonomous-pipeline-monitor`
  itself for the cross-run demo: the mock profile runs a scripted scenario with no
  live LLM, and the mock-agent template substitution has no way to inject a
  dynamically-triggered target's real `run_id` into a tool call's arguments (see
  [mock-workflows/monitor-observe.yaml](../packs/artalized/mock-workflows/monitor-observe.yaml)'s
  own description). A run on the default profile does not have this limitation —
  the agent reads `target_run_id` via `read_input` like any other declared input.

### Pipeline improver

`pipeline-improver.yaml`
([packs/artalized/pipelines/pipeline-improver.yaml](../packs/artalized/pipelines/pipeline-improver.yaml),
`pipeline.id: pipeline-improver`) iteratively runs, measures, and improves
another pipeline already registered in the caller's own workspace. Given a
`target_pipeline` whose sibling `<pipeline>.exercises.json` declares its named
exercises (workspace snapshot + pass/fail checks, see [doc/pipeline-improver.md](pipeline-improver.md) for the full
contract), it proposes exactly one change at a time — a named-check fix, or a
cost/determinism/rulebook/offload improvement — measures it across N fresh, isolated
workspace copies per exercise, and keeps the change only when every run still
passes its exercise checks and the median metric improves. It stops on an iteration cap, a
token budget, or two consecutive non-kept hypotheses, whichever comes first,
and closes with a human review gate: approving applies the cumulative diff to
the live target, rejecting re-renders the report for another look and leaves
the target untouched either way. A findings file next to a bare target
(`<target>.findings.yaml`) records every hypothesis tried, keyed by the
target's content hash, so a later session on an unchanged target reuses the
cached baseline and never re-attempts an already-reverted change.

A pack-qualified `target_pipeline` (`<pack>:<id>`, for example `reference:example-exercises`)
is measured under the pack's identity, outside the installed copy. Its findings go under
`.artalized/improver/findings/<pack>/`, and approved changes are applied only through the target's
`provenance:` block, otherwise recorded as not applied. Run
`python demo/scripts/pipeline_improver_demo.py --no-auth --approve --target reference:example-exercises`
to see it; the contract is in
[pipeline-improver.md](pipeline-improver.md#pack-registered-targets).

The mock propose workflow
([packs/artalized/mock-workflows/improver-propose.yaml](../packs/artalized/mock-workflows/improver-propose.yaml))
has an `offload` branch: when the usage analysis carries a non-empty administration list it
proposes adding a `prepare_target` script node before the target agent, instead of the default
`label` rulebook edit. `demo/pipelines/improver-target-example.yaml` is script-only, so it has no
agent administration and the offload branch does not fire there.

**Topology**:

```text
[begin:start] --> [validate] --> [baseline] --> [context] --> [propose (agent)]
    --> [apply_proposal] --> [measure] --> [evaluate_prepare] --> [evaluate (agent, fresh)]
    --> [decide] --(retry, while continuing)--> [context]
    --> [report] --> [gate (review)] --> [apply]
```

**Nodes** (every `script` node calls one driver,
[improver_pipeline.py](../packs/artalized/nodes/pipeline-improver/scripts/improver_pipeline.py),
with a `step:` input naming the subcommand):

- `begin` (`start`) — manual trigger entry point.
- `validate` — refuses to start on any unresolvable input (unregistered
  target, a target declaring no exercises, an interactive target whose
  exercises lack `intent`, an out-of-range `iteration_cap`, an invalid
  `measure_non_mock_exercises`) and stages the session's scratch pipeline copy.
  On a mock-declared target it skips exercises that declare another profile
  unless the operator sets `measure_non_mock_exercises` to `"true"`. Every
  measured run's fixture repo is prepared through the engine's
  `exercise run --prepare` route: a built-in step turns commit signing off in
  it, then the operator's `fixture_preparation` command runs when one is given.
- `baseline` — measures (or reuses a cached) baseline for the target as it
  stands today.
- `context` — derives the next `propose` call's mode (`fix` when the last
  measurement failed a named check, else `improve`) and history
  (reverted/kept hypothesis summaries) from the running session.
- `propose` (`agent`, `improver-propose` contract) — proposes exactly one
  change: a structured `edit` plus a category and rationale.
- `apply_proposal` — applies the proposed edit to the scratch pipeline and
  computes the unified diff against the live target. The diff is written to
  `proposal.diff` in the session directory and only its path leaves the node
  (`diff_path`), because a script-node input above 16 KiB gets no environment
  variable and a diff against a generated pipeline is larger than that.
- `measure` — measures the proposed change: the whole scratch pipeline, or,
  when `propose` names specific `target_nodes`, a generated harness that
  replays every other node's recorded output and re-executes only the
  touched ones.
- `evaluate_prepare` — deterministic bundle of the baseline behavior
  inventory, the variant's run trace and the per-output overlap, plus a
  precheck of which confirmed effects are missing.
- `evaluate` (`agent`, `improver-evaluate` contract, `context: fresh`) —
  the blind judge: it sees the evidence bundle but never the proposal, and
  records a high-level verdict and a per-effect present/missing/changed/extra
  verdict. It demonstrates a quality gate that cannot be argued with a cost
  win: a variant judged degraded is reverted even when cheaper or faster.
- `decide` — keeps or reverts based on the exercise checks, the targeted
  median metric (tokens for `cost`, wall-clock for `speed`) and the
  `regression_tolerance` input (default `0.10`) guarding the other metric; advances the iteration/budget counters and
  decides whether the session continues (`retry:`, up to 49 further
  attempts, re-entering at `context`).
- `report` — renders the closing Markdown (stop reason, hypothesis table
  with token and wall-clock medians, overlap and evaluation columns, `Session spend:` line from the attempt
  ledger, a provenance section, cumulative diff) and writes the session's findings
  record.
- `gate` (`review`) — pauses for a human approve/reject decision on the
  report, exactly like [review-gate](#review-gate)'s own `gate` node.
- `apply` — copies the scratch pipeline over the live target, and
  re-validates it, only when the session's recorded decision is `approved`.

**What to look for**:

- The pack-level e2e scenario
  ([packs/artalized/tests/pipeline-improver.yaml](../packs/artalized/tests/pipeline-improver.yaml))
  triggers with no `target_pipeline` and asserts the run reaches `failed` —
  it proves registration and the startup-refusal path, not the full loop:
  the mock-scenario format has no mechanism to answer the improver's own
  review gate mid-scenario.
- [demo/scripts/pipeline_improver_demo.py](../demo/scripts/pipeline_improver_demo.py)
  is where the full loop is demonstrated: it triggers `pipeline-improver` against
  [demo/pipelines/improver-target-example.yaml](../demo/pipelines/improver-target-example.yaml)
  (a two-node target whose `target_node` has no `label` — an obvious
  rulebook violation), waits for the review gate, prints the rendered
  report, and resolves it with `--approve` or `--reject`. Run it against a
  launched demo server:

  ```bash
  python demo/scripts/pipeline_improver_demo.py --no-auth --approve
  python demo/scripts/pipeline_improver_demo.py --no-auth --reject --feedback "not yet"
  ```

  On `--approve`, the printed diff is applied to
  `improver-target-example.yaml` on disk (`target_node` gains
  `label: "Target Node"`) and the findings file next to it records the kept
  hypothesis. On `--reject`, the script sends the rejection, waits for the
  gate to re-open with the re-rendered `Rejected: the target is unchanged.
  Approve to close the session.` report (a new turn on the same node run),
  and approves that turn to close the session -- a rejected session only
  closes on that second approval (see
  [doc/pipeline-improver.md](pipeline-improver.md)). The run completes, the
  target file is byte-identical to before the run, and the findings file
  still records the session with `review: rejected`; the script checks
  both and exits non-zero if either does not hold. Re-running the script against the same (rejected, so unchanged)
  target reuses the cached baseline rather than re-measuring it — the
  cross-session behavior AC-7 depends on.
- Why the demo target needs no seeding: it ships
  [improver-target-example.exercises.json](../demo/pipelines/improver-target-example.exercises.json),
  whose snapshot is a *recipe* (a deterministic list of commits), so the
  engine materializes a fresh git sandbox with a local bare origin for every
  measured run instead of the script building one at a machine-specific path.

The closing report also carries an "Offered vs used context" section: per agent node, the offered
totals, the remove list (tools offered but never called) and the administration list (git, gh,
progress and similar bookkeeping calls). On the mock binding the offered context is recorded as
unreported (null), so the remove list reads "unknown (backend reported nothing)". Reference:
[doc/pipeline-improver.md](pipeline-improver.md#offered-versus-used-context).

### Skill to pipeline

`skill-to-pipeline.yaml`
([packs/artalized/pipelines/skill-to-pipeline.yaml](../packs/artalized/pipelines/skill-to-pipeline.yaml),
`pipeline.id: skill-to-pipeline`) turns a Claude Code skill into a pipeline vetted against the skill's
own measured baseline, so the claim that the pipeline is worth its cost rests on measured runs rather
than an estimate. It accepts any skill, not only one from a particular framework. The demo wrapper
[demo/pipelines/skill-to-pipeline-example.yaml](../demo/pipelines/skill-to-pipeline-example.yaml) calls it
on the mock binding with a small demo skill; trigger it with
[demo/scripts/skill_to_pipeline_demo.py](../demo/scripts/skill_to_pipeline_demo.py):

```bash
python demo/scripts/skill_to_pipeline_demo.py --no-auth
```

Topology and what each node demonstrates:

| Node | Type | What it demonstrates |
| --- | --- | --- |
| `validate` | script | Refuses to start, naming the input, when the skill path holds no `SKILL.md`, the exercises file is missing, one of its exercises names a node (in a check or a `branch`), an improver input is one the improver would refuse, or `token_budget` is blank with no earlier vetting to derive it from |
| `generate` | agent (interactive) | The pipeline generator's own contract, seeded with the skill path; scripted on the mock binding |
| `stage` | script | Places the exercises file beside the generated pipeline, synthesizes the one-agent baseline (same model tier, the usual tools pre-allowed, the skill's content hash in the YAML) and stages the skill |
| `improve` | pipeline | The nested pipeline improver, with the generated pipeline as `target_pipeline` and the baseline as `baseline_pipeline`; its closing review gate is the demo's interaction point |
| `report` | script | The comparison rendered once from the findings file: median tokens, wall-clock and exercise results of the vetted pipeline next to the baseline's, and what an extra cost buys or that it does not earn its cost. The figures belong to the pipeline file on disk; a side the improver did not measure is reported as not measured |

`demo/setup.sh` copies the wrapper into the workspace and `demo/register.sh` registers it. The
improver's scripts call `artalized-engine`, which the extension sandbox refuses to expose from an
editable install, so start the demo server of a source checkout with the sandbox off:

```bash
ARTALIZED_SANDBOX=disabled demo/launch.sh --no-flutter --no-auth
```

The demo script stages the skill and the exercises file into the workspace, approves the improver's
review gate and prints the report (`.artalized/pipelines/demo-skill.skill-vetting-report.md`). It
stops with the run's status as soon as the run fails. On the mock binding no tokens are reported, so
the report states that no cost comparison is made. See [pipeline-improver.md](pipeline-improver.md#skill-baselines)
for how the baseline is measured.

The offline demo client shows the same scenario without a server:

```bash
cd ../artalized-ui && flutter run -d linux -t lib/main_demo.dart
```

Its catalog lists the wrapper and `skill-to-pipeline`, and a seeded run of the wrapper waits at the
improver's review gate, two pipeline levels down (`vet`, then `improve`). The gate opens with the
improver's report, and approving it completes the run. The generator's dialogue is not shown, because
the mock binding scripts it.

### Editor fix helper

`editor-fix-helper.yaml`
([packs/artalized/pipelines/editor-fix-helper.yaml](../packs/artalized/pipelines/editor-fix-helper.yaml),
`pipeline.id: editor-fix-helper`, `user_invocable: false`) takes one error the
pipeline editor surfaced -- a save-time schema failure, a malformed JSON mapping
file, an invalid edge target, or the read-only pack guard -- plus the file it
concerns, and proposes a fix as a reviewable diff. Nothing is written until the
human approves it at a `review` gate, and a rejected or abandoned proposal
leaves the workspace byte-identical. It is the same pipeline an add-on client
drives through the public API; the full contract is in
[doc/editor-fix-helper.md](editor-fix-helper.md).

**Topology**:

```text
[begin:start] --> [stage] --> [propose (agent)] --> [render] --> [gate (review)] --> [apply]
```

**What each node demonstrates**:

- `stage` (`script`) -- read-only: refuses an unknown error class, an empty,
  absolute, `..`, pack-address or symlink-escaping target, and anything under the
  read-only pack locations (a `read_only_pack` fix may only target the editable
  copy), then records the file's sha256.
- `propose` (`agent`) -- the only LLM step, with a two-tool contract
  (`read_input`, `write_output`). On the demo's mock profile it is the scripted
  [fix-helper-propose.yaml](../packs/artalized/mock-workflows/fix-helper-propose.yaml),
  so the proposal is deterministic and needs no model.
- `render` (`script`) -- read-only: applies the edit, builds the unified `diff` and
  the `write_diff`, and emits one JSON `proposal`. When the gate is rejected with
  `{"edited_content": ...}` it adopts that text verbatim, so an edit loops back to a
  re-opened gate instead of ending the run.
- `gate` (`review`) -- the human decision. Approve continues; the client implements
  reject and abandon as `runs.cancel`, so `apply` never runs.
- `apply` (`script`) -- the only writing step: refuses when the target changed since
  the proposal (sha256 guard), writes atomically, and reports a re-validation of
  pipeline YAML. The editor's own re-check is authoritative.

**The four entry points in the editor** (each shows an **Ask AI helper** action
only when the pipeline is registered and the setting is on; opening the editor,
saving and reviewing never start it by themselves):

| Error class | Where it is offered | Re-check after an approved fix |
| --- | --- | --- |
| Schema validation | The save-error banner after a refused save | `pipeline.validate` |
| Malformed mapping file | The finding tile of a fatal review finding naming a `mapping.json` | The review re-run |
| Invalid edge target | The finding tile of a fatal `broken-reference` finding | The review re-run |
| Read-only pack | The read-only banner and the first-party refusal banner | The workspace copy is open and editable |

For the read-only pack guard the REQ-UI-079 one-click copy runs first (behind the
same overwrite confirmation), writing the pack's own bytes to
`.artalized/pipelines/<name>`; the helper then targets that copy and the pack file
is never a write target.

**The panel**: it shows the error, the file, the field and the proposed diff, with
three decisions. **Approve** applies it and the editor re-checks, reporting
**Resolved** only when the original check now passes -- a fix that applies but
leaves the error says "still reported". **Edit** opens the proposed file text, shows
a live diff of your changes against the proposal, and **Submit edit** sends it
through the gate; the re-opened proposal carries your text. **Reject**, or closing
the panel mid-proposal, cancels the run and writes nothing.

**In the run monitor**: the helper is not user-invocable, so its monitor offers no
Run/Restart and F5 does not open the launcher. A launcher run would carry none of
the error, file or document the editor supplies and would fail in `stage`. An info
icon takes the control's place, and its tooltip says the helper starts from
**Ask AI helper** on the editor's error banner. The server also refuses a trigger
that omits `error_class` or `target_path` before a run is created. In the offline
build, use the pipelines overview's toggle that shows pipelines that cannot be
triggered manually, then open the Editor Fix Helper's last run (a rejected proposal,
`cancelled`) from its last-run cell to see this.

**Optional and disabled**: Settings has an **AI fix helper** switch (default on).
Switched off, or on a server that does not register the pipeline, no affordance
renders anywhere and every editor flow is unchanged.

**Which entrypoint shows what**: the editor only opens pipelines the server has
registered, and the broken targets are deliberately unregistered (see below), so
each part of the flow has one place to watch it:

| Entrypoint | What it shows | Profile |
| --- | --- | --- |
| Offline build, `lib/main_demo.dart` | The in-editor flow for all four classes, from each banner to the outcome | Canned fake, no server |
| `demo/scripts/editor_fix_helper_demo.py` against the demo server | The real pipeline for all four classes over the public API: diff, gate, apply, re-check | `mock` |
| Real app, `lib/main.dart`, against the demo server | Only the read-only guard, on a registered pack pipeline such as `example-fan-out-static`. The broken targets never appear in its pipeline list | Default (a live model) |

The real app triggers the helper without a binding profile, so its `propose` step
runs a live agent and spends tokens. Use the offline build for the in-editor walk-through
and the script for the real pipeline, and keep the real app for the read-only guard.

**Offline demo build** (`flutter run -d linux -t lib/main_demo.dart`): the Demo
Project's editor can raise each class. Open `fix-helper-schema-example.yaml` and
press **Save** for the schema banner; open `fix-helper-edge-example.yaml` for the
two fatal findings (the unknown-node reference and the malformed mapping file);
open `fix-helper-nonclearing-example.yaml` and **Save**, then approve, to see
"still reported"; open the reference pack pipeline `example-fan-out-static.yaml`
for the read-only guard. The offline helper answers with the same canned fixes
as the mock workflow and writes into the demo editor's own files, so the re-check
shows the real outcome.

**Against a launched demo server**:
[demo/scripts/editor_fix_helper_demo.py](../demo/scripts/editor_fix_helper_demo.py)
plays an add-on client: it seeds the broken file for the chosen class, triggers
`artalized:pipelines/editor-fix-helper.yaml`, prints the proposal's diff from the
gate, resolves it, and re-runs the originating check over the server.

```bash
python demo/scripts/editor_fix_helper_demo.py --no-auth --class schema --approve
python demo/scripts/editor_fix_helper_demo.py --no-auth --class edge --approve
python demo/scripts/editor_fix_helper_demo.py --no-auth --class mapping --edit fixed.json
python demo/scripts/editor_fix_helper_demo.py --no-auth --class read-only --reject
python demo/scripts/editor_fix_helper_demo.py --no-auth --class schema --non-clearing --approve
```

`--approve` prints `Outcome: resolved` (or `not resolved: still reported: ...` with
`--non-clearing`, whose approved fix applies but leaves the error). `--edit FILE`
submits FILE's text through the gate, prints the re-opened proposal and approves it.
`--reject` cancels the run and checks the target is byte-identical, exiting non-zero
otherwise.

- Why the demo targets are not registered: `fix-helper-schema-example.yaml`
  (a null `tools` value where the schema needs an array),
  `fix-helper-edge-example.yaml` (a reference to a node `ghost` that does not exist)
  and `fix-helper-nonclearing-example.yaml` are broken on purpose, so the server
  would refuse to register them. `demo/setup.sh` copies them into
  `.artalized/pipelines/`, `demo/register.sh` deliberately lists none of them, and
  the script re-seeds the file it needs on every run. The mapping case seeds
  `.artalized/pipelines/demo.mapping.json` with a trailing comma and removes it
  afterward: the helper cannot repair `.artalized/llm_model_mapping.json` itself,
  because the engine refuses to start any run while that file is malformed.
- Why `propose` matches the schema target by file name: the real server's schema
  message ("None is not of type 'array'") is the same for every array field, so the
  mock workflow keys its fix for `fix-helper-schema-example.yaml` on the file name.

---

## HITL agent workflow template

**Location**: [packs/\_templates/hitl-agent.workflow.md](../packs/_templates/hitl-agent.workflow.md)

**Purpose**: every human-in-the-loop agent reads its context from the Artalized MCP,
drafts, runs a dialogue with the human, and commits — the same shape each time. The
template is the one place that shape is written down, so each pack author does not
reinvent the MCP wiring and the agent-side contract does not drift from one node to
the next.

The file is copy-paste scaffolding: copy it to
`packs/<pack>/nodes/<node>/context.md` and fill in only the middle section. There
is no scaffolding command, no build step and no expansion pass — the file reaches the
agent as written.

**Three sections, always in this order**, each opened and closed by an HTML-comment
marker so it is unambiguous which regions are yours:

1. `<!-- BEGIN FIXED: MCP INPUT SEGMENT -->` — every read the agent performs, named
   as a concrete call: node-run identity (ambient, derived by the MCP server from
   `ARTALIZED_RUN_ID` / `ARTALIZED_NODE_ID`, never passed as an argument), one
   `read_input` per key in the node's map-form `input:` block along with the full
   reference dialect and the literal-fallthrough caveat, the split between what the
   engine inlines into the prompt (this file from the node bundle, plus the pipeline's
   `context:`, the node's `prompt:` and `additional_context:`, and the interactive
   directive) and what it does not (`contract.json`, which the engine consumes on its
   own side for output validation and no MCP call returns), and the single HITL
   conversation that arrives as `human_input`'s return value. Which keys to read
   comes from a static I/O manifest the engine generates from the node's `input:`
   block and injects into the prompt at build time (REQ-PIPELINE-064) — not from
   this file itself.
2. `<!-- BEGIN AUTHOR-SUPPLIED: AGENT LOGIC -->` — the only freeform region. The
   author writes the node's role, its reasoning over the inputs, its drafting and
   revision strategy, and its quality bar. It names no MCP call and no dialogue
   control flow, and it restates no input or output key name either; those all live
   elsewhere — the fixed segments own the control flow, and the injected I/O manifest
   owns the key list (each output marked required or optional, with its type), so the
   contract's keys reach the agent without the author writing them down a second time.
3. `<!-- BEGIN FIXED: MCP OUTPUT SEGMENT -->` — the dialogue loop: publish with
   `write_draft`, open the turn with `human_input`, iterate until the human's
   finalizing accept resolves it, then commit with `write_output` for every key the
   injected I/O manifest marks required. The draft is a review artifact the UI reads
   back, never promoted into the node's output, so a node with declared outputs
   writes each key explicitly even when the value repeats the last published draft.
   The commit step is equally explicit about the two ways an unwritten key
   behaves — a required one fails validation at node exit, an optional one fails
   nothing and quietly carries no value downstream — and about the implicit `output`
   channel still resolving to the invocation's raw trailing text, which is not a
   substitute for a declared output.

**Adopted by**: [packs/artalized/nodes/chat/context.md](../packs/artalized/nodes/chat/context.md),
the `chat` pipeline's agent node described above. It reproduces both fixed segments
byte for byte and writes only the Agent Logic section — `pipeline/tests/test_hitl_agent_template.py`
asserts exactly that, so a change to the template that a node fails to pick up is a
test failure rather than a silent divergence. Because the `chat` contract declares no
output, the injected I/O manifest names none either, so the node takes the template's
one carve-out and publishes no draft, and the commit step writes nothing: its product
is the conversation itself.

`packs/_templates/` is authoring material, not a pack. It carries no
`manifest.json`, and pack discovery skips underscore-prefixed directories, so it
is never resolvable as a pack and `install-packs` never touches it.

### Worked example: authoring a node from the template

The `chat` adopter above declares no output, which hides the part of the template
that matters most to an author. This walkthrough builds a node that does declare
one. It is illustrative — `mypack` and `release-notes` are not shipped in this
repository — and describes exactly what an author writes, what they do not, and
what the running agent then does with it.

The node drafts release notes from a changelog, refines them with a human, and
hands the approved text downstream. Authoring it means writing **two files**.

**1. The contract** — `packs/mypack/nodes/release-notes/contract.json`. This is
what the engine validates the node's outputs against at exit. It never reaches the
agent.

```json
{
  "name": "release-notes",
  "input": "changelog_and_audience",
  "description": "Drafts release notes from a changelog and refines them with a human.",
  "tools": ["human_input"],
  "output": {
    "notes_markdown": {
      "type": "string",
      "description": "The release notes the human approved, as markdown."
    }
  }
}
```

**2. The node context** — `packs/mypack/nodes/release-notes/context.md`. Copy
the template, delete its preamble, replace `<Node>` in the title, and write only
the `AUTHOR-SUPPLIED: AGENT LOGIC` region:

```markdown
- **Role and reasoning over the inputs** — You draft release notes. `changelog`
  carries the raw commit log; `audience` says whether to write for end users or
  for developers, and defaults to end users when absent. An empty `changelog` is
  unusable: report that and stop rather than inventing entries.
- **Drafting strategy** — Markdown, grouped under Added / Fixed / Changed, one
  line per user-visible effect. Publish it as a `variables` draft under the key
  `notes_markdown`.
- **Revision strategy** — A wording correction rewrites that line alone. "Wrong
  audience" or "too long" is a change of direction: redraft wholesale. Grouping
  the human has already settled carries forward untouched.
- **Quality bar and constraints** — No commit hashes, no internal ticket
  identifiers, and nothing the human has not seen in a draft.
```

Both fixed segments are pasted unchanged. Note what the author did **not** write:
no `read_input`, no `write_draft`, no `human_input`, no loop, no accept handling,
and no restatement of the `changelog` / `audience` input keys or the
`notes_markdown` output key — the engine generates and injects those from the
`input:` block above and the contract below.

**3. Instance it in a pipeline:**

```yaml
notes:
  type: agent
  interactive: true
  contract: release-notes
  input:
    changelog: "${nodes.collect_commits.output}"
    audience: "${pipeline.audience}"
```

**What the run then does**, and which segment drives each step:

1. The engine resolves each `input:` expression and persists the results under
   the parameter keys `changelog` and `audience`.
2. The engine spawns the agent, inlining `context.md` into its prompt, then injects
   the generated I/O manifest immediately after it — see below.
3. *Input segment*: the agent calls `read_input(name="changelog")` and
   `read_input(name="audience")`. It knows which keys to ask for from the injected
   manifest — no MCP call lists them, and `contract.json` itself never reaches it.
4. *Agent Logic*: it drafts the notes for the resolved audience.
5. *Output segment*: it calls
   `write_draft(type="variables", variables={"notes_markdown": "..."})`, then
   `human_input(prompt="Review these release notes")`. The node run transitions
   to `hitl_needed` and the human sees the prompt alongside the draft.
6. The human replies "too developer-oriented, rewrite for users" and accepts. That
   text returns from the blocked `human_input` call.
7. *Output segment*: the reply is not an approval, so the agent applies the
   revision strategy, calls `write_draft` again with the new markdown, and calls
   `human_input` again. The exchange repeats for as many turns as the human wants.
8. The human accepts with nothing further to change. The agent calls
   `write_output(name="notes_markdown", value="...")`, sends a short closing
   message, and stops. A downstream node can now reference
   `${nodes.notes.notes_markdown}`.

### The injected I/O manifest

Step 2 above names the part of this walkthrough that has no file on disk: the engine
builds it at prompt-build time from the `input:` block and `contract.json` shown
earlier, and appends it to the prompt right after `context.md` — it is never written
into `context.md` itself, so a third-party pack author gets it without hand-authoring
it. For the `notes` node instanced above, the manifest reads exactly:

```markdown
## I/O Manifest

Declared input and output keys for this node, generated from the pipeline
configuration and the node's contract. Key names and types only -- no resolved
values.

### Inputs

Call `read_input` once for each key below:

- `audience`
- `changelog`

### Outputs

Call `write_output` for each required key below; an optional key may be omitted:

- `notes_markdown` (required, string)
```

Two things to notice: the keys are listed alphabetically regardless of `input:`
declaration order, and no resolved value appears anywhere — the audience the
pipeline actually resolves and the changelog text itself are nowhere in this text,
only the key names and the output's declared shape. Because it is built from the
static `input:` block and contract alone, this exact text is what every run of this
pipeline configuration injects, whatever the upstream nodes happen to produce.

Setting `interpolate_inputs: true` on this node (REQ-PIPELINE-065) changes the `### Inputs`
section: instead of a `read_input` instruction, the resolved values themselves appear directly
in the manifest, and the node performs no `read_input` call for either key:

```markdown
### Inputs (interpolated)

Resolved values for the keys below are already provided -- do not call `read_input` for these
keys:

#### `audience`

internal engineering team

#### `changelog`

- fix(pipeline-065): correct handling of node input resolution edge case
...
```

Opt-in is per node, not per key (AC-002), so once `interpolate_inputs: true` is set every
declared input key moves to this section — a node cannot mix the two modes across its own keys.
See [example-interpolated-inputs.yaml](#reference-pack) above for a minimal pipeline isolating
this construct, and
the benchmark results
for the real-`claude`-CLI measurement behind the recommendation to prefer it for a bounded-size
resolved value.

Step 8 is the trap the fixed segments exist to close. The human accepted a draft
holding that exact markdown, and it still would not reach a downstream node without
the explicit `write_output` — the draft is a review artifact, and nothing promotes
it. `notes_markdown` is declared without `required: false`, so it defaults to
required and the node would fail validation at exit; had the author marked it
optional, the same omission would have failed nothing and quietly handed the
downstream node no value. Neither behavior is guessable from the drafting flow,
and neither is something this author had to know: both are stated in the commit
step they copied verbatim.

---

## git-ops Pack

The `git-ops` pack, developed and released in its own repository,
[Artalized/git-ops](https://github.com/Artalized/git-ops), ships
production-grade git automation pipelines — among them `rebase`, `optimize` and
`commit`, described here — whose agent briefs were authored from Git workflows.
Unlike the `reference` pack (single-construct examples), these pipelines are
end-to-end automation paths intended for real use against developer repositories.
They invoke no framework skill: each is the engine plus bash scripts plus a
self-contained agent brief, so they ship as a pack of their own rather than as part
of a workflow pack.

**Installed from its released origin (REQ-PACK-024).** The pack is not part of the
platform repository. Each tagged release of Artalized/git-ops publishes
`git-ops-<version>.tar.gz` and a ready-to-copy declaration block (`name`, HTTPS
`origin`, `sha256`, `publisher`, `signature`) signed with the Artalized publisher key.
`demo/setup.sh` declares that block (from `demo/released-packs.json`) alongside the
first-party noop and reference packs, writes `demo/trusted-publishers.json` into the
workspace as `.artalized/trusted-publishers.json`, and runs `install-packs`, which
fetches the artifact, checks the digest and the signature, and installs it under
`.artalized/packs-fetched/git-ops/`:

```text
Installed packs into /tmp/artalized-demo: git-ops, github-ops
  git-ops: publisher: Artalized (artalized), signature verified
  git-ops: installed at 0.1.0
```

`demo/register.sh` names the pack so the server registers every pipeline the
installed copy ships — the git workflows below and more. Nothing enumerates them: the
pack's `pipelines/` directory is the index, so a pipeline a new release gains or
drops appears or disappears in the demo with no change to `demo/register.sh`. The
release's manifest declares `supported_artalized_version: ">=0.1.0, <0.2.0"`; on a
platform outside that range the existing install gate refuses it with
`Pack 'git-ops' supports Artalized >=0.1.0, <0.2.0; running <version>`. A new
release is cut with the repository's own `release/release.py`, which also republishes
the pack's artalized-catalog entry; bumping the demo to it means replacing its block
in `demo/released-packs.json` (and in this repository's own
`.artalized/dependencies.json`).

**These pipelines run against a real binding.** Unlike the reference pack, no
pipeline in this pack declares `binding_profile: mock`, so triggering one resolves
to the `default` profile and drives an actual LLM-backed agent against the
workspace the demo project points at. They are the one part of the demo that is
not a scripted mock — treat them as real automation, not as a walkthrough to click
through idly.

For that to hold, every contract resolves to a node bundle under the pack's
`nodes/<name>/` whose `context.md` is the agent's brief, and the
pack declares `"ai_tool": "claude"` in its `manifest.json`. Most of the pack
ships no binding file at all: each contract resolves implicitly to
`git-ops:<contract>`, which is the only mapping the pack has. `commit` is the
exception, and it earns its binding — `streaming: true` is a per-pipeline runtime
setting the manifest cannot carry, and without it the long-running `agent_plan`
node buffers silently instead of surfacing its reasoning live in the run monitor.

The brief is the half that fails silently: a contract resolving to a bundle with
no `context.md` starts fine and then invokes the agent with a bare `/<name>`
slash command the pack does not ship — a green run that did nothing.

A present brief is not sufficient either, because a brief can be silent about the
one call that carries its input. The engine inlines the pipeline `context:`, the
brief, and the node's `prompt:`/`additional_context:` into the prompt and nothing
else; a resolved `input:` entry is persisted under `nodes.<id>.input.<param>` and
reaches the agent only through the MCP `read_input` tool. A brief that describes
its input in prose and never instructs `read_input` therefore produces the same
empty turn, and so does a pipeline that promises a trigger-time value it has no
`inputs:` entry to carry — only a `source: external` input is collected from the
caller, so a node wired to an empty `variables:` key resolves an empty string on
every run.
[test_demo_pack_pipelines.py](../pipeline/tests/test_demo_pack_pipelines.py) guards
all four for the first-party packs, and each released pack's own repository runs the same
startup and binding checks against its pipelines: every contract and `ai_tool` resolved, brief present, every declared input key read by the
brief (and every key the brief reads declared by the node), and no node wired to an
unsuppliable empty variable — over every pipeline every pack in `DEMO_PACKS`
registers, so a pipeline a pack gains cannot reach the demo as a permanently-failing
or silently-empty tile.
To use it in another workspace, add the release's declaration block to that
workspace's `.artalized/dependencies.json`, trust the Artalized publisher in its
`.artalized/trusted-publishers.json` (the key is in
[installation.md](installation.md#released-packs-git-ops-and-github-ops)), and run
`artalized-engine install-packs <workspace>`.

### Artalized dogfoods the git-ops pack via a workspace declaration

The Artalized repository is itself an Artalized *workspace*: it runs the git
automation as pipelines. Rather than passing `--packs` on every install, the repo
declares its pack dependency in a committed, version-controlled
[`.artalized/dependencies.json`](../.artalized/dependencies.json), and it declares
git-ops exactly as any other workspace must — by its released, signed origin:

```json
{
  "packs": [
    {
      "name": "git-ops",
      "origin": "https://github.com/Artalized/git-ops/releases/download/v0.1.0/git-ops-0.1.0.tar.gz",
      "sha256": "2019bdb7b427950e6ae105791be967d8d67deece6e579a21a69f809c24289c47",
      "publisher": "artalized",
      "signature": "kKaWSDTWAP4SlDxywJTA+cQsakUG0AH/xwfUfr8D+7sA4rUaj7Ibs6FvLlSHCXmtcRsvLNOczMtn7EQTgKdqDg=="
    }
  ]
}
```

The repository's committed [`.artalized/trusted-publishers.json`](../.artalized/trusted-publishers.json)
trusts the Artalized publisher key, so the install verifies the signature:

```bash
# from the repo root
artalized-engine install-packs .
# git-ops: publisher: Artalized (artalized), signature verified
```

These files live in the workspace-owned namespace of `.artalized/` — they are
tracked in git and never written by any deploy tool. Running `install-packs`
without `--packs` reads the declaration, resolves every first-party pack from the
platform, and installs every declared origin pack that is not yet present. The
namespaces stay cleanly separated: `dependencies.json` is committed workspace
config; `.artalized/packs-fetched/` (with its `pack-installs.json` record) is a
generated overlay, kept out of version control, that holds fetched packs only; and
`.artalized/packs/` is the workspace-owned authored namespace, tracked in git like
any other project content. Its location is configurable per workspace via
`ARTALIZED_AUTHORED_PACK_SOURCE` -- a workspace that authors its own packs
outside `.artalized/packs/` (the Artalized repository, pointing the override at
its own `packs/`, is the case that motivated the override existing at all) can
repoint the namespace at that location instead, with resolution unaffected.

A pack published outside the platform tree is declared as an object carrying
where it comes from instead — an artifact URL with its `sha256`, or a git
repository pinned to a full commit SHA:

```json
{
  "packs": [
    "reference",
    {
      "name": "branch-ops",
      "origin": "https://packs.example.com/branch-ops-1.2.0.tar.gz",
      "sha256": "9f2c8a1d..."
    }
  ]
}
```

The same `install-packs` command fetches it, verifies the digest before
unpacking, and runs it through the same manifest and platform-compatibility
gates every install applies. See
[deploying an add-on](addon-deployment.md#worked-example-publish-a-pack-declare-it-install-it)
for the full publish-declare-install path.

### rebase

**Purpose**: Automates a rebase.
Given a source branch and an optional target branch, the pipeline attempts a
clean rebase; when conflicts are detected it hands off to an AI agent that
resolves them. The result is force-pushed to the remote only after an optional
human approval gate.

**Inputs** (external, supplied at trigger time):

- `source_branch` (`text`, required) — the branch the run rebases. The pipeline
  checks it out in `check_preconditions`, so the caller no longer has to be
  standing on the branch.
- `target_branch` (`text`, optional, default empty) — the branch to rebase
  onto; empty falls back to `mainline_branch` from `.artalized/config.json`,
  then to the repository's own main branch.

These were previously collected through two mid-run interactive prompts; they
are now declared `inputs:` so they can be passed at launch (CLI/UI), fixing a
dead source-branch prompt (its value was never wired to the branch actually
rebased) and removing the dependency on the interactive gates for routine runs.

**Topology**:

```text
[begin] --> [check_preconditions] --> [create_temp_branch] --> [attempt_rebase]
    --> [route_rebase_result]
           |-- clean -------> [merge_rebase_paths]
           |-- conflicts --> [agent_rebase] --> [merge_rebase_paths]
    --> [apply_to_working]
    --> [route_push_approval]
           |-- auto ----------------> [merge_push_approval]
           |-- approval-needed --> [hitl_push_approval] --> [merge_push_approval]
    --> [push_to_remote]
```

**Nodes**:

- `begin` (`start`) — manual trigger entry point.
- `check_preconditions` (`script`) — checks out the requested `source_branch`,
  verifies a clean working tree, runs `git remote update`, resolves the target
  from the `target_branch` input or config, and confirms commits exist ahead of
  the resolved target. Consumes the pipeline's external inputs via
  `${pipeline.*}`. Exits non-zero on any failure.
- `create_temp_branch` (`script`) — creates `<source>-rebase` as a throwaway
  working branch; exits non-zero on an existing-branch collision.
- `attempt_rebase` (`script`) — runs `git rebase origin/<target>` on the temp
  branch. Emits `{"status": "clean"}` on success or `{"status": "conflicts"}`
  when conflicts are detected.
- `route_rebase_result` (`agent_router`) — branches on the `status` field: `clean`
  short-circuits to `merge_rebase_paths`; `conflicts` routes to `agent_rebase`.
- `agent_rebase` (`agent`, `skill: git-ops:rebase`) — the AI conflict
  resolution node. Invoked only on the `conflicts` path. The node bundle
  (git-ops `nodes/rebase/`) supplies the resolution context via
  `context.md`. Emits the resolved commit history.
- `merge_rebase_paths` (`merge`) — synchronization barrier that converges the
  `clean` and `agent_rebase` paths before continuing.
- `apply_to_working` (`script`) — hard-resets the source branch to the temp
  branch tip; runs only after the merge barrier clears.
- `route_push_approval` (`agent_router`) — reads `.artalized/config.json`. If
  `push_approval_required: true`, routes to `hitl_push_approval`; otherwise
  short-circuits to `merge_push_approval`.
- `hitl_push_approval` (`hitl`, `type: text`) — human gate: "Approve
  force-push to remote? (yes/no)". Only reached when approval is configured.
- `merge_push_approval` (`merge`) — converges the `auto` and `hitl_push_approval`
  paths before the push step.
- `push_to_remote` (`script`) — force-pushes the source branch to the remote.

**What to look for**:

- On a branch with no conflicts, `route_rebase_result.clean` fires and
  `agent_rebase` is skipped. The merge barrier collapses immediately.
- On a branch with conflicts, `agent_rebase` receives the conflict state and
  resolves it. Watch the node's `engine_node_executions` output for the
  resolved commit SHAs.
- Set `push_approval_required: true` in `.artalized/config.json` of the test
  workspace to observe the HITL push gate engaging before `push_to_remote`.

---

### optimize

**Purpose**: Automates tidying the commits of a branch.
Given a source branch and a mode (`default` or `2-pass`), the pipeline
reorganizes the branch's commits into semantically grouped, Conventional
Commit-compliant history. A non-bypassable two-phase tree-hash integrity check
ensures the rewrite does not alter the working tree content. Force-push remains
the user's responsibility — no `push_to_remote` node.

By default (the `worktree-isolated` strategy — see **Rewrite strategy** below)
the entire rewrite runs inside a dedicated throwaway scratch worktree
(`git worktree add`). On either strategy the caller's working tree and current
HEAD are never switched or hard-reset, branches checked out in other
worktrees are refused cleanly, and a repository with no `origin` remote is
fully supported (the target falls back to a local branch). When the caller is
standing on the branch being optimized, the final apply fast-forwards their
branch to the content-identical optimized history without touching any
working-tree file.

**Rewrite strategy**: the `strategy` setting in
the pack's `pipelines/optimize.config.json` (installed as
`.artalized/packs-fetched/git-ops/pipelines/optimize.config.json`; it is not a
trigger-time input) picks how the rewrite is built:

| `strategy` value | Rewrite mechanism |
| --- | --- |
| `worktree-isolated` (default) | checks the source branch out into a scratch worktree with `git worktree add` and rewrites it there |
| `lightweight` | rebuilds the same commits with pure git plumbing (`GIT_INDEX_FILE` + `read-tree` / `update-index` / `write-tree` / `commit-tree`) against a temporary index, materializing no working copy at all — cost is proportional to the *diff* being rewritten, not to the size of the repository's working tree |

Both strategies reuse the same two safety gates (tree-integrity, checked-out-
elsewhere) unmodified and produce an identical final tree for the same input.
An absent setting falls back to `worktree-isolated` silently; an unrecognized
value also falls back, with a warning on stderr naming the rejected value.

**Runnable demo combo**: `demo/setup.sh` seeds the demo workspace's sandbox git
repo (via `demo/scripts/seed_git_sandbox.py`) with optimizable history — the
branch **`feature/payments`** carries six messy, fixup-style commits ahead of
the target **`develop`** (a WIP start, a typo fix, a forgotten import, a tidy
fixup, etc.). Launch optimize with `source_branch = feature/payments`,
`target_branch = develop`, `mode = default`: `check_preconditions` reports six
commits ahead and the run optimizes them into two clean Conventional Commits
(`feat(payments): …` and `test(payments): …`). The sandbox has no `origin`
remote, so this also exercises the local-target-branch fallback. The other
seeded branches (`feature/login`, `hotfix/crash`, `release/1.4`) are filler with
no optimizable history and exist so the launcher branch picker has realistic
options.

**Inputs** (external, supplied at trigger time):

- `source_branch` (`branch`, required) — the branch the run optimizes. Resolved
  by ref, so the caller does not have to be standing on it and their tree is
  never switched.
- `target_branch` (`branch`, optional, default empty) — the branch to optimize
  against; empty falls back to `mainline_branch` from `.artalized/config.json`,
  then to the repository's own main branch. Uses `origin/<target>` when present, else the local
  `<target>` branch.
- `mode` (`choice`, optional, default `default`) — `default` or `2-pass`. In
  `default` mode the agent performs Phase 3 (Analyze) + Phase 4 (Plan)
  directly. In `2-pass` mode it first runs Pass 1 (Atomicity Evaluation) then
  Pass 2 (Semantic Grouping) before emitting the plan.

These were previously collected through three mid-run interactive prompts;
they are now declared `inputs:` so they can be passed at launch (CLI/UI),
which both fixes a dead source-branch prompt (its value was never wired to the
branch actually optimized) and removes the dependency on the interactive gates
for routine runs.

**Topology**:

```text
[begin] --> [check_preconditions] --> [create_side_branch] --> [capture_pre_tree]
    --> [agent_analyze_plan]
    --> [reset_to_target] --> [execute_plan] --> [validate_commits]
    --> [verify_tree_integrity]
    --> [route_approval]
           |-- auto ------------------------------> [merge_approval]
           |-- approval-needed --> [hitl_approval]
                                      |-- approved -> [merge_approval]
                                      |-- rejected -> [reject_cleanup]  (no-op, no apply)
    --> [merge_approval] --> [apply_to_working] --> [cleanup_side_branch] --> [summarize]
```

**Nodes**:

- `begin` (`start`) — manual trigger entry point.
- `check_preconditions` (`script`) — resolves the requested `source_branch` to
  a ref (without checking it out), refuses when it is checked out in another
  linked worktree, resolves the target from the `target_branch` input or config
  (origin ref preferred, local branch fallback — no `origin` required), and
  confirms commits ahead of target. Also resolves and normalizes the
  `strategy` config setting (an absent or unrecognized value falls back to
  `worktree-isolated`, warning on stderr for the latter) and pins the source
  ref's commit sha — the `lightweight` strategy's only handle on the original
  content, since it never checks the source branch out. Consumes the
  pipeline's external inputs via `${pipeline.*}` and the config setting via
  `${config.strategy}`.
- `create_side_branch` (`script`) — **worktree-isolated**: creates
  `<source>-optimize` in a dedicated scratch worktree
  (`git worktree add -b <source>-optimize <scratch> <source>`), leaving the
  caller's tree untouched; exits non-zero on an existing-branch or
  occupied-path collision. **lightweight**: a no-op — no worktree and no side
  branch are created, since the rewrite is built later as unreferenced commit
  objects via plumbing.
- `capture_pre_tree` (`script`) — **worktree-isolated**: records the scratch
  worktree's `HEAD^{tree}` (the source tip) before any reset. **lightweight**:
  there is no worktree HEAD to read, so it reads the tree straight off the
  pinned source tip commit instead. Both emit `{"pre_tree": "<sha>"}` and
  persist the value to the shared state file for the downstream integrity
  check.
- `agent_analyze_plan` (`agent`, `contract: optimize`) — the AI
  analysis and planning node. Reads the commit log ahead of the target and
  produces a grouped optimization plan as JSON. The node bundle
  (git-ops `nodes/optimize/`) supplies Core Principles and
  the Phase 3 / Phase 4 analysis context via `context.md`. Grouping commits
  into a plan is strategy-independent — this node behaves identically on
  either strategy.
- `reset_to_target` (`script`) — **worktree-isolated**: inside the scratch
  worktree, `git reset --soft <target-ref>` followed by `git reset HEAD`,
  leaving all changes unstaged for re-committing. **lightweight**: there is no
  index or working tree to reset, so instead it seeds the rewrite base — the
  commit `execute_plan`'s plumbing will build on top of — to the resolved
  target commit.
- `execute_plan` (`script`) — **worktree-isolated**: inside the scratch
  worktree, consumes the agent's plan JSON and runs `git add <files>` +
  `git commit -m <message>` for each group. **lightweight**: builds each
  group's commit through git plumbing against a temporary index
  (`GIT_INDEX_FILE` anchored in the repository's common git dir) —
  `git read-tree` seeds the index from the rewrite base, the group's changed
  paths are staged with `git update-index --add --cacheinfo <mode>,<sha>,<path>`
  (preserving executable bits and symlinks) or `--force-remove` for a
  deletion, then `git write-tree` + `git commit-tree` produce the commit.
- `validate_commits` (`script`) — enforces Conventional Commit format on every
  new commit; exits non-zero with a per-commit error report on any violation.
  **worktree-isolated** walks `<target-ref>..HEAD` inside the scratch worktree;
  **lightweight** walks `<target-ref>..<rebuilt-tip>` explicitly, since there
  is no HEAD of its own to walk from.
- `verify_tree_integrity` (`script`) — **non-bypassable** on both strategies.
  Compares the rewrite's current tree hash against the `pre_tree` value from
  `capture_pre_tree`. On mismatch: exits non-zero and reports both hashes.
  **worktree-isolated** preserves the scratch worktree + `<source>-optimize`
  for investigation; **lightweight** preserves the rebuilt commit as an
  unreferenced object, inspectable with `git show`/`git log` — there is no
  worktree or branch to preserve instead. There is no skip/optional flag on
  this node in the pipeline YAML.
- `route_approval` (`script`, `outputs: mode: stdout`) — reads
  `optimize_approval_required` from `.artalized/config.json` in code and prints
  the branch key. Routes to `hitl_approval` (`approval-needed`) when true;
  auto-advances (`auto`) otherwise. This is a deterministic config check, so it
  is a plain script node rather than an `agent_router` node — an `agent_router` node would hand
  the decision to the LLM, which may not reliably read the file and can pick
  either branch non-deterministically.
- `hitl_approval` (`script`, `interactive: true`) — "Approve applying the
  optimized history to the source branch? (yes/no)". Only reached when approval
  is configured. The gate ENFORCES the decision via `outputs: mode: stdout`:
  only the affirmative `yes` routes to the `approved` channel; every other
  answer (`no`, or any non-affirmative value) falls through to the `rejected`
  default — apply is fail-safe, applied only on an explicit `yes`.
- `merge_approval` (`merge`) — converges the `auto` path and the
  `hitl_approval.approved` channel. A rejected answer never converges here, so
  apply does not run.
- `reject_cleanup` (`script`) — reached on `hitl_approval.rejected`: discards
  the throwaway scratch worktree + side branch and ends the run as a clean
  not-applied no-op. The source branch is left untouched.
- `apply_to_working` (`script`) — moves the source branch ref to the optimized
  commit WITHOUT checking it out (`git branch -f`); when the caller is standing
  on the source branch it fast-forwards the caller's tree instead (content
  unchanged). Runs only after approval is granted (auto or explicit `yes`).
  Strategy-independent except for where the optimized commit is read from:
  the scratch worktree's branch tip on worktree-isolated, the rebuilt tip
  tracked in the shared state file on lightweight.
- `cleanup_side_branch` (`script`) — **worktree-isolated**: removes the
  scratch worktree (`git worktree remove`) and deletes `<source>-optimize`.
  **lightweight**: a no-op — there is no worktree or side branch to remove;
  the rewrite's commit objects are simply left unreferenced. Reached only
  after a successful apply. It leaves the shared state file in place so the
  terminal `summarize` node can read the run context; `summarize` deletes it.
- `summarize` (`script`) — the success-path terminal node. Synthesizes a
  human-readable result of the run on stdout (its node output, shown in the run
  monitor): source/target/mode/strategy, the history commit count before ->
  after, tree-integrity confirmation, the new commit list (sha + subject), the
  caller working-tree disposition, scratch cleanup (or, on lightweight,
  "none — lightweight rewrite materialized no worktree"), and the next-step
  `git push --force-with-lease origin <source>`. Read-only on git; consumes and
  deletes the shared state file.

**What to look for**:

- In `default` mode, `agent_analyze_plan` emits a single-pass plan. In
  `2-pass` mode, the agent performs atomicity evaluation before grouping — the
  run output shows both reasoning passes before the final plan JSON.
- After `verify_tree_integrity`, inspect the node's output: the `pre_tree`
  SHA from `capture_pre_tree` and the post-rewrite tree SHA must be identical.
  Any divergence aborts the pipeline with both hashes reported and the scratch
  worktree + side branch preserved for forensics.
- On the default `worktree-isolated` strategy, the rewrite happens in a
  scratch worktree under the repository's git common dir
  (`optimize-worktrees/<source>-optimize`); on `lightweight`, no worktree is
  ever created — `git worktree list` gains no entry, and the rewrite is
  invisible to that command for the run's whole duration. On either strategy
  the caller's own working tree stays on whatever branch it was on, and
  optimizing a branch that is checked out in a different worktree is refused
  with a clear message.
- Set `optimize_approval_required: true` in `.artalized/config.json` of the
  test workspace to engage the approval gate before `apply_to_working`.
- After a successful run, read the `summarize` node's output in the run monitor:
  it reports the before -> after commit counts, the new commit list, and the exact
  `git push --force-with-lease origin <source>` to run next. The pipeline
  intentionally omits a `push_to_remote` node — force-push remains the user's
  deliberate manual step, matching the source workflow's design.

### commit

**Purpose**: Automates a commit. Given a working tree with
changes, the pipeline analyzes the diff, clusters the changes into atomic logical
groups, authors one Conventional Commit-compliant message per group, creates the
commits, and pushes them. The mechanical git work is
split into deterministic script nodes and only the semantically valuable
step — logical grouping plus message authorship — is an agent node.

The pipeline is fully autonomous with **no HITL node**, faithful to the source
workflow's "Zero User Interaction" principle. The mainline guard routes
deterministically instead of prompting: when the run is on the protected mainline
branch it either detaches HEAD (the default) or creates a fresh work branch, so
a commit lands on mainline only when the repository allows it (`detach`,
`create-branch` or `allow` as `mainline_commit_guard_fallback` in
`.artalized/config.json`). The protected branch is `mainline_branch` in that file,
else `main` or `master`, else the default branch of `origin`. The caller-facing knobs
are an optional commit-message wording and an optional target branch, both
supplied at TRIGGER time (not a mid-run prompt): the wording is threaded into
the agent's context, and the target branch — needed only for UI-triggered runs,
since a CLI invocation's shell already disambiguates the current branch — is
switched to before the mainline guard evaluates the checkout.

**Runnable demo combo**: The demo workspace doubles as a sandbox git repo. On the
seeded `develop` branch, make a few edits across two concerns (for example, add a
small module and a doc file), then launch commit with `message` left empty.
`check_preconditions` reports `has-changes` and selects the `stage-all` strategy;
`agent_plan` clusters the edits into atomic groups; `execute_plan` creates one
commit per group; `validate_commits` confirms every message is conventional; and
`summarize` reports the created short-SHAs, messages, per-commit file counts, and
push disposition. With nothing to commit, the run ends cleanly as a no-op instead
of failing.

**Inputs** (external, supplied at trigger time):

- `message` (`text`, optional, default empty) — commit-message wording. When
  provided it is the primary basis for the agent's message authorship; when empty
  the agent authors purely from its diff analysis. This is a trigger-time input,
  not a HITL node.
- `branch` — the branch to commit onto, declared via the pipeline's `context:`
  block (`context: { branch: relevant }`, REQ-UI-063) rather than a bespoke
  `inputs:` entry: this is the same declared-relevance mechanism any pipeline
  can use to expose an `InvocationContext` field (`cwd`, `branch`, `worktree`,
  `repo_root`) in its launch dialog. When supplied, `check_preconditions`
  switches to it before the mainline guard evaluates the checkout (still
  guarded if the target resolves to the protected mainline branch); when
  absent, the current checkout is used unchanged (empty string is the
  engine's default for a declared context field with no recorded invocation
  context, matching the prior `target_branch` default exactly — no behavioral
  regression). A UI-triggered run renders the same branch-picker widget used
  by `optimize`/`rebase`, and a human-supplied value flows into the
  run's `invocation_context` identically to how a terminal `ai commit`
  run's ambient branch is resolved — a CLI trigger needs no equivalent knob
  since the shell's cwd/worktree already disambiguates the branch.

**Topology**:

```text
[begin] --> [check_preconditions]
                 |-- proceed --> [stage] --> [agent_plan] --> [execute_plan]
                 |                   --> [validate_commits] --> [push] --> [summarize]
                 |-- noop ------------------------------------------> [noop_end]
```

**Nodes**:

- `begin` (`start`) — manual trigger entry point.
- `check_preconditions` (`script`) — covers the workflow's Phase 1/2: detects an
  in-progress interactive rebase, switches to the optional declared `branch`
  context field when supplied, applies the deterministic mainline guard
  (detach / create-branch / allow by config — never a prompt), detects pre-staged
  files and selects the staging strategy (`pre-staged` vs `stage-all`),
  threads the optional `message` input into the shared state, and routes to
  `noop_end` when there is nothing to commit. Consumes the pipeline's
  external `message` input and declared `branch` context field — the node's
  own JSON contract still reads the value under its `target_branch` key, only
  the pipeline-level wiring that feeds it changed
  (`${pipeline.branch}` instead of a bespoke `${pipeline.target_branch}`).
- `noop_end` (`script`) — clean no-op terminal: reached only when there is
  nothing to commit. Emits a human-readable "nothing to commit" result.
- `stage` (`script`) — applies the selected staging strategy and gathers the
  authoritative staged file list plus the diff as the agent's analysis context.
  It records exactly what is staged, so a file staged in part is committed in part.
- `agent_plan` (`agent`, `contract: commit`) — the sole non-deterministic
  node. Performs Phase 3 (Logical Grouping) and the message authorship of
  Phase 4: clusters the staged changes into atomic logical groups and authors one
  conventional-commit message per group, emitting a commit plan JSON. The node
  bundle (git-ops `nodes/commit/`) supplies the grouping and
  message-authorship context via `context.md`, while the authoritative staged
  file list, trigger-time wording and diff produced by `stage` are injected into
  the agent's prompt as `additional_context` — the JSON document its `context.md`
  tells it to analyze. (The injected context is the agent's only input.)
  The default binding runs this node with `streaming: true`, so its
  reasoning/tool-call output streams into the run monitor as it works instead of
  appearing only after completion.
- `execute_plan` (`script`) — consumes the agent's plan and produces the atomic
  commits, isolating each group's files and handling pre-commit hooks (re-staging
  formatter-modified files and retrying the commit once).
- `validate_commits` (`script`) — enforces the Conventional Commit format on
  every new commit; fails the pipeline with a per-commit error report on any
  violation.
- `push` (`script`) — pushes the new commits to the configured upstream, but
  skips the push when a rebase is in progress, HEAD is detached (for example
  after the mainline guard's `detach`), or no remote is configured.
- `summarize` (`script`) — the success-path terminal node. Synthesizes a
  human-readable result on stdout (its node output, shown in the run monitor):
  the branch, each created commit (short-SHA, message, file count), and the push
  disposition. Consumes and deletes the shared state file.

**What to look for**:

- The pipeline never prompts. On the protected mainline branch, inspect
  `check_preconditions`' output: the guard action is `detach` or
  `create-branch:<branch>` depending on `mainline_commit_guard_fallback`, and the
  commit lands off mainline. After `detach`, the summary shows the command that puts
  the commits on a new branch.
- Provide a `message` at launch and confirm the authored commit subjects reflect
  that wording; leave it empty and confirm the agent authors purely from the diff.
- Provide a `branch` value (the launch dialog's declared context field) naming a
  different local branch and confirm `check_preconditions`' output reports the
  switched branch before the commit lands there; leave it empty and confirm the
  run stays on the current checkout.
- With a clean working tree, the run takes the `noop` route and ends cleanly
  rather than failing.
- While `agent_plan` runs, watch its output panel in the run monitor: with the
  streaming binding the agent's reasoning/tool-call lines appear incrementally as
  it analyzes the diff, rather than the node sitting in `running` with an empty
  panel until it finishes.
- After a successful run, read the `summarize` node's output in the run monitor:
  the created short-SHAs, their conventional messages, per-commit file counts, and
  whether the push was performed or skipped.

---

## github-ops Pack

The `github-ops` pack, developed and released in its own repository,
[Artalized/github-ops](https://github.com/Artalized/github-ops), holds pipelines that act on a
forge rather than on a git repository. Opening a pull request exists only on GitHub, so it lives
here and not in `git-ops`; `git-ops` is unchanged. A future forge would get a pack of its own
(REQ-PACK-023).

Like git-ops it is installed from its released origin (REQ-PACK-024): `demo/setup.sh` declares the
signed block of its latest release from `demo/released-packs.json` and installs it under
`.artalized/packs-fetched/github-ops/` with the Artalized publisher signature verified.
`demo/register.sh` names the pack in `DEMO_PACKS`, so the server registers every pipeline the
installed copy ships and `open-pull-request` is selectable in the demo.

### open-pull-request

**Purpose.** Opens a pull request for a branch that is already pushed, or returns the pull request
already open for it. A project pipeline that ends in "commit the change and open a pull request"
calls `git-ops:commit` (which stages, commits and pushes) and then this pipeline, instead of
carrying its own `gh pr create` node.

**Topology.** `begin` (start), then `check_preconditions` (script), then `open_pull_request`
(script). No step needs an LLM, so there is no agent node, no binding and no `ai_tool`.

**Inputs.**

| Input | Required | Default | Meaning |
| --- | --- | --- | --- |
| `head_branch` | Yes | none | The branch to open the pull request from. It must already be on `origin`. |
| `base_branch` | No | `""` | The branch to merge into. Empty means the repository's default branch. |
| `title` | Yes | none | The pull request title. |
| `body` | No | `""` | The pull request body. |
| `draft` | No | `false` | Open the pull request as a draft. |

The engine refuses to start a run, or to register a calling pipeline, that does not supply
`head_branch` and `title`.

**Outputs.** `pr_number` (number) and `pr_url` (string), declared in the pipeline's top-level
`outputs:`. A calling pipeline reads them as `${nodes.<call>.pr_number}` and
`${nodes.<call>.pr_url}`:

```yaml
open_pr:
  type: pipeline
  pipeline: github-ops:open-pull-request
  input:
    upstream_output: "${nodes.commit.output}"
  inputs:
    head_branch: "${pipeline.branch}"
    title: "chore: sync translations"
announce:
  type: script
  script: echo "opened pull request"
  input:
    url: "${nodes.open_pr.pr_url}"
```

**What each node demonstrates.**

- `check_preconditions` puts every refusal in one step that runs before the only node able to call
  `gh pr create`. A refused run therefore cannot open a pull request. It refuses, with a
  `REFUSED: <cause>. Next: <what to do>` line, in these cases:
  - `gh` is not on `PATH`;
  - `gh auth status` fails (the message names `gh auth login` and `GH_TOKEN`);
  - the head is the configured mainline (`mainline_branch` in `.artalized/config.json`, default
    `master`) or the repository's default branch;
  - the head equals the base;
  - `git ls-remote` finds no remote branch for the head;
  - the local branch has commits the remote branch lacks.

  A remote that is ahead of the local branch, or level with it, is not refused, and neither is a
  head that exists only on the remote. The node declares exactly what it needs, per
  [doc/pipeline-authoring.md](pipeline-authoring.md): `network: true`, `credentials: [GH_TOKEN]`
  and `executables: [gh, git]`. The node sandbox replaces `HOME`, so a host `gh auth login` is not
  visible inside it: `GH_TOKEN` exported for the engine is what `gh` authenticates with. If
  operator policy narrows those capabilities, the run ends in the not-authenticated or unreachable
  refusal instead of failing silently.
- `open_pull_request` is idempotent. When an open pull request already exists for the head it
  returns that one (the lowest-numbered when several are open, with a note on stderr) and edits
  nothing. Otherwise it runs `gh pr create`. Every `gh` call passes `--repo`, so this node declares
  `executables: [gh]` and no `git`.

Neither node pushes, switches branch, updates a ref or writes git configuration. When the remote
tip is not yet local, the behind check fetches its objects with no ref update.

**Offline demo.** Opening a real pull request needs a GitHub repository and credentials, so the
offline walkthrough runs the pipeline's two scripts, in pipeline order and with the engine's
script-node I/O, against a sandbox. The scripts it runs are the installed pack's, under the demo
workspace's `.artalized/packs-fetched/github-ops/` (the workspace `.artalized/dev.json` names, or
`--workspace <dir>`), never a repository path, so run `demo/setup.sh` first. The sandbox is a bare `origin`, a clone with a pushed feature branch, and a
fake `gh` on `PATH` that logs every call:

```bash
python3 demo/scripts/github_ops_demo.py                    # opens PR #1, prints pr_number and pr_url
python3 demo/scripts/github_ops_demo.py --existing         # returns the open PR #7, no gh pr create
python3 demo/scripts/github_ops_demo.py --refuse unpushed  # or mainline, equals-base, no-remote, unauthenticated
```

Each run prints the installed script directory it drove, the `gh` calls it made and whether `gh pr create` was invoked; every `--refuse`
case ends before `open_pull_request` runs.

**Against real GitHub.** In a workspace whose `origin` is a GitHub repository, with `gh`
authenticated and `GH_TOKEN` exported in the engine's environment, push the branch and run:

```bash
artalized run github-ops:open-pull-request \
    --input head_branch=feature/my-change --input 'title=feat: my change'
```

The pack introduces no new node type or node construct, so there is no `doc/nodes/` change and no
new `reference` pipeline. Its tests live with it in Artalized/github-ops: `tests/` there covers the
scripts against a fake `gh`, and startup, structure and the nested call against the engine.

---

## Server-managed remote-access tunnel

Remote access used to need a second terminal running `cloudflared` by hand. The server can now own
that process: `--tunnel cloudflare` makes `artalized_server` spawn, watch, restart and stop
`cloudflared`, and publish the public address. This demo shows that end to end without a Cloudflare
account by putting a fake `cloudflared` (`demo/scripts/fake_cloudflared.py`, a real TCP forwarder
that prints cloudflared-like log lines) first on `PATH`.

```bash
python3 demo/scripts/managed_tunnel_demo.py          # fake cloudflared, no account or network
python3 demo/scripts/managed_tunnel_demo.py --real   # your own cloudflared (quick tunnel)
```

What each step demonstrates:

1. **One-command start**: the script runs `artalized_server --remote-access --auth --owner-subject
   <sub> --tunnel cloudflare --tunnel-quick`, with throwaway sign-ins in place of Google
   (`demo/scripts/tunnel_demo_server.py`). The startup banner prints `Remote access tunnel: wss://<hostname>` once the tunnel is up.
2. **Address exposure**: the script authenticates as the owner and reads `server.info`, checking
   `tunnel_status` is `up` and `tunnel_url` equals the banner address. A client or pairing flow
   reads the address the same way.
3. **Clean teardown**: the script sends SIGTERM to the server and confirms the `cloudflared` child
   is gone. It exits non-zero if any expectation fails, so it doubles as a smoke check.

The `--real` variant uses the `cloudflared` on your `PATH` with a quick tunnel, so it needs
outbound access to Cloudflare but no account. For a persistent named tunnel, set it up with your
own Cloudflare account as described in [remote-access.md](remote-access.md#server-managed-cloudflare-tunnel).

## Public beta label (REQ-PLATFORM-066)

Artalized is a public beta, and every surface that shows the version shows the label beside it.
What the beta promises, its known limits and the 1.0 exit checklist are in [beta.md](beta.md).

In the offline demo client (`cd ../artalized-ui && flutter run -d linux -t lib/main_demo.dart`) the label
appears in the same two places as in the real client:

- **Login screen**: the version line under the sign-in button reads, for example,
  `v0.1.0 beta (abc1234) - API major 1` -- the release version, the `beta` label, the build
  commit (`unknown` for a local build made without `ARTALIZED_BUILD_COMMIT`) and the public add-on
  API major the client speaks.
- **Settings > Licenses (About)**: the license page header shows the same line as the
  application version.

The demo builds its version information the same way the real client does, so the two cannot
disagree. On the command line, `artalized --version` prints
`artalized 0.1.0 beta (<commit>)` and `artalized-server --version` prints
`artalized-server 0.1.0 beta (public API major 1)`.

This is a label only: it adds no node construct and changes no pipeline behavior, so
`demo/pipelines/`, `demo/scripts/`, the `reference` pack and `doc/nodes/` carry nothing for it.

## Node execution history (REQ-SERVER-039)

Every execution of one node is listed across runs, newest first, from three entry points: the
run monitor's node inspector (its History tab, see below), a node's right-click menu in the pipeline
editor, and `artalized node-history <pack>:<pipeline>/<node_id>` on the command line.

- UI: the history screen has a filter bar (status, since/until, definition hash, pack revision,
  model, binding profile, run, sub-run depth, duration and token ranges), a paged list ("Load
  more" follows the server cursor), and, for the selected execution, its inputs (secrets shown as
  `***`), output, failure diagnostic and per-turn token table. The offline demo service serves
  27 fixture executions of one identity across three definition hashes (12 `demo-hash-a`, 12
  `demo-hash-b`, 3 `demo-hash-c`); Node analytics uses the same set.
  The selected execution also shows its prefix composition (REQ-PIPELINE-111): the measured
  turn-0 total split into instruction files, listings, node prompt and an unattributed remainder,
  each with its derivation label and `unknown` for a component the backend cannot report (the MCP
  tool schemas). Executions on a non-streaming binding now show turns too. A sub-agent the node
  dispatched (REQ-PIPELINE-119) is listed under the turn that dispatched it, as its own rows
  labeled `sub-agent: <type>`; the demo execution shows one such sub-agent under its `Write`
  turn, and its turn figures are the sub-agent's own, never folded into that turn. The demo fake serves one
  composition fixture; against a real server,
  [seed_token_economics.py](../demo/scripts/seed_token_economics.py) writes a composition row per
  seeded invocation.
- Inspector History tab (REQ-UI-127): the run monitor inspector's **History** tab sits directly after
  **Thread** on every node (the floating button that used to sit above the tab bar is gone). It lists the
  node's 10 newest executions across runs, newest first, each with its run number (`#N`, from the
  monitor's loaded run list; the run id's last 8 characters for a run not in that list), status, start
  time, duration and token count, and marks the execution that belongs to the selected run with a
  **Current run** chip. Selecting a row opens the node history screen with that execution selected;
  **Open full history** opens the screen with its filters, compare, stats and trend. A node with no
  recorded history (or one the current run never executed) keeps the tab and shows "No history is
  recorded for this node." The tab reads the same `node_history.list` message, so no server API was
  added. In the offline demo, open the run monitor of the seeded running run (run #1), select the
  `narrate` node and open **History**: four executions, one per seeded run (#1 running and marked
  current, #2 failed, #3 completed, #4 cancelled). Select the `deploy` node and open **History** to see
  the empty state. Integration coverage is `integration_test/req_ui_127_test.dart`, with widget
  tests in `test/req_ui_127_history_tab_test.dart`.
- CLI: `artalized node-history <identity> --status failed --definition-hash <hash> --json` prints
  the server's `node_history.list` message; `artalized node-history show <node_run_id>` prints
  one execution.
- Reference pack: no new node construct is introduced, so no `reference` pipeline is added.

## Node replay (REQ-PIPELINE-108)

**Purpose**: Replay re-runs one recorded node execution with its recorded inputs, against the
installed definition (side A) and against the same definition with an optional patch (side B), in
an isolated replay run, and stores the comparison. It answers "would this prompt or script change
have done better on the input that really happened" without touching the live workspace. What a
replay may touch is declared per node with `side_effects:` (`none`, `workspace` or `external`; a
missing value means `external`).

**Pipelines**:

- [example-replay](../packs/reference/pipelines/example-replay.yaml) (reference pack, the construct
  in isolation) and
- [replay-target](../demo/pipelines/replay-target.yaml) (demo, the `workspace` and `external`
  declarations the reference pipeline leaves out).

```text
example-replay:  [begin] ──► [draft] ──► [tally]
replay-target:   [begin] ──► [prepare] ──► [publish]
```

- `begin` is the manual trigger entry point of each pipeline. Neither pipeline takes inputs.
- `draft` is an `agent` node with `side_effects: none` and an inline `prompt:`. It is a sampled
  node: a replay runs it N times per side (default 3, at most 20; a larger request is rejected,
  never clamped) and stores the per-side distribution of tokens, duration and outcomes.
- `tally` is a `script` node with `side_effects: none`. A script is deterministic, so a replay runs
  it once per side and stores the unified diff of the two outputs.
- `prepare` is a `script` node with `side_effects: workspace`: a replay runs it in a throwaway
  worktree at the recorded execution-root commit with the recorded uncommitted diff applied, never
  in the live checkout.
- `publish` is a `script` node with `side_effects: external`. It records no tool results and no
  mock binding covers a script, so a replay of it is refused with
  `external_without_recorded_responses`: an external node is never replayed live.

**Scripted mock output**: `draft` runs on the scripted mock workflow, whose agent echoes the inline
prompt verbatim ahead of a fixed body and does no real drafting. A patched replay of `draft`
therefore differs from the original only by the echoed prompt text: every sample on a side is
identical, and the two sides differ only in the prompt line. The demo shows the replay mechanics
(N samples per side, a stored comparison with both definition hashes and a fidelity report, the
before/after view), not a real improvement. Against a real binding the two sides can differ in
substance, and the distribution shows by how much.

**Scripted check**: [demo/scripts/replay_demo.py](../demo/scripts/replay_demo.py), exiting non-zero
on any mismatch. Run it against a running demo server:

```bash
python demo/scripts/replay_demo.py --no-auth
```

It triggers `example-replay`, picks the `draft` execution from `node_history.list`, launches
`node_history.replay` with 3 samples per side and a patched prompt, waits for the replay run and
prints the stored comparison (both definition hashes, the per-side distribution and the fidelity
per snapshot part). It then triggers `replay-target`, tries to replay `publish` and prints the
refusal reason.

**CLI equivalent**: take the `draft` node run id from the script's output (or from
`artalized node-history <identity> --json`), write the replacement prompt to a file and run:

```bash
artalized replay <node_run_id> --samples 3 --patch-prompt patch.txt --wait
artalized replay show <comparison_id>
```

`--wait` blocks until the replay run ends and then prints the comparison; `artalized replay show`
prints a stored one. A refused request prints the server's reason and exits 2.

**In the UI**:

- The node history screen shows a **Replay** button for the selected execution, which opens the
  **Replay execution** dialog (samples per side, an optional prompt patch).
- A replay run carries a badge in the run monitor header, `Replay of <node identity> (<execution>)`,
  naming the execution it replays. Replay runs are left out of the node history and node analytics
  unless the **Include replays** filter is on.
- The before/after view lists the stored **Replay comparisons** for the compared pair of definition
  hashes and shows the selected one: the per-side distribution for a sampled node, the output diff
  for a deterministic one, the fidelity table, and both definition hashes. The offline demo service
  serves a fake replay launch and comparison for the fixture executions of `demo:demo-pipeline/draft`,
  so the view can be walked through without a server.
- Public contract: `node_history.replay`, `node_history.replay_comparison.get` and
  `node_history.replay_comparisons.list` (see the
  [WebSocket API](server-websocket-api.md#node-replay-node_historyreplay-node_historyreplay_comparisonget-node_historyreplay_comparisonslist)).
- Reference pack: `example-replay.yaml` isolates the construct (see the Reference Pack section).

## The home project

**Purpose**: Shows the server's fixed home project, the registration for pipelines that belong to no
other project. It is named `home`, marked `home: true` on its `projects_list` entry, lives at
`~/.artalized/home/workspace/`, and cannot be renamed or removed. See
[The home project](home-project.md) for the full behavior.

**Pipeline**: [home-hello](../demo/pipelines/home-hello.yaml), a no-LLM script pipeline with no
inputs and no pack. `demo/setup.sh` does not copy it into the demo workspace, because it belongs in
the home project, not in the demo project.

```text
[main] ──► [report] ──► [confirm]
```

- `main` is the manual trigger entry point.
- `report` prints the directory it runs in. Inside the sandbox that is the home workspace, and
  nothing above it is reachable.
- `confirm` echoes the upstream output, which shows the run completed.

**Scripted check**: [demo/scripts/home_project_demo.py](../demo/scripts/home_project_demo.py),
exiting non-zero on any mismatch. It writes into the home workspace of the machine the server runs
on, so run it against a local demo server:

```bash
python3 demo/scripts/home_project_demo.py \
    [--url ws://127.0.0.1:8765] [--session-token <token>]
```

1. `list_projects` returns exactly one entry marked `home: true`.
2. `install_packs` with no packs creates the home workspace on first use.
3. `home-hello` is copied into the home workspace and registered there, once however often the
   script runs.
4. The pipeline is triggered with no working directory and the run completes.
5. `rename_project` and `remove_project` on the home project are both refused with
   `home_project_immutable`.

**Manual equivalent**: from a directory outside every registered project and outside any git
repository, after the home workspace holds a registered pipeline:

```bash
cd /tmp && artalized run home-hello
# no project here; running in the home project (/home/you/.artalized/home/workspace)
```

**Flutter demo**: the offline demo lists a `home` project beside the two demo projects. The Projects
page shows it with a **Home project** badge and offers neither Rename nor Remove, and its
single pipeline can be triggered without opening a repository.

**Reference pack**: no new node construct is introduced, so no `reference` pipeline is added.

## A personal pack source

**Purpose**: Shows the operator's personal pack source, the one place the operator keeps their own
packs so that every registered project runs them with no install step. The demo uses a
**demo-owned** source, `/tmp/artalized-demo-personal-packs` (or `ARTALIZED_PERSONAL_PACK_SOURCE` when
set), never the operator's real `~/.artalized/packs/`. See
[Personal pack source](configuration.md#personal-pack-source) for the behavior, precedence and
confinement.

**Pipeline**: [personal-hello](../demo/pipelines/personal-hello.yaml), a no-LLM script pipeline. It
is not copied into the demo workspace and not registered by `demo/register.sh`: it lives in the
sample pack `demo-personal` (manifest, the pipeline and its script), which
`demo/scripts/personal_pack_demo.py prepare` writes into the demo-owned source. `demo/launch.sh` runs that step and starts the server with the source set, because
the server reads the source when it starts.

```text
[main] ──► [where] ──► [confine]
```

- `main` is the manual trigger entry point.
- `where` prints the directory it runs in: the project's own workspace, not the personal source the
  pipeline is defined in. Every run still executes inside its own project's sandboxed workspace.
- `confine` runs the pack's own script, [personal_confine.sh](../demo/scripts/personal_confine.sh), which
  tries to write into its own pack directory in the personal source and reports that the source is
  read-only. A personal pack is untrusted code, so the sandbox grants it read-only access
  to itself and nothing else.

**Scripted check**: [demo/scripts/personal_pack_demo.py](../demo/scripts/personal_pack_demo.py),
exiting non-zero on any mismatch. Run it against a demo server started by `demo/launch.sh`:

```bash
python3 demo/scripts/personal_pack_demo.py check \
    [--url ws://127.0.0.1:8765] [--session-token <token>]
```

1. `list_installed_packs` for every project, the home project included, lists `demo-personal` with
   `provenance: personal` and no install step.
2. `list_pipelines` for every project lists `personal-hello` with `provenance: personal`.
3. `personal-hello` runs in the first non-home project and completes.
4. Nothing named after the personal pack exists in any project's workspace or config root.

**Manual equivalent**: with the server started under `ARTALIZED_PERSONAL_PACK_SOURCE=<dir>`, a pack
directory `<dir>/my-pack/` holding `manifest.json` and `pipelines/<name>.yaml` is available in every
project after the next server start, and runs by `my-pack:<name>`:

```bash
artalized run my-pack:<name>
```

`artalized doctor` names the resolved source and, when a project's own pack hides a personal pack of
the same name, the shadowing with both locations.

**Flutter demo**: the offline demo lists `personal-hello` in the demo project with a `personal`
badge beside the pack column, standing for a pipeline served from the personal source rather than from
the project or the platform.

**Reference pack**: no new node construct is introduced, so no `reference` pipeline is added.

## A personal pipeline run by `ai` anywhere

**Purpose**: Shows the three pieces working together: a pipeline the operator keeps in the personal
pack source, run by `ai` from a git repository nobody registered and from a directory outside every
repository. It combines [A personal pack source](#a-personal-pack-source), first-use registration
(`ai --register`) and [The home project](#the-home-project).

**Pipelines**: the test pack
[e2e-personal](../server/tests/integration/fixtures/e2e-personal/manifest.json), a fixture and not a
first-party pack, holds two pipelines. Each has one `haiku`-tier agent node in a fresh, isolated
session between deterministic script nodes.

```text
quick-commit:  [begin] ──► [collect_diff] ──► [write_message] ──► [commit]
explain:       [begin] ──► [answer] ──► [write_answer]
```

- `collect_diff` prints the staged diff and fails with `nothing is staged` when there is none.
- `write_message` writes a Conventional Commits message from the diff plus optional free-text
  wording; `commit` commits with it.
- `answer` answers a free-text question; `write_answer` writes it to `answer.md` in the workspace
  the run executes in.

**Automated check**:
[test_personal_pipeline_anywhere_e2e.py](../server/tests/integration/test_personal_pipeline_anywhere_e2e.py)
starts a real server under an isolated HOME that holds the pack, then drives the real `ai` command.
The mock variant runs in the default suite with no credentials and no network:

```bash
cd server && python -m pytest tests/integration/test_personal_pipeline_anywhere_e2e.py -rs
```

**Manual step with a real agent**: this spends tokens of your Claude login, which a personal pack uses
without a grant. The automated test runs no real agent and never touches the sandbox or its settings.

1. Use a scratch personal source and a scratch repository, never your real ones:

   ```bash
   export ARTALIZED_PERSONAL_PACK_SOURCE=/tmp/artalized-e2e-personal-packs
   mkdir -p "$ARTALIZED_PERSONAL_PACK_SOURCE"
   cp -r server/tests/integration/fixtures/e2e-personal "$ARTALIZED_PERSONAL_PACK_SOURCE/"
   ```

   Start the server with that variable set, because it reads the source at start.
   You also need a host credential
   (`CLAUDE_CODE_OAUTH_TOKEN`, or a `claude` login).
2. Prepare each project's sandbox git identity. The `haiku` nodes need no mapping file: the
   engine resolves the tier from its platform defaults, so neither first-use registration nor the
   home project has anything to copy for models.

   ```bash
   git init /tmp/scratch-repo && cd /tmp/scratch-repo
   artalized project add .          # prints "Config root: <path>"
   mkdir -p <config root>/home && cp ~/.gitconfig <config root>/home/.gitconfig
   artalized-engine deploy ~/.artalized/home/workspace
   ```
3. Run `quick-commit` in the scratch repository, with a change staged:

   ```bash
   cd /tmp/scratch-repo && echo hello > hello.txt && git add hello.txt
   ai quick-commit "add a greeting file"
   git log -1 --format=%B   # a Conventional Commits message
   ```

   The `.gitconfig` copied in step 2 is the commit identity. It wins over the name and email of your
   own global git config, which are all that a script node in the sandbox gets of that file.
4. Run `explain` from outside every repository, which runs in the home project:

   ```bash
   cd /tmp && ai explain "What does a personal pipeline do?"
   cat ~/.artalized/home/workspace/answer.md
   ```

**Reference pack**: no new node construct is introduced, so no `reference` pipeline is added.

## A fresh project runs a first-party pack, and a refused run explains itself (REQ-PLATFORM-075)

**Purpose**: a project that only added a first-party pack runs its pipelines the first time, with no
model mapping file and no matching framework build. When a pipeline would still be refused at
startup, the refusal is shown where the user looks: on the Packs screen before a run, and in the run
monitor and the Runs list after one.

**Topology**: no new pipeline and no new node construct. The behavior is in the engine's startup
validation and the server API (`packs.readiness`, `validation_errors` on a run), shown by the Packs
screen and the run monitor. `demo/setup.sh` no longer copies `llm_model_mapping.json` into the demo
workspace: the engine's platform default ids resolve `haiku`, `sonnet` and `opus` for every demo
pipeline, and `demo/llm_model_mapping.json` stays only as the reference copy that
`tools/session-cost-harness` reads. A project's own mapping file is an optional per-alias override.

**Walk through** (offline demo, `cd ../artalized-ui && flutter run -d linux -t lib/main_demo.dart`, run by you):

1. Open **Packs** in the rail. `github-ops` carries a **1 pipeline would be refused** badge. Expand the
   pack: `open-pull-request` is marked with its reason (a model alias the project does not
   define) and a `Fix:` line naming the action, while the `reference` and `git-ops` pipelines show
   no mark. Registering the bundled `noop` pack from the picker adds its pipeline as ready, straight
   from the install reply.
2. Open **Runs** in the rail. Run **#6** of the demo pipeline is `failed`; it was refused at startup, so
   no node ran, and it stays listed like any finished run.
3. Open that run's monitor. The panel **Pipeline refused to start** lists each validation error with
   its remedy underneath, and the canvas shows the pipeline's DAG with every node idle, in place of
   the empty "No pipeline data available." canvas.

What each part demonstrates:

- `DemoPacksApiService.getReadiness` and `_demoPipelineReadiness`: the per-pipeline readiness the
  real server returns, with one refused pipeline so the mark, the reason and the fix action are
  visible next to ready ones.
- `demoRefusedRun` and its DAG snapshot: a `failed` / `configuration_error` run with structured
  `validation_errors` and no node runs.

**On the real stack** (`./demo/launch.sh --no-auth`):

- To see a refusal in a run, copy any demo pipeline with an agent node into
  `<workspace>/.artalized/pipelines/`, set `model: fast` on the node (an alias neither the platform
  tiers nor a mapping declare), register it, and trigger it:

  ```bash
  python3 demo/scripts/trigger_and_watch.py --pipeline-id <uuid>
  ```

  The run ends `failed` at once with `failure_kind: configuration_error`. `runs.get` carries one
  `{reason, remedy}` entry per validation error and `runs.dag` the pipeline's nodes with no state.
- Read the same readiness without adding a pack: send `packs.readiness` with the project's id (see
  [Pack readiness](server-websocket-api.md#pack-readiness)).

This feature introduces no node construct, so `demo/pipelines/`, `demo/scripts/`, the `reference`
pack and `doc/nodes/` carry nothing for it. The offline fixtures and the real-server payload were
compared field for field when the feature was delivered.

---

## Generated packs (reference generator) (REQ-PLATFORM-077)

**Purpose**: an extension pack builds a second pack from the workspace's own files, and the
workspace runs that pack by address with no install step. The `reference` pack is the minimal
extension: its `manifest.json` declares a `generator` that turns one input file into the pack
`reference-generated`. The platform never learns what the generator does; it hashes the declared
inputs into a **generation key**, runs the command in the extension sandbox, validates the output
and publishes it under `<config root>/packs-generated/reference-generated/<key>/`.

The generator block also declares `requires: ["edge_input.required"]`, a platform feature the
generator needs. The platform checks it before the generator runs and refuses with one message
naming every missing feature; `artalized doctor` shows one PASS line for the `reference` pack.

**Topology**: `reference-generated:hello` is one generated pipeline of two `script` nodes behind a
`start` node. `runtime_greeting` runs the declared runtime path
`.artalized/reference-generator/runtime/greet.sh` with the `reference_generator.greeting` setting;
`declared_executable` runs `reference-greet`, a command name the generator declares beyond the
platform allowlist. `example-generated-pack` (in `packs/reference/pipelines/`) isolates the construct
that reaches it: a `start` node and one `pipeline` node whose `pipeline: reference-generated:hello`
is addressed `<pack>:<file stem>` like any cross-pack call. It declares no agent node, so it ships no
binding or mock workflow; the shipped-pipeline stub-run gate covers it.

**What each part demonstrates**:

- `generator` in `packs/reference/manifest.json`: the declaration (pack name, command, inputs,
  runtime paths, executables), described by `manifest.schema.json` and
  [the pack manifest section](artifacts.md#generator-declaration).
- `.artalized/reference-generator/input.json` (`{"pipelines": ["hello"]}`), the setting
  `reference_generator.greeting` in `.artalized/reference/config.json`, and `generator/generate.py` itself:
  the generation inputs. Changing any of them changes the key; changing a file the generator does not
  declare does not.
- `example-generated-pack`: a run that reaches the generated pack generates it first when the key's
  directory is absent, and records the key, so a resume or replay never needs the workspace's
  current key (nested generation).
- The `Generated by reference` badge on the Packs screen (`DemoPacksApiService`, fake service entry
  `reference-generated` in the client repository's `lib/src/demo/demo_services.dart`): provenance `generated`, a
  generation key and the generating extension. The editor, vendoring and publishing refuse the pack
  naming the extension.

**Walk through** (real stack, `./demo/launch.sh --no-auth`, then `./demo/setup.sh` and
`./demo/register.sh`):

1. `demo/setup.sh` declares `reference` in `dependencies.json` and seeds the generator's input file,
   runtime script and greeting setting into the demo workspace. Open **Packs** in the rail:
   `reference-generated` lists its `hello` pipeline with the **Generated by reference** badge
   before any run has used it. Under `ARTALIZED_DEMO_CONFIG_ROOT` the seed is skipped (the inputs sit
   in the workspace's `.artalized/`, which that opt-in keeps out of the workspace), and the entry
   shows the generator's reason instead; every other pack is unaffected.
2. Run `reference-generated:hello` or `example-generated-pack`. The first node prints the greeting.
   The second node fails before it starts, naming `reference-greet`, the pack and the grant command:
   a declared executable stays unavailable until the operator grants it to this exact pack.
3. Grant it and run again; the node now runs:

   ```bash
   artalized pack grant --capability generated_executables --pack reference-generated
   ```

4. Edit `<workspace>/.artalized/reference-generator/input.json` to add `"farewell"` to the list. The
   Packs page (or the next run) generates a new key, `farewell` appears and registrations are
   reconciled without starting anything. The old key stays in the store.
5. Change the input while a run is paused, then resume it: the resumed run keeps resolving through the
   key it started with. Edit `.artalized/reference-generator/runtime/greet.sh` instead and the next
   node dispatch of that run is refused, naming the path, until the content matches again; a change
   to generation inputs alone never stops a run that has started.

**Without the UI**, `demo/scripts/generated_pack_demo.py` shows the same life cycle in a scratch
workspace under `.temp/`:

```bash
pipeline/.venv/bin/python demo/scripts/generated_pack_demo.py --clean
```

It prints the current key and the store directory, regenerates after editing the input (two keys,
the old one kept) and ends with a dry run of the unused-key collection: a key is removed only when
no run holds it and it has gone unused for `generated_pack_unused_days` (default 30, see
[configuration](configuration.md)); the dry run lists each key, whether a run holds it, and what a
30-day and a 0-day window would remove, removing nothing.

The authoring module a generator imports from is described in
[authoring-module.md](authoring-module.md); the platform test that fails when the reference
generator imports anything else is `pipeline/tests/test_reference_generator_imports.py`.

---

## Steer a run from a shell: answer a gate, cancel a run (REQ-CLI-031)

**Purpose**: a script or an agent without an interactive terminal lists a project's runs, reads what
a run is waiting on, answers the gate, cancels a run and reads the final output, using only the
public server messages. This is the supervision surface `artalized runs attach` and the workbench
offer, reachable from any shell.

**Topology**: no new pipeline and no new node construct. The walkthrough drives two reference-pack
pipelines that already carry a gate each: `example-hitl` (`begin -> review`, a dialogue gate on the
`review` script node) and `example-review` (`start -> draft -> apply_change -> gate (review) ->
announce`, a review gate on `gate`). Both run on their scripted mock binding, so no model is needed.

**Walk through** (real stack, `./demo/launch.sh --no-auth`, with `artalized` run from the demo
workspace; the commands below assume `artalized` is on `PATH`, otherwise use
`uv run --project <repo>/cli artalized`):

1. Start the dialogue pipeline detached, list the project's runs and keep the newest run's id (a
   detached `artalized run` prints several lines, so the id is read from `runs list`):

   ```bash
   artalized run example-hitl --detach
   artalized runs list --pipeline example-hitl
   RUN=$(artalized runs list --json | jq -r '.[0].id')
   ```

   The run appears with its id, pipeline `example-hitl` and state `running`.
2. Read what it waits on:

   ```bash
   artalized runs status "$RUN" --json | jq '.gates'
   ```

   One gate: `node_name` `review`, `kind` `dialogue`, `question` `Confirm to continue?`, with the
   `node_run_id` and `turn_index` the answer will use. The script's own `choices` hint is not a
   `choice` block, so the gate carries no `choices`.
3. Answer it. An invalid choice is refused and the gate stays open; the reply finalizes it:

   ```bash
   artalized runs answer "$RUN" review --choice maybe          # exit 2, error[invalid_choice]
   artalized runs answer "$RUN" review --message yes --accept  # the run resumes
   artalized runs answer "$RUN" review --message yes --accept  # exit 2, error[already_resolved]
   ```

4. Read the result once the run has completed: `artalized runs output "$RUN"` (add `--json` for
   `{"run_id", "status", "result"}`; the result here is `answer=yes note=`, since `example-hitl` reports the confirmation and its optional `note` input). Before the run ends the verb exits 1
   with `error[not_finished]`.
5. Decide a review gate. A workspace holds one run at a time, so start `example-review` once the
   run above has ended; `gates` lists `gate` with `kind` `review`. Reject once, then approve the
   revised output:

   ```bash
   artalized run example-review --detach
   RUN=$(artalized runs list --json | jq -r '.[0].id')
   artalized runs review "$RUN" gate --reject --feedback "tighten it"
   artalized runs review "$RUN" gate --approve
   artalized runs output "$RUN"        # approved: {"output": "tighten it"}
   ```

   The rejection re-runs `apply_change` with the feedback and re-opens the same review node on a
   later `turn_index`, with the revised output in the gate's `review.in_band_output`.
6. Cancel a run instead of answering it, once the previous run has ended:

   ```bash
   artalized run example-hitl --detach
   RUN=$(artalized runs list --json | jq -r '.[0].id')
   artalized runs cancel "$RUN"        # run cancelled
   artalized runs cancel "$RUN"        # exit 0 again; the run is already terminal, nothing changes
   ```

What each part demonstrates:

- `runs list`: the project's runs across pipelines through one project-wide `runs.list`.
- `runs status --json` `gates`: the waiting gates read through `runs.get` and `hitl.get`, with the
  question, kind and, for a choice gate, the offered `choices`.
- `runs answer` and `runs review`: `hitl.respond.message`, `hitl.respond.accept` and
  `hitl.review.decide`, with the server's error codes printed on refusal.
- `runs cancel` and `runs output`: `runs.cancel` (a terminal run is a no-op) and the `result` of
  `runs.get`.

The tests that stand behind this walkthrough run it against a real server:
`cli/tests/integration/test_runs_gate_verbs_e2e.py`. The reference is [Supervising a run without a
terminal](configuration.md#supervising-a-run-without-a-terminal).

This change is CLI-only and adds no node construct, node type or UI surface, so `demo/pipelines/`,
`demo/scripts/` (`hitl_client.py`, `review_client.py` and `run_control_client.py` remain the
standalone protocol demos), the Flutter fake services, the `reference` pack and `doc/nodes/` carry
nothing for it.

---

## Drive pipelines from a chat assistant: the generated skill (REQ-CLI-032)

**Purpose**: a chat assistant such as Claude Code launches a pipeline, follows it, answers its gate
and reports the result from one generated skill, with no discovery command and no skill per workflow.
The skill embeds the project's pipeline catalog, so a small model picks and launches a pipeline in one
step.

**Topology**: no new node construct. The walkthrough generates the skill in the demo workspace and
then does what the skill tells an assistant to do, against `example-hitl` (`begin -> review ->
report`): it declares one optional external input, `note`, stops at a dialogue gate on `review`, and
reports the confirmation and the note as its output. It runs with no model.

**Walk through** (real stack, `./demo/launch.sh --no-auth`, with `artalized` run from the demo
workspace, which must be a git repository the server has registered as a project):

1. Generate the skill and read the entry for `example-hitl`:

   ```bash
   artalized skill generate
   grep -n 'reference:example-hitl' .claude/skills/artalized/SKILL.md
   ```

   The command prints the file it wrote and the number of pipelines it listed. The line for
   `reference:example-hitl` carries its purpose, `Inputs: note (optional).` and `Can stop at a gate.`;
   a pipeline declaring `user_invocable: false`, such as `example-watchdog-integrate`, is not
   listed. Running the command again leaves the file byte for byte unchanged.
2. Do what the skill says: launch with the input, find the gate, answer it and read the result:

   ```bash
   artalized run reference:example-hitl -d --input note=hello
   RUN=$(artalized runs list --json | jq -r '.[0].id')
   artalized runs status "$RUN" --json | jq '.gates'
   artalized runs answer "$RUN" review --message yes --accept
   artalized runs output "$RUN"        # answer=yes note=hello
   ```

3. Change the catalog and watch the file follow: install or remove a pack in the project (for example
   `artalized-engine install-packs <workspace> --packs <pack>` followed by a server registration, or the
   Packs screen). The server rewrites `.claude/skills/artalized/SKILL.md` with no manual step.
4. Check the file against the live catalog with `artalized doctor`: the `agent-skill` line is `PASS`.
   Change the fingerprint in the file's `catalog-fingerprint` comment (or change the catalog without the
   server regenerating) and run it again: the line is `FAIL`, names the stale fingerprint and the remedy,
   `artalized skill generate`. The check compares fingerprints; it does not diff the file's text.
5. Launch a name that no longer exists, as an assistant holding a stale skill would:

   ```bash
   artalized run reference:no-such-pipeline -d   # exit 2, error[pipeline_not_found] listing the valid references
   ```

What each part demonstrates:

- `artalized skill generate`: the catalog read through `list_pipelines` with `catalog: true`, rendered into
  one skill file with a fingerprint.
- `example-hitl`'s `note` input and gate: the facts the skill lists for each pipeline (external inputs,
  required or optional, and whether it can stop at a gate).
- `artalized doctor`: the fingerprint comparison between the file and the live catalog.
- `pipeline_not_found`: why a stale skill is safe, since every launch goes through `artalized run`.

The reference is [Assistant skill](configuration.md#assistant-skill-artalized-skill-generate) and the
`agent-skill` check in [doctor](doctor.md#agent-skill). The tests behind this walkthrough are
`pipeline/tests/test_agent_skill.py`, `server/tests/test_agent_skill_regeneration.py` and
`cli/tests/test_skill_command.py`.

The pipeline-level `description` and `keywords` fields are not a node construct, so the `reference` pack
gains no pipeline for them; every first-party pipeline now declares both, which the `reference` pack's own
pipelines show (each carries a `description` and `keywords` beside `user_invocable`). The Flutter fake
services and `doc/nodes/` carry nothing for this change.

## Supervise a run: the supervision skill and pipeline (REQ-CLI-035)

**Purpose**: a chat assistant runs one of the project's pipelines under supervision and gets, from one
generated skill, a spend preflight, a live stall report, a classified failure and an end-of-run residue
and token report. The watching costs no tokens: only one small classifier node calls a model, and under
the `mock` profile it is scripted.

**Topology**: `artalized:pipeline-supervisor`, shipped in `packs/artalized`, which `demo/register.sh`
already installs (`DEMO_PACKS` includes `artalized`), so there is no copy under `demo/pipelines/`. No
new node construct. `begin -> snapshot -> preflight -> authorize -> launch -> watch -> evidence ->
classify -> reproduce -> cleanup -> usage -> report`:

- `snapshot` (script): records HEAD, the git status and the override-file hashes that `cleanup`
  compares against.
- `preflight` (script): prints the target's per-stage expected tokens and timeouts and decides whether
  the run needs authorization; a spend ceiling below the first measured stage fails it before `launch`.
- `authorize` (review gate): runs only when `preflight` says authorization is required; skipped for a
  zero-spend target such as this demo's.
- `launch` (script): starts the target through `artalized run -d`.
- `watch` (script): polls the target through the public CLI and ends at the first stall or the
  target's terminal state.
- `evidence` and `classify` (script, then one agent node): run only when the target did not complete;
  `classify` returns exactly one of `driver_or_fixture`, `product`, `environment_or_configuration` or
  `unclassified`.
- `reproduce` (script): runs only for a `product` verdict, once, at zero spend.
- `cleanup`, `usage`, `report` (scripts): end a live target run through `artalized runs cancel`, read
  the per-node tokens from the ledger and assemble the one run output.

**Walk through** (real stack, `./demo/launch.sh --no-auth --no-flutter`): the target is the mock-bound
`reference:example-interactive-agent`, whose first node `converse` ("Greet and ask") pauses at a dialog
nobody answers. A server started from the demo's editable `.venv` needs `ARTALIZED_SANDBOX=disabled` in
its environment, because the supervision stages run the `artalized` command as a sandboxed executable
and a sandbox refuses an editable install.

1. Generate the skill and read it:

   ```bash
   artalized skill generate
   ls .claude/skills/artalized-supervise/SKILL.md
   ```

   The command prints both skill files it wrote. Running `artalized doctor` afterward shows the
   `agent-skill` line as `PASS`.
2. Supervise the target with a short dialog threshold so the demo completes quickly:

   ```bash
   python demo/scripts/supervise_demo.py --no-auth --dialog-threshold 60 --poll-interval 5
   ```

   The script connects to `ws://127.0.0.1:8765` unless told otherwise; a server launched from a git
   worktree listens on the port in that worktree's `.artalized/dev.json`, so add
   `--url ws://127.0.0.1:<port>` there.

   The script triggers the supervisor over the WebSocket on the `mock` profile, the way the Flutter
   client does. `artalized run artalized:pipeline-supervisor` from the project's own git worktree works
   as well, because the supervisor declares `worktree_lock: false` and so does not hold the worktree its
   target needs. After about a minute it prints, from the report the supervision run assembled:

   ```text
   target reference:example-interactive-agent (run <target run id>): stall
   stall: unanswered_dialog on node 'Greet and ask', prompt 'Hello! What is your name?' (unanswered for 63s (threshold 60s))
   classification: unclassified -- Mock: the evidence does not settle the classification.
   preflight:
   stage     expected_tokens  timeout_seconds
   begin     0                none
   converse  0                none
   usage (total 0 tokens):
   3f2a1d6e-9c84-4b2a-8e15-6d70c2f1a9b3 0
   a7c4e2b1-5f38-4d96-b0a2-1e83947c6df0 usage not recorded
   total 0 (excludes a7c4e2b1-5f38-4d96-b0a2-1e83947c6df0: usage not recorded)
   residue clean: True
     action: cancelled run <target run id> through `artalized runs cancel` (exit 0)
   ```

   The stall is reported once the dialog has waited the threshold, within one polling interval of it
   (63 s for a 60 s threshold and a 5 s interval here). `begin` ran and spent nothing, so it reads `0`;
   `converse` was still waiting when the supervision ended the run, so it has no ledger row and reads
   `usage not recorded`, named and left out of the total (the usage lines name nodes by id). The classification is `unclassified` because the
   mock classifier answers deterministically from the evidence; it carries a marker-driven verdict only for
   the scripted `supervision-demo-*` evidence.
3. Confirm the target run really ended: `artalized runs status <target run id> --json` reports it
   `cancelled`, and `artalized runs list` shows no run of the project still waiting.

What each part demonstrates:

- `preflight` and `authorize`: a spend table before anything runs and a stop for authorization, skipped
  here because the mock binding spends nothing.
- `watch`: a stall found through the public API alone: the dialog's `created_at` from `hitl.get` and the
  node's `last_output_at` from `runs.get`.
- `classify`: the one judgment, kept apart from the deterministic stages.
- `cleanup` and `usage`: the target is ended through the CLI, and the per-node tokens come from the
  ledger.

The reference is [Supervision skill and pipeline](configuration.md#supervision-skill-and-pipeline-artalizedpipeline-supervisor);
the public API fields it reads are in [Run supervision fields](server-websocket-api.md#run-supervision-fields).
The tests behind this walkthrough are `pipeline/tests/test_pipeline_supervisor_pack.py`,
`pipeline/tests/test_pipeline_supervisor_scripts.py`, `pipeline/tests/test_pipeline_supervisor_report.py`
and `pipeline/tests/test_agent_skill.py`. No `reference` pack pipeline, Flutter fake service or
`doc/nodes/` change accompanies it, because the supervisor introduces no node construct. The Flutter
client's `Incident` model reads the `budget_consumed` field the public API now serves; the demo's
incidents all record zero or no watchdog attempts, so their budget reads `null`, as the server sends it.

## example-concurrency-key

**Purpose**: Demonstrates a `start` node whose `concurrency_key` counts the lane's cap per thing
the run works on. The lane allows one run at a time under `drop`, so a second
launch for the same item is refused while the first is active, and another item starts at once.

**File**: [packs/reference/pipelines/example-concurrency-key.yaml](../packs/reference/pipelines/example-concurrency-key.yaml)

**Topology**:

```text
[begin:start] --> [hold (script, interactive)]
```

**Nodes**:

- `begin` (`start`) — `concurrency_key: "item:${pipeline.item}"`, `max_concurrent_runs: 1`,
  `on_cap_reached: drop`.
- `hold` (`script`, `interactive: true`) — a confirmation gate that keeps the run, and with it the
  key, active until it is answered.

**What to look for**:

```bash
artalized run example-concurrency-key -d --input item=alpha   # waits at the gate
artalized run example-concurrency-key -d --input item=beta    # another key: starts at once
artalized run example-concurrency-key -d --input item=alpha   # refused
```

The third launch creates no run and prints `error[concurrency_key_held]` with the key
`item:alpha` and the first run's id. Answer the first run's gate
(`artalized runs answer <run-id> hold --message yes --accept`) or cancel the run, and once it has ended the
same launch starts. Launched from a git checkout, neither run takes the checkout's worktree lock:
`artalized worktrees` does not list them.

## Pipeline audit (REQ-PIPELINE-151)

One command reads the recorded history of a pipeline's last runs and shows how each node behaves
over time, whether it behaves consistently and whether it earns its place. It calls no model and
stores nothing: the audit is computed from the run history on every call. It replaces
`artalized pipeline-analytics`, which is removed.

**What is seeded**: `demo/init.sh` (Step 5) runs `demo/scripts/seed_audit_history.py` with
`--pipeline-audit-config fanout-merge.yaml` and `--pipeline-audit-config bounded-retry.yaml`. Each
pipeline is run for real until every node definition has `analytics_min_sample` executions
(default 5), because the audit judges no trend or consistency finding below that. Nothing is
written to the state database by the script; rerunning it triggers nothing once the history
suffices.

- `fanout-merge`: the three `assess` branches share the workspace and overlap in time, which is the
  input of the overlap-versus-solo failure comparison.
- `bounded-retry`: `prepare` and `validate` run as `#attempt1..3` attempts, which the audit groups
  under one node while still listing each attempt.

**What to look for**:

```bash
artalized pipeline-audit fanout-merge
artalized pipeline-audit bounded-retry --last 10
artalized pipeline-audit fanout-merge --json
```

- Trend: per node, the cost, token, duration, failure, retry, watchdog-repair and skip rates over
  the runs, ordered by time and by pack revision; a shift that coincides with a pack revision
  change is marked.
- Inconsistency findings: the same definition and inputs ending in a different status or output, a
  failure that passed on a retry, and a failure rate markedly higher under overlap; each names the
  node-run and run ids it rests on.
- No-earn-place findings: a node that never executed, a node that completed without changing the
  workspace whose output nothing reads, and an agent node whose output barely varies.
- Too few runs: a node below `analytics_min_sample` executions is listed as `too_few_runs` and not
  judged (a never-executed node is still flagged).
- Suspects: every finding in one ranked list (inconsistency before no-earn-place, then by the
  executions it rests on, then by recorded cost), the input of the paid deep audit.
- Workspace-change fields: each execution records `files_changed`, `commits_made` and an
  attribution of `attributed`, `not_attributable` (another execution wrote the same worktree at
  the same time) or `unknown` (not a git repository, or recorded before the fields existed). The
  engine records them on the real runs; the demo scripts are plain `echo` nodes, so the seeded
  executions change nothing and a "completed without changing the workspace" finding appears only
  for an `attributed` execution, never an `unknown` or `not_attributable` one.
- `--json` prints the server's `pipeline_audit` reply. No model is called by any of this.

**In the client**: open a pipeline in the editor, or one of its runs in the monitor, and choose the
pipeline audit. Pick the last N runs or a time window, unfold a node for its trends, and follow a
finding to its runs and executions. The offline demo's `deep-audit-target` has 8 finished runs with
ranked suspects; its "Last 24 hours" window shows the message for too few runs.

Reference pack: no new node construct is introduced, so no `reference` pipeline is added.

---

## example-recommended-default

**Purpose**: Demonstrates a gate that carries a recommended default answer. A script gate states
its recommendation in `request.json`, an interactive agent states one on its first `human_input`
turn and none on its second, so the three cases a supervisor meets are all in one run.

**File**: `example-recommended-default.yaml`, [packs/reference/pipelines/example-recommended-default.yaml](../packs/reference/pipelines/example-recommended-default.yaml)

**Topology**:

```text
[begin:start] --> [pick (script, interactive)] --> [ask (agent, interactive)] --> [report:script]
```

**Nodes**:

- `pick` (`script`, `interactive: true`) — a choice gate whose `request.json` carries
  `recommended: "staging"` and a `recommended_reason` next to its `choices`.
- `ask` (`agent`, `interactive: true`) — runs the `example-recommended-ask` mock workflow, which
  calls `human_input` twice: the first turn passes `recommended` and `recommended_reason`, the second
  passes neither.
- `report` (`script`) — echoes the chosen target and the agent's summary as the run's output.

**What to look for**:

```bash
artalized run example-recommended-default -d
artalized runs status <run-id> --json                  # the `pick` gate reports recommended {value, reason}
artalized runs answer <run-id> pick --recommended      # answers "staging" and the run moves on
artalized runs status <run-id> --json                  # the `ask` gate's first turn reports eu-west
artalized runs answer <run-id> ask --message eu-west --accept
artalized runs answer <run-id> ask --recommended       # second turn: error[no_recommended_default]
```

A gate with no recommendation, such as `example-hitl`'s `review` gate, has no `recommended` key in
the status output. A recommended value outside a gate's offered choices is dropped with a warning
rather than stored, so the key never names an answer the gate would refuse.

---

## Check for updates and server upgrade (REQ-PLATFORM-081)

**Purpose**: Shows how a user learns that a newer server exists and how to install it, with and
without the client.

The demo server is not a registered service and runs from a checkout. So it can never upgrade
itself, and the client's dialog shows the manual steps for it. The upgrade itself is shown by the
fake services of the client's offline demo (see [the client's demo surface](#the-clients-demo-surface)),
which install nothing.

**On the demo server**: start it with `./demo/launch.sh` (add `--no-auth --no-flutter` without a
client), then run this from the repository root:

```bash
artalized server status
```

**What to look for**:

- The line `Server version <version> (checkout).`, then one of three answers: the newest version on
  the package index with its public API major, `No newer server version is available.`, or
  `Update check unavailable` and the reason.
- When a newer version exists or the check is unavailable, the steps `Update the checkout at <path>.`
  and `artalized server restart`.
- Stop the server and run the command again: it gives the same answer without a server.
- Add `"update_check": false` to `.artalized/server.json`, or create that file with
  `{"update_check": false}`, and run it again: it says that the check is switched off and sends no
  request. Undo the change afterward.
- **Check for updates** in the settings of a connected client shows the same answer for the server
  and offers no server upgrade.

On a machine with a registered Artalized service, `artalized server status` describes that service
instead of the demo server.

**The upgrade in the client's offline demo**: the fakes cover a newer client, a newer server, active
runs that need a confirmation, a failed upgrade and a server too old to answer the check.

To try a real upgrade, use a server installed from a package index and registered with `artalized
server install`; see
[Upgrading the server from the client](installation.md#upgrading-the-server-from-the-client).

No node construct is added, so `demo/pipelines/`, `demo/scripts/`, the `reference` pack and
`doc/nodes/` carry nothing for it.

---

## Approve a project's tool folder (REQ-BUG-043)

**Purpose**: Shows a step that fails because its tool is installed in the home folder, the hint that
names the folder, the approval that makes the step pass, and the withdrawal. See
[Tool folders of a project](configuration.md#tool-folders-of-a-project-artalized-project-tools) for
the full behavior and [The tool folder grant](design.md#the-tool-folder-grant) for the design.

**Pipeline**: `hello-tool`, one no-LLM `script` node that runs a command by name. You create it below
in a pack of the demo's [personal pack source](#a-personal-pack-source), because it fails on purpose
until you approve a folder on your own machine.

```text
[begin] ──► [hello]
```

**Prepare**: run this from the repository root, on the machine the demo server runs on.

1. Create a stand-in tool in your home folder:

   ```bash
   mkdir -p ~/demo-tools/bin
   cat > ~/demo-tools/bin/hello-tool <<'EOF'
   #!/bin/sh
   echo "hello from $0"
   EOF
   chmod +x ~/demo-tools/bin/hello-tool
   ```

2. Create the pack with the pipeline:

   ```bash
   mkdir -p /tmp/artalized-demo-personal-packs/demo-tools/pipelines
   cd /tmp/artalized-demo-personal-packs/demo-tools
   cat > manifest.json <<'EOF'
   {"name": "demo-tools", "version": "0.1.0", "description": "Runs a tool from the home folder"}
   EOF
   cat > pipelines/hello-tool.yaml <<'EOF'
   pipeline:
     id: hello-tool
     description: Run a tool that is installed in the home folder.
     keywords:
       - tool folder
     nodes:
       begin:
         uuid: 5f0b1c52-6a0e-4c1e-9d0f-3d6a2b7c8e11
         type: start
         run_lane: main
       hello:
         uuid: 8a4d2e63-1b7f-4f5a-8c21-9e0b3c4d5f22
         type: script
         script: hello-tool
         input:
           upstream_output: "${nodes.begin.output}"
   EOF
   cd -
   ```

3. Start the demo server with the tool on its `PATH`. Without that the server does not find the tool
   either, and the failure carries no hint. The server reads the personal packs when it starts, so
   start it after step 2:

   ```bash
   PATH="$HOME/demo-tools/bin:$PATH" ./demo/launch.sh --no-auth --no-flutter
   ```

4. Go to the demo workspace, from where the CLI finds the demo server:

   ```bash
   cd "$(python3 -c "import json; print(json.load(open('.artalized/dev.json'))['workspace_path'])")"
   ```

**Walk through it**:

1. Run the pipeline. The tool works in your terminal, but the step fails:

   ```bash
   ~/demo-tools/bin/hello-tool        # hello from /home/you/demo-tools/bin/hello-tool
   artalized run demo-tools:hello-tool
   ```

   The failure starts with `Script node 'hello' exited with code 127:` and a hint that names
   `hello-tool`, the folder `~/demo-tools/bin` and the command to approve it. The step's own output,
   `/bin/sh: 1: hello-tool: not found`, comes after the hint.
2. Run the command from the hint. It has this form, with full paths:

   ```bash
   artalized project tools approve --project <workspace> /home/you/demo-tools/bin
   artalized project tools list
   ```

3. Run the pipeline again, with no server restart. It completes, and the step's output is
   `hello from /home/you/demo-tools/bin/hello-tool`:

   ```bash
   artalized run demo-tools:hello-tool
   ```

4. Withdraw the approval and run it once more. The step fails as in step 1, again with no restart:

   ```bash
   artalized project tools revoke ~/demo-tools/bin
   artalized run demo-tools:hello-tool
   ```

**What to look for**:

- The step sees the folder at the same path as on the host, read-only, and nothing else in your home
  folder.
- `artalized project tools approve ~` and `artalized project tools approve ~/.ssh` are both refused
  with `error[folder_refused]` and the reason.
- Approve the folder again, rename `~/demo-tools`, and run `artalized project tools list`: the folder is
  marked as missing. Run the pipeline again: the step fails because its tool is gone, and the failure
  has a warning that names the folder and says that it is missing.

**Clean up**: withdraw the approval if you gave it again, then remove `~/demo-tools` and
`/tmp/artalized-demo-personal-packs/demo-tools`. The pipeline disappears at the next server start.

No node construct is added, so `demo/pipelines/`, `demo/scripts/`, the `reference` pack and
`doc/nodes/` carry nothing for it.

## Bring several branches together (REQ-PACK-025)

`git-ops:integrate` merges several branches on a separate integration branch, tests after each
merge and changes the target only after you approve. It needs the `git-ops` release that carries
the pipeline.

1. Commit the test list to the target branch as `.artalized/integrate.json`:

   ```json
   {"tests": [{"name": "engine", "command": "cd pipeline && uv run pytest", "paths": ["pipeline/**"]}]}
   ```

   If `uv` lives in your home folder, run `artalized project tools approve` first.
2. Run the pipeline with `check_only` on. It reports which branches collide and the merge order.
3. Run it with `resolve: off`, including a branch that conflicts. That branch is set aside and the
   others merge.
4. Run it with `resolve: agent`. The report shows every change the agent made as its own diff.
   Agent steps need the `oauth_session` grant for the pack when you use a subscription login.
5. Approve to fast-forward the target, then choose whether to push.
