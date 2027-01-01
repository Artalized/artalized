# Design

---

## System Overview

Artalized is a two-layer system. The platform layer owns execution infrastructure; frameworks
provide pluggable workflow implementations. The two layers interact only through a deployment step
and a shared contract file — neither needs to know about the other's internals.

---

## Layers

### Platform layer (Artalized)

Owns orchestration, lifecycle, and supervision. Has no knowledge of what AI agents do inside a
pipeline node.

- **Pipeline engine** — reads declarative YAML pipeline configs and invokes the AI tool CLI for
  each node. Deterministic orchestration wrapping non-deterministic AI workers. Persists state to
  SQLite (`~/.artalized/state.db`).
- **Artalized server** — always-on service managing pipeline registration, scheduling, watchdog
  triggering, and human-in-the-loop item routing.
- **CLI / UI client** — supervision and interaction layer. The CLI covers the same surface as the
  UI and is simpler to build first; the UI is an optional layer on top of the same server API.
- **Marketplace catalog** — an independent, self-service discovery index for packs and add-ons
  (`catalog/`). Metadata only, and never consulted while installing — a workspace's own
  declaration already carries the origin and digest an install needs. See
  [doc/catalog.md](catalog.md).

### Framework layer (pluggable)

Owns the agent logic for each pipeline node. Frameworks are deployed independently from Artalized. Artalized is
framework-agnostic.

- Each framework ships its own workflows (e.g., `.claude/workflows/implement.md`) — the LLM
  instruction files the AI tool executes at each node
- Artalized ships a **pack** for each supported framework — the metadata Artalized needs to
  orchestrate that framework's nodes

---

## Vocabulary

| Term | Meaning |
|---|---|
| **Node** | One execution unit in a pipeline DAG |
| **Agent** | The LLM-backed node type in a pipeline DAG that executes AI instructions; declared as `type: agent` in pipeline YAML |
| **Contract** | Metadata file describing a node's input/output (`contract.json`) |
| **Workflow** | The LLM instruction file the AI tool executes at an agent node; canonical name `agent.md`, tool-agnostic and lives in the AI tool's own directory (e.g. `.claude/workflows/<name>/agent.md`) |
| **Pack** | A self-contained bundle of Artalized-facing metadata for one framework (`packs/<pack>/`): manifest, contracts, pipelines, and reusable prefab definitions. A workspace holds packs it authors itself under `.artalized/packs/` (never touched by install, deploy or prune), packs it references by path from a local checkout of the repository that holds them (read in place, never copied, REQ-PLATFORM-070) and packs fetched from a declared origin under `.artalized/packs-fetched/` (wiped and re-copied on every install); a first-party pack ships with the platform and resolves from `<artalized-root>/packs/` with no install at all (REQ-PLATFORM-031, REQ-PLATFORM-036). Retired synonym: "workflow pack" — not to be used for this concept in new prose. |
| **Prefab** | A reusable node definition. Pack-owned (addressed as `<pack>:nodes/<node>`, resolved from the workspace's authored or fetched directory or from the platform pack source) or user-owned (target-authored at top-level `.artalized/nodes/`) — same concept, different origin. A pipeline references a prefab by name to instance it; instances may override specific fields locally. Updating a prefab propagates to every instance on the next run. |

---

## Packs

A pack is Artalized's knowledge of a specific framework's shape. It lives under
`packs/<name>/` in the Artalized repo and is deployed to target workspaces alongside the
framework's workflows.

The pack format described in this section is licensed under the Apache License, Version 2.0, like
the rest of Artalized -- see the root [`LICENSE`](../LICENSE). A third-party pack author
may build against it freely, under the same terms.

**Source structure in Artalized:**
```
packs/example-framework/
├── manifest.json              # name, version, platform compatibility, ai_tool, line_of_work (optional)
├── capabilities.json          # client-facing capabilities this pack serves (optional)
├── contracts/
│   ├── implement.json         # input, output, optional model hint
│   ├── review.json
│   └── test.json
├── nodes/                     # reusable prefab definitions (REQ-PLATFORM-006)
│   ├── npm-build.yaml
│   └── lint.yaml
├── scripts/                   # executables, including capability handlers
│   └── branch-graph.py
└── pipelines/
    ├── development.yaml       # DAG pipeline (REQ-PIPELINE-005): nodes map, input: expression maps
    └── brainstorm.yaml
```

**Deployed structure in a target workspace** (fetched packs only — a first-party pack is never
copied here and is read from `<artalized-root>/packs/<pack>/` instead, and a workspace-authored
pack lives in the sibling `packs/` namespace below, under the same `<pack>:…` address either way):
```
.artalized/
├── packs/                   # authored namespace — workspace-owned; install/deploy/prune never touch it
│   └── my-workflow/            # hand-maintained by this workspace
│       ├── manifest.json
│       └── pipelines/
│           └── deploy.yaml
├── packs-fetched/            # fetched namespace — one subtree per installed third-party pack
│   └── example-framework/     # pack-deployed (gitignored, overwritten on redeploy)
│       ├── manifest.json
│       ├── nodes/
│       │   ├── implement/
│       │   │   └── contract.json
│       │   └── review/
│       │       └── contract.json
│       └── pipelines/
│           └── development.yaml
├── dependencies.json          # committed declaration; a `packs` entry with `checkout` references a pack
│                              # in a local checkout OUTSIDE this tree (see "Referenced packs" below)
├── nodes/                     # user-owned namespace — target-authored, deploy never touches
│   └── my-custom-node/
│       └── contract.json
└── pipelines/                 # user-owned namespace — target-authored
    └── my-pipeline.yaml

.claude/
└── workflows/
    ├── implement.md           # deployed by the framework, not Artalized
    ├── review.md
    └── test.md
```

The pipeline engine reads from four locations: the workspace's authored packs, the local
checkouts of the packs it references, its fetched packs, and the running platform's own pack source
(`<artalized-root>/packs/`), which is where the packs Artalized ships resolve from (REQ-PLATFORM-031
amendment, REQ-PLATFORM-036, REQ-PLATFORM-070). It never reads `.claude/workflows/` — it only passes
the workflow path as an argument to the AI tool CLI.

The four locations are layered **per file**, authored first, then referenced, then fetched, then
platform: an authored file wins over a same-named referenced, fetched or platform file, a referenced
file wins over a fetched or platform one, and a fetched file wins over a platform one, while every
other file of the same pack still resolves from whichever layer provides it. All four are
addressed identically — a pack file is named by its pack address, `<pack-name>:
<relative-path>`, wherever an address is stored or passed around (registry rows, a pipeline's
`script:` reference, the pack-provenance prefix) — so only the *read* is layered, and the address
survives a change to the authored location's configuration or a platform upgrade.

Only the read, and only through the pack-address channel. The platform layer is **read-only
through the server**: the pipeline editor opens a first-party pack's pipeline, but saving it back
through its pack address is refused, because a first-party pack holds no workspace-owned copy for
the write to land in — the save is refused with the pack named, and the operator either copies the
pipeline into `.artalized/pipelines/` to own it outright, or writes directly to the file's path
under `.artalized/packs/<pack>/` to author a per-file override there instead.

A pack's contracts, mock workflows and binding profiles (`contracts/`, `mock-workflows/`,
`bindings/`) resolve through this exact same per-pack, per-file layering — `<pack-name>:<name>`
addresses the named pack's own copy directly (REQ-PLATFORM-046), the same mechanism `nodes/`,
`pipelines/` and `scripts/` already use. Two packs shipping the same filename in one of these
directories therefore install and resolve side by side, each through its own pack address, with
nothing to collide: no ownership record is kept, and no install is ever refused on the grounds
that another pack ships the same filename (this supersedes the REQ-PLATFORM-031 AC-008 refusal
and the ownership index it relied on, both retired by REQ-PLATFORM-046).

An unqualified `contract: <name>` (or binding `resolve:` key of the same shape) resolves
implicitly against the *declaring pipeline's own pack* — a single-pack pipeline needs no edit,
and a node may still name a contract from another pack explicitly by qualifying it.

`.artalized/contracts/`, `.artalized/mock-workflows/` and `.artalized/bindings/` remain as a flat,
pack-agnostic **operator override** layer only: an install neither writes to nor reads from it. A
file an operator places there by bare filename overrides the pack-shipped artifact of that name
for *every* pack that ships one — the one deliberate way a workspace-level file shadows a pack
artifact.

**Namespace isolation (REQ-PLATFORM-001 amendment, REQ-PLATFORM-031 amendment, REQ-PLATFORM-036
amendment):**

- Fetched (third-party) pack content deploys exclusively under
  `.artalized/packs-fetched/<pack-name>/`, wiped and re-copied on every install. A workspace's own
  authored packs live in the separate `.artalized/packs/<pack-name>/` namespace instead — a
  directory install, deploy and prune never write to or delete, configurable per workspace via
  `ARTALIZED_AUTHORED_PACK_SOURCE`. A pack the platform ships is never deployed into either
  workspace directory at all: it resolves from the platform pack source, so its content always
  matches the running platform instead of being a copy that drifts until someone reinstalls it.
  Every pack under `.artalized/packs-fetched/` is therefore third-party and independently
  versioned, with no exception; a name is refused if it would occupy more than one of the
  referenced, fetched and platform layers at once.
- **Referenced packs (REQ-PLATFORM-070):** a pack developed in its own repository is referenced,
  never copied. A `packs` entry in the committed `.artalized/dependencies.json` carries `name`,
  `git` (the repository URL), `ref` (the full 40-character commit SHA the workspace is tested
  against) and `checkout` (the local path of the repository root, absolute or relative to the
  workspace); the `checkout` key is what marks the entry referenced rather than fetched. The
  engine and the server read the pack straight from that checkout, so an edit there takes effect
  on the next run and is committed in that repository; no install, deploy, prune or vendor copies
  it, writes into it or deletes it, and nothing of it appears under `.artalized/packs-fetched/`.
  The pack directory inside the checkout is located by the fetched-tree rule (`manifest.json` at
  the root, or inside a single top-level directory, ignoring dot directories such as `.git`).
  Startup refuses a missing checkout, naming the repository URL and the `git clone` plus
  `git checkout` command, and refuses a name that two sources declare (two referenced entries, or
  a referenced entry and a fetched or platform pack), naming both. A checkout whose `HEAD` commit
  differs from `ref` starts with a warning naming both revisions; uncommitted edits in it produce
  none. `ARTALIZED_AUTHORED_PACK_SOURCE` keeps overriding the workspace's own authored location,
  which still outranks the referenced layer per file. `scripts/checkout-referenced-packs.py` reads
  the declaration and clones each repository at its `ref`; CI and `scripts/dev-setup.sh` both run
  it, so the repository list lives in the declaration alone.
- Two packs with a node of the same bare name coexist without collision because each occupies its
  own pack subtree, in whichever location resolves it.
- A sandboxed extension whose script resolved from the platform, or from a referenced pack's
  checkout, receives a read-only bind scoped to that pack's directory alone — never a sibling pack,
  and never the tree holding them. An `agent` node whose bundle resolves from such a pack receives
  the same single-directory read-only grant (see
  [The own-pack read grant](#the-own-pack-read-grant)).
- User-authored content lives at the top level: `.artalized/nodes/<node>/contract.json` and
  `.artalized/pipelines/*.yaml`. The deploy mechanism never writes into or deletes these paths.
- A pipeline config references a node via qualified syntax. Bare `<node-name>` resolves in the
  user-owned namespace; `<pack-name>:<node-name>` resolves in the pack-owned namespace. The two
  reference forms address distinct identifiers — no shadowing, no fallback.
- A pipeline whose node reference cannot be resolved in the namespace implied by its syntax is
  rejected at startup with an actionable error.

### Lines of work

A pack may declare in `manifest.json` how the runs of its pipelines group into **lines of work**:
the unit a user tracks (for the SDLC, one requirement) as it moves through several stage
pipelines. The platform never learns the pack's concept; it reads this declaration, groups
persisted runs, and serves the result through the public `lines.list` query (see
[server-websocket-api.md](server-websocket-api.md#lines-of-work-lineslist)).

```json
"line_of_work": {
  "key": {"from": "input", "name": "tag", "pattern": "^(REQ-[A-Z]+-\\d+)"},
  "key_overrides": {"acme-test": {"from": "context", "name": "branch"}},
  "stages": [{"name": "implement", "pipelines": ["acme-implement"]}],
  "edges": {"from": "workspace_file", "path": "requirements/*/{key}.md", "field": "depends-on"}
}
```

- `key`: where a run's line key comes from. `from: input` reads a run input persisted in the
  run's `trigger_metadata`; `from: context` reads an invocation-context field (`branch`,
  `worktree`, `cwd`, `repo_root`). `pattern` is an optional regex whose first capture group
  normalizes the value (for example a slugged tag to a bare id).
- `key_overrides`: a per-stage-pipeline `key` replacing the pack-wide default.
- `stages`: the ordered stages, each naming the pack pipelines that belong to it.
- `edges`: optional dependency edges between lines, from a run input (`from: input`, `name`) or
  from workspace-file frontmatter (`from: workspace_file`, `path` containing `{key}`, `field`).
  The server reads the file itself; no pack code runs.

A malformed declaration fails pack installation (and every first-party manifest is asserted
valid) with an error naming the pack and the offending field: an unknown key source, an unknown
context field, a pattern that does not compile or has no capture group, a duplicate stage name,
a pipeline named in two stages, a stage naming a pipeline the pack does not ship, a
`key_overrides` entry for a pipeline in no stage, an unknown edge source, or a `workspace_file`
path that lacks `{key}`, is absolute or contains `..`.

Fallback: a run whose pipeline is in no stage, whose pack declares no line of work, or whose key
cannot be resolved is its own single-run line (`run:<run_id>`), so the query covers every run.

### Client-facing capabilities

A pack can serve its own logic to clients, not only to pipelines. It declares named
*capabilities* in `capabilities.json` at the pack root; clients invoke them through the generic
`pack.query` / `pack.subscribe` verbs described in
[the server WebSocket API](server-websocket-api.md). No verb is registered per capability, so a
pack adds one without any engine or server change.

```json
{
  "capabilities": [
    {
      "name": "branch-graph",
      "kind": "query",
      "description": "The workspace's local branches and their tips.",
      "handler": { "type": "script", "path": "scripts/branch-graph.py" }
    },
    {
      "name": "branch-graph-live",
      "kind": "subscribe",
      "handler": { "type": "script", "path": "scripts/branch-graph.py" },
      "watch": { "type": "git.refs" }
    }
  ]
}
```

- `kind` is `query` (request/response) or `subscribe` (initial snapshot then watch-driven
  updates). A `subscribe` capability must declare a `watch`; a `query` capability must not.
- `handler` is either `{"type": "script", "path": "<pack-relative path>"}` or
  `{"type": "agent", "contract": "<contract name>"}`. An agent handler resolves through a
  binding the pack ships at `bindings/<capability>.default.binding.yaml`, keyed by the
  capability name exactly as a pipeline binding is keyed by a pipeline id — the same tier, no
  new wiring concept.
- `watch` is `{"type": "fs.change", "path": "<workspace-relative glob>"}` or
  `{"type": "git.refs"}`. The pack declares what to watch; the server decides when it changed
  and invokes the handler once per detected change, sharing the result across every subscriber.
  Because that one result serves every subscriber, a `subscribe` capability is parameterless:
  its handler is invoked with an empty parameter object for the snapshot and for every update
  alike. A capability that needs parameters is a `query` one.

A handler reads its parameters as a JSON object on stdin, writes its JSON result to stdout, and
runs with the workspace root as its working directory. Stderr is diagnostics and never part of
the result; a non-zero exit means the capability could not be served.

Pack handlers are untrusted code that may run for their whole budget, so every blocking call the
server makes on a pack's behalf -- handler invocations for both verbs, and the filesystem walks a
declared watch implies -- runs on capacity dedicated to pack work, held apart from the pool the
platform's own polling and store reads use. No amount of in-flight pack code can delay
`run_state_changed`, `node.output_chunk` or `incident_created` for the clients depending on them.

Declarations are validated when the pack is installed, and the gate checks everything a handler
needs in order to run: a script handler must exist and be executable, an agent handler must
ship both its contract and its binding. A pack that fails the gate is refused before anything
is written, so a workspace never holds a capability a client can address but the platform
cannot serve.

---

## Prefabs

A prefab is a reusable node definition. Pack-shipped prefabs and target-authored prefabs in
`.artalized/extended/` are the same concept, differing only by filesystem origin. A pipeline
references a prefab by name to instance it; one source definition drives any number of
pipeline instances.

**Source definition** (same structure for pack or extended):
```yaml
# .artalized/nodes/npm-build/node.yaml
type: script
command: "npm run build"
```

**Pipeline instance:**
```yaml
# example-framework:pipelines/development.yaml
pipeline:
  id: development
  pack: example-framework
  variables:
    source: "src/"
  nodes:
    build_ci:
      prefab: example-framework:npm-build         # pack-owned: <pack>:<node>
      input:
        source: "${pipeline.source}"

    build_prod:
      prefab: example-framework:npm-build         # same prefab, different instance
      command: "npm run build --prod"      # per-instance override
      input:
        upstream_output: "${nodes.build_ci.output}"

    build_experimental:
      prefab: custom-build                 # user-owned: bare name
      command: "make experimental"         # per-instance override
      input:
        upstream_output: "${nodes.build_ci.output}"
```

**Key properties:**

- **`prefab` is not a node type** — it is a reference mechanism. The instanced node's actual
  execution type (e.g., `script` or `agent`) is inherited from the prefab definition.
- **Per-instance overrides** are allowed. An instance may override any field of the referenced
  prefab locally. Unspecified fields inherit from the definition.
- **Propagation**: updating a source prefab changes the behavior of every instance on the next
  run — no per-pipeline edits needed.
- **Partitioned namespaces** (REQ-PLATFORM-001 amendment): bare `<node>` references resolve to
  `.artalized/nodes/<node>/` (user-owned); `<pack-name>:<node>` references resolve through
  the pack's authored, fetched or platform layer (pack-owned). The two reference forms are
  distinct identifiers, so a user node and a pack node sharing a bare name coexist without
  collision.

Relationship to other reuse primitives:

| Primitive | Granularity | Use case |
|---|---|---|
| **Prefab** | Single node | Shared, parameterized one-step operation (e.g., build, lint) |
| **Nested pipeline** | Full sub-pipeline | Multi-stage reusable sub-workflow (REQ-PIPELINE-010) |

---

## Node Contract

Each `contract.json` is the metadata file for a single pipeline node. It declares the
node's logical data slot names and optional model hint:

```json
{
  "input": "commit_diff",
  "output": "git_commits",
  "model": "sonnet"
}
```

- `input` — the parameter name the contract's implementation receives. A node wiring this
  contract must supply its value under that exact key in its pipeline-YAML `input:` map; the
  engine refuses the pipeline at startup when a wired node's `input:` map omits the declared
  key. A contract that declares no `input` name keeps resolving through the conventional
  `upstream_output` key, so a single-input node needs no `input` declaration at all.
- `output` — logical slot name(s) for data the node produces; either field may be absent.
- `model` — optional hint to the engine for which model to use within the configured AI tool

The AI tool itself (e.g., `claude`) is never named on the node. It comes from the resolved
binding when the binding declares one, and from the pack manifest's `ai_tool` (see
[Packs](#packs)) otherwise — whether because the pipeline ships no binding profile at all, or
because the profile it ships exists only to carry some other value (e.g. `streaming`) and simply
omits `ai_tool`. A node names only its contract:

```yaml
# example-framework:pipelines/development.yaml
pipeline:
  id: development
  pack: example-framework
  variables:
    requirement_file: "requirements/pipeline/REQ-PIPELINE-028.md"
  nodes:
    implement:
      type: agent
      contract: implement                       # resolved through the active binding
      input:
        requirement_file: "${pipeline.requirement_file}"
    review:
      type: agent
      contract: review
      input:
        commit_diff: "${nodes.implement.output}"          # matches review's declared input
    test:
      type: agent
      contract: test
      input:
        upstream_output: "${nodes.review.output}"          # test declares no input name
```

Edges are declared inbound: each node's `input:` map wires named parameters to
`${...}` expressions. The engine extracts `${nodes.<id>.<key>}` tokens from those
expressions to derive DAG edges and determines execution order via topological sort.
Entry nodes have an empty (or absent) `input:` map. `agent_router` branching is expressed
by downstream consumers referencing `${nodes.<agent_router_node>.<branch_key>}` — the agent_router
node itself carries no `branches` map. See REQ-PIPELINE-005 and REQ-PIPELINE-028 for
the full schema.

An `input:` map value may also take the object form `{from: "${...}", when: "<expr>"}` instead of
a plain string — a **deterministic edge condition**; see [Deterministic edge
conditions](#deterministic-edge-conditions) below. And a node may declare a `retry:` block that
introduces a bounded, declared back-edge to an ancestor node — the one deliberate exception to
this DAG's acyclicity; see [Bounded retry](#bounded-retry) below. Neither construct changes how
an ordinary, unconditional edge is derived or ordered.

> **Note on examples**: every node accepts an editor-managed sibling `uuid:` v4
> field that is omitted from the YAML examples in this document for brevity.
> See "Node identity" below for the schema rule.

### Node identity

REQ-PIPELINE-029 splits node identity into two fields with different
lifetimes:

- **Short ID** — the dict key under `nodes:`. Author-chosen, lower-snake-case,
  must match `^[a-z][a-z0-9_]*$` and be at most 64 characters. The short ID is
  what authors type in `${nodes.<id>.<channel>}` expressions and what the run
  monitor displays. It MAY change between runs (rename in YAML).
- **`uuid:` sibling** — an editor-managed v4 UUID written as a sibling field
  on the node body. It is the engine's persistent storage key for SQLite run
  state, `node_runs` rows, and `node_run_state_changed` events. The UUID is
  immutable across runs.

```yaml
nodes:
  build:                                         # short ID — author-facing
    uuid: 55555555-5555-4555-8555-555555555555   # editor-managed identity
    type: agent
    contract: implement
```

Registration enforces:

- The short ID must match the format above; the UUID-as-dict-key form used
  before REQ-PIPELINE-029 is rejected with a structured error.
- Short IDs must be unique within one pipeline.
- The reserved words `pipeline`, `nodes`, `item`, `start`, and `end` are
  rejected as short IDs (they conflict with the variable-scope grammar).

Nodes without an explicit `uuid:` sibling use the short ID as the storage key
(legacy / hand-authored YAML). Renaming such a node IS a destructive change
because the storage key moves with it. Omitting `uuid:` on an `agent`
or `agent_router` node also emits a non-fatal startup
warning to stderr, surfacing this fallback instead of leaving it silent.

#### Why the split

The persisted storage key is decoupled from the author-facing identifier so
that renaming a node in YAML — a high-frequency authoring action — does not
invalidate persisted state (variables, node-run history, in-flight runs).
Run 1 records output under the UUID; renaming the short ID between runs
leaves Run 2 able to resume because the engine joins on the UUID. The short
ID is carried alongside on writes (`node_runs.short_id`,
`engine_node_executions.short_id`) so the monitor UI and event payloads can
display the author-friendly label without re-parsing YAML.

### Variable scope model

The pipeline YAML supports a three-tier variable scope for `${...}` interpolation inside
any node's `input:` map (REQ-PIPELINE-028):

| Scope | Syntax | When resolved |
|---|---|---|
| Pipeline constants | `${pipeline.<key>}` | Declared in top-level `variables:` block; immutable per run |
| Node outputs | `${nodes.<id>.<key>}` | Read from the run-scoped variable store after the upstream node completes |
| Fan-out item | `${item.<key>}` | Available only inside a `fan_out` branch; holds the per-iteration value |

Registration validates that every `${...}` reference resolves to a declared key or
upstream node output (Fail Fast). At runtime the engine resolves all expressions in a
node's `input:` map before invocation and writes the resolved values to the SQLite
`run_variables` table — keyed by `(run_id, scope, key)`, under the `nodes.<id>.input`
scope with a `<param>` key — via the state store's `set_variable` / `get_variable` /
`list_variables` accessors (AC-005).

#### Sub-run variable namespaces

The `run_id` component of a `run_variables` key is a **variable-scope key**, not
always a run identifier. A subpipeline invoked by a `pipeline` node executes under
the invoking run's `run_id` — it is part of the same run — but writes its variables
under a namespace qualified by the invocation node's storage key
(`<run_id>/<invocation_key>`, composing once per nesting level). Without the
qualifier, a node id present on both sides of the boundary would read or overwrite
the other side's values.

That qualifier is not derivable from a `node_runs` row's other fields, so the
engine persists it as `node_runs.variable_scope` and every consumer addresses a
node's variables through it: the server's `runs.get` reads resolved inputs under
that scope, and the engine hands the same value to a spawned MCP as
`ARTALIZED_VARIABLE_SCOPE`. Every row the engine writes names its scope
explicitly — for a node of the triggered pipeline the scope simply equals the
`run_id`.

The same field is the public **boundary-membership discriminator**
(REQ-PIPELINE-030 AC-010): **`variable_scope == run_id` means "this node belongs
to the invoking pipeline's own DAG"**, anything else means "this node ran inside
a subpipeline". Which side a consumer must care about follows from how it
addresses the row:

- **Mapping a DAG node id back to a node run** — the `runs.dag` state overlay,
  the monitor's live DAG repaint driven by `node_run_state_changed`, per-node
  actions, and the per-node detail a client renders from `runs.get` (status
  timeline, resolved inputs, outputs) — **must** apply the predicate. A node id
  may legitimately appear on both sides of the boundary, and a sub-run starts
  later, so an unfiltered "latest row wins" resolves the wrong side.
- **Addressing a node run by its id** — output streams, chat threads, HITL
  history, a run's "currently executing node" — must **not** filter: a
  subpipeline's node runs belong to the run and are legitimately addressable.
  That is why a per-node action falls back to a sub-scoped row when the invoking
  pipeline has none of its own (a HITL node inside a subpipeline has only that
  row).

**The predicate belongs to the consumer, not the emitter.** All three
node-addressed push channels — `node.output_chunk`, `node_run_state_changed` and
`hitl.pending` — are broadcast for every node run of the run and carry
`variable_scope` as a tag, because a single frame serves consumers of both kinds
above. Filtering a channel at the source serves whichever consumer is loudest by
destroying information the rest cannot recover: dropping the sub-scoped state
push leaves a subpipeline HITL node's thread unable to ever reach a terminal
status, and erases node progress from `artalized run` for all work executing inside a
subpipeline. So each consumer applies the rule for how it addresses the row —
the monitor's DAG overlay, live output buffer and pending-item map gate on
`variable_scope`; a thread view, which resolves the node run it displays and
then matches on `node_run_id`, expresses the same rule against an id it already
holds.

Two properties make that survivable in a consumer, and both are structural
rather than per-channel:

- **One membership decision.** A consumer routes *every* node-addressed channel
  through the same predicate. Re-deriving it per channel is how the same defect
  kept reappearing: each fix closed the channel it was reported on and left the
  next one open, because nothing in the code said the channels shared a rule.
- **One pre-identity behavior.** A consumer that cannot decide a frame yet — a
  thread view whose own node run is still being resolved — holds *every*
  node-addressed frame in one arrival-ordered queue until it can, then re-offers
  them to their own handlers. Dropping is not a safe default, because a
  run-scope replay delivers a node's entire history in exactly that window and
  nothing re-sends it; and holding only some channels is worse than holding
  none, because the released frames then arrive out of wire order and the
  guards that depend on that order stop firing. Channels addressed by
  `node_run_id` rather than node id (`hitl.get_chunk`, `node_run.draft`) are the
  exception and are dropped in that window by construction: they answer a
  request the consumer has not yet made, so a frame arriving then belongs to
  someone else.

One field of the frame cannot be deferred to the consumer: `node_name` is
resolved before the frame is sent, from the run's DAG snapshot — the invoking
pipeline's DAG and only that. A sub-scoped row therefore carries its bare short
id, never the display name of a parent node that happens to share its id.

NULL is **not** classifiable — it carries no side information, so a sub-scoped
row written before the column existed is indistinguishable from a parent one.
The `node_runs` migration removes the case by backfilling every pre-column row
with its bare `run_id`, which is safe because the column shipped together with
subpipeline scoping: no row predating it can be sub-scoped. A NULL that survives
that (a writer that did not set the column) is treated as the invoking
pipeline's own node — the pre-discriminator behavior, which keeps the node
visible on the DAG — and the boundary guarantee does not hold for such a row.

Because the scope is part of the public node-run shape, an add-on client reaches
a subpipeline node's I/O through exactly the same path the first-party client
uses, and applies exactly the same predicate.

#### Binding profiles across the boundary

A run has **one binding profile**, resolved once where the run is created: the
explicit `binding_profile` option, else the top-level pipeline's YAML-declared
profile, else `default`. The server stores it on the run row (the single store of
the profile, reported by `runs.get`, `runs.list` and `artalized runs status`), and
the engine applies it to the **whole run tree**: every subpipeline at any depth,
the nested watchdog repair pipeline and the integration run the server starts for
a proven repair resolve `<sub_id>.<profile>.binding.yaml`. A pipeline's own
declared profile applies only when it is the top-level pipeline of the run; a
callee never falls back to it, so a production run never mixes real and scripted
agents. Because a subpipeline's runnability depends on a file the *run's* profile
names, the parent's startup validation resolves the binding of every subpipeline
reachable from it under that profile — a callee that ships profiles but not the
resolved one refuses the run before any node executes, naming the called
pipeline, the profile and the profiles it offers (Fail Fast at Startup). A callee
that ships no binding profile at all keeps resolving its contracts implicitly
through its pack.

#### Configuration across the boundary

A run's configuration binds its whole tree the same way: a subpipeline resolves
every setting it declares in its own `<pipeline>.config.json` from the caller's
run-scoped configuration (the caller's file defaults overlaid by any trigger-time
`config` override), and falls back to its own default only for a setting the
caller does not carry. A setting only the caller declares does not reach the
callee. A trigger-time override is accepted only for a setting the entry
pipeline declares, so a generated pipeline that calls a sub-pipeline declares
the sub-pipeline's settings too.

#### Two-writer convention

`run_variables` (like other tables the pipeline engine and server both touch) is
read and written from two independent processes against the same physical SQLite
file: the pipeline engine's `pipeline/artalized_pipeline/state.py::SQLiteStateStore` and the
server's `server/artalized_server/store.py::SQLiteStateStore`. The two classes are
intentionally separate implementations — the engine writes during pipeline
execution while the server reads/writes on behalf of MCP tool calls and API
requests — kept in sync by convention rather than a shared code path: matching
accessor names (`get_variable` / `set_variable` / `list_variables`), matching
retry/busy-timeout handling, and any variable-table schema change applied to
both. When only one side needs an accessor (for example the engine-only
`clear_undeclared_keys` retry-cleanup helper), the other side does not carry a
dead counterpart.

### Multi-output channels (REQ-PIPELINE-020)

A node's output side defaults to a **single implicit `output` channel** — that is
the `output` referenced in `${nodes.<id>.output}`. A `script`
node can opt into **multiple named output channels** by declaring an `outputs:` block:

```yaml
validate:
  type: script
  script: demo/scripts/validate.sh
  outputs:
    mode: return_code
    map:
      success: validated
      failure: failed
    default: validation_failed
```

- `mode` — one of `return_code`, `stdout`, `output_file`. Determines how the runner
  matches the script's result against `map` keys.
- `map` — pattern → channel-name. The right-hand side names the channel that
  downstream nodes reference; the left-hand side is the pattern matched against the
  script's result per the mode below.
- `default` — optional fallback channel name fired when no `map` key matches.
  Without a `default`, an unmatched result is a runtime error
  (`NodeExecutionError`).

#### Mode-specific pattern grammar

| Mode | Pattern grammar | Matching rule (`pipeline/artalized_pipeline/runner.py`) |
|---|---|---|
| `return_code` | Integer literal (`"0"`, `"1"`, ...) **or** reserved word `success` / `failure` | Pass 1: any integer literal key equal to the exit code wins. Pass 2: `success` matches exit 0; `failure` matches non-zero. |
| `stdout` | Regex / substring | First map entry whose pattern matches the captured stdout wins. Reserved words `success`/`failure` are **forbidden** here. |
| `output_file` | Integer literal | Requires an `expression:` field (JSONPath) that selects an integer from the script's output file; matched against integer keys. |

Cross-mode invariant (engine Fail Fast at registration, `engine.py`): the reserved
words `success` / `failure` may only appear as map keys under `mode: return_code`.

#### Authoring asymmetry — source declares, downstream wires

The output side and the input side of an edge are authored **on different nodes**:

- **Source node** owns the `outputs:` block. It declares *which channels exist* —
  the contract. The source-side rows in the editor's "Outputs" panel are intentionally
  freeform because they define new identifiers.
- **Downstream node** owns the wiring. It writes `${nodes.<source_id>.<channel>}`
  inside its own `input:` map. That reference picks which one of the source's
  declared channels feeds this consumer.

There is no first-class "edge" object in the YAML. **Edges are derived** by the
parser from each downstream node's `input:` map: every `${nodes.<id>.<channel>}`
token becomes a directed edge from `<id>.<channel>` to the current node. An `input:`
entry naming a channel this way may itself be conditional — the object form
`{from: "${nodes.<id>.<channel>}", when: "nodes.<id>.<key> <op> <literal>"}` derives the same
edge, but the engine only traverses it when `when` evaluates truthy against that upstream node's
own typed output at edge-traversal time; see [Deterministic edge
conditions](#deterministic-edge-conditions). Consequences:

- **Fanout is unbounded.** Three downstream nodes can each set
  `input: { x: "${nodes.validate.validation_failed}" }` and all three become
  consumers of the same channel — no upper limit, no explicit fan-out construct.
- **Channel changes happen downstream.** To re-route a consumer from
  `validate.failed` to `validate.validated`, edit the *consumer's* `input:`, not
  the source's `outputs:`.
- **Drag-to-link picks the source's default channel** (or the first declared
  channel) because the editor cannot intuit which channel the new edge represents
  without the author's input. Switching to a non-default channel today requires
  editing the downstream `Input` field directly — a dedicated picker UX is tracked
  as a separate requirement.
- **Removing a declared channel that is still referenced is blocked** at edit time
  (REQ-UI-023 AC-004) and at registration (engine Fail Fast). The set of referenced
  channels is computed by walking every downstream node's `input:` map.

#### Editor surface (REQ-UI-023)

The "Outputs" section in the property panel only appears for `script`
nodes. It writes the `outputs:` block declared on this node.
The reverse direction — picking which upstream channel to consume — is authored
in the consumer's `Input` field (today freeform `<source_name>.<channel>` text;
a typed picker is a planned follow-up).

---

## Node Types

The pipeline DAG supports nine node types: entry/control-flow (`start`, `watch`, `agent_router`),
execution (`script`, `agent`), composition (`pipeline`, `fan-out`,
`merge`), and human-in-the-loop review (`review`). Each type's own purpose, properties,
lifecycle, and examples live in a dedicated file under [doc/nodes/](nodes/README.md) — the
authoritative supported-type list is the `NodeType` enum in
`pipeline/artalized_pipeline/models.py`. This section stays at the architecture level; per-type
detail is deferred to those files.

A `start` node is always a manual/API trigger entry point; a `watch` node is the same shape's
event-driven counterpart, additionally usable as a mid-pipeline suspendable gate — see
[doc/nodes/watch.md](nodes/watch.md) for its two modes, condition types, and run-lane/cap
properties in full.

---

## Pipeline Authoring

### Inline prompt length guidance

Agent nodes support an inline `prompt:` field as a lightweight alternative to a workflow-pack
`contract:`. Short, self-contained instructions work well as inline prompts. When a prompt grows
beyond a paragraph or two, or when the same instructions would be reused across multiple pipelines,
move the instructions into a workflow-pack skill and reference it via `contract:`. Workflow-pack
skills are discoverable, testable in isolation, and version-controlled independently of the pipeline
that invokes them.

`contract:` and `prompt:` may be set together on the same node — the composable form. The contract
supplies the skill reference and any structured output schema; the inline prompt adds
pipeline-specific instructions layered on top.

### Conditional execution (`when` gates)

Any node may carry an optional `when:` expression that decides, once at pipeline startup, whether
that node runs. The expression reads a value from a merged config mapping: the pipeline's own
declared config settings (`<pipeline>.config.json`) shadow the workspace's
`.artalized/config.json` — a key declared in both resolves from the pipeline's own value, so a
distributable pack never depends on the generating workspace's config to mean the same thing it
means at that pack's destination:

```yaml
when: config.<key>                    # truthy check
when: config.<key> <op> <literal>     # comparison; op is ==, !=, >, <, >=, or <=
```

`<key>` is a setting id, written whole: a dotted id such as `git.remote_provider` is read as
`config.git.remote_provider`, the same id a prompt region condition and a
`${config.git.remote_provider}` reference name, so a pipeline declares a setting once
(REQ-PIPELINE-144). The ids in the reserved `engine.` namespace are provided by the engine and
read the same way: `config.engine.assistant` is the name of the assistant backend (`ai_tool`) the
pipeline's binding resolved, which a pipeline can neither declare nor override and which is
recorded with the run's settings under the origin `engine`.

The dotted id is valid in every `${config.<id>}` reference the engine resolves, not only in a gate:
a node's `input:` values (the longhand `from:` form included), `additional_context`, `prompt`,
`headline`, `working_directory`, `ends_run.message`, a `type: pipeline` node's `inputs:` and
`capabilities.publish_branch`. An id the pipeline does not declare is refused at startup, naming
the node and the field. In a pipeline whose nodes need no backend, `${config.engine.assistant}`
reads the empty string, as the gate does.

The literal is a string, number, or boolean, and its type must match the key's stored type. A
referenced key that does not exist in either source, or a comparison whose operand type does not
match, is rejected at pipeline registration rather than mid-run — the error names both sources so
an operator knows where to declare or set the key.

#### Conjunction (`&&`)

A rule that needs two settings to hold is one gate, not a chain: comparisons joined by `&&` form a
conjunction, and the node runs only when every clause holds.

```yaml
when: config.enable_stage == true && config.tier == 'premium'
```

Each clause is a bare truthy check or a comparison, validated as a single gate is (an unknown key
fails at startup naming the clause, a type mismatch fails as before). Clauses are decided left to
right, and a false conjunction is exactly a false single gate: the node is skipped and `when_false`
(REQ-PIPELINE-086) decides whether its descendants are pruned or continue. A `&&` inside a quoted
string literal belongs to the literal. `||`, parentheses and `!` are refused at startup with the
error naming the node and the expression; a disjunction is not supported.

A chain of single gates, one node per setting, is not equivalent: the first false gate prunes
everything below it, including the second gating node, so the outcome depends on node order and on
each node's own `when_false`, and one rule is split across two nodes. The same grammar and the same
evaluator serve the edge `when` and `retry.when` (see below), where a `config.<key>` clause may be
mixed with `nodes.<id>.<key>` clauses; a node `when:` is decided at startup and so reads
`config.<key>` clauses only.

Evaluation is deterministic and happens exactly once, before execution starts. That is the
distinction from an `agent_router` node: a `when` gate is a config lookup resolved by the engine, whereas an
agent_router node delegates a branch decision to the LLM. Using an agent_router node to read a config value turns
a mechanical decision into a non-deterministic one and costs a model call — prefer a `when` gate,
or a plain script node when the pipeline must continue down an alternative path.

Three constructs decide whether execution continues down a path, and each answers a different
question about *when* and *what* it looks at: a `when:` gate reads static **config**, resolved once
at startup, before any node has run. A **deterministic edge condition** (below) reads an **upstream
node's own typed output**, resolved per-edge at traversal time, after that node has run. An `agent_router`
node delegates the decision itself to an LLM. Prefer the cheapest construct that can express the
decision: `when:` for anything config-driven, a deterministic edge condition for anything that is a
mechanical comparison over a value a node already produced, and an `agent_router` node only for the
judgment neither of the other two can make.

#### Skip-and-prune

A falsy `when` marks the node `skipped` and prunes every transitive downstream descendant, which
are also marked `skipped`. No skipped node's script, workflow, or interactive handler is invoked.
This is the default when `when_false:` is absent, and also its explicit spelling:

```yaml
when: config.<key>
when_false: prune           # the default; may be omitted
```

This single rule determines where a plain (prune) gate is appropriate: gate a node only when
losing everything downstream of it is the intended outcome.

| Node shape | Use `when`? | Rationale |
| --- | --- | --- |
| Leaf (notification, push, summary, report) | Yes | Nothing depends on it; pruning drops that node alone |
| Optional subtree (a scan and its report) | Yes | The whole branch is meant to disappear together |
| Mid-chain bypass (skip a step, then continue) | Yes, with `when_false: continue` | Skips that node alone; see below |

#### `when_false: continue`

A node whose gate declares `when_false: continue` is skipped by itself when the gate is falsy —
still recorded as a `skipped` node_run, still dispatching nothing — but the skip does not cascade:
its consumers keep running, reading a type-appropriate empty value (`""` for a `string` output,
`[]` for `list`, `{}` for `object`; an agent node declaring no typed `outputs:` resolves to `""`)
in place of the skipped node's actual output, exactly as if the node had run and produced nothing.

```yaml
notify:
  when: config.slack_channel_id
  when_false: continue        # skip only `notify`; its consumer still runs
```

`when_false: continue` is the construct the "mid-chain bypass" row above used to lack a `when:`
answer for: a step whose own integration may be unconfigured (Jira, Slack) but whose downstream
work must proceed regardless — gate it and pair the gate with `when_false: continue` instead of
routing around it with a script node and a `merge` node. Use it only when the fragment's own
declared outputs are genuinely optional for its consumers; a consumer that cannot tolerate an empty
placeholder still needs the routing-script-and-`merge` pattern.

#### Examples

Gate a terminal side effect. In the `rebase` pack pipeline, `push_to_remote` is a leaf, so
gating it yields a local-only rebase for dry runs, sandboxes, or cautious users without editing the
pipeline or hiding a guard clause inside the push script:

```yaml
push_to_remote:
  when: config.auto_push
```

Suppress notifications outside production. In the demo `development.yaml` pipeline, `notify` and
`notify_fail` are both leaves, so each can be gated independently:

```yaml
notify_fail:
  when: config.notifications_enabled
notify:
  when: config.notifications_enabled
```

Drop an expensive branch deliberately. `analyse` is an agent node that the rest of that pipeline
depends on, so gating it ends the run early by design. This is appropriate only when "skip the
whole analysis" is the intent, never as a way to "skip one step":

```yaml
analyse:
  when: config.deep_analysis
```

Counter-example — a push-approval gate that must still push when approval is not required is a
bypass, not a drop. Gating the interactive approval node would prune the push along with it.
Model it instead as a script node routing to two channels and a `merge` node converging them.

#### Authoring and visibility

The pipeline editor's node property panel composes these expressions: pick a config key from the
typed dropdown, pick an operator filtered to that key's type, and enter a type-appropriate value.
Clearing the key removes `when` from the node entirely. Nodes carrying an active gate render a
gated-icon badge on the canvas whose tooltip shows the composed expression, so conditional nodes
are identifiable without opening each node's panel — which matters most on pipelines whose
terminal nodes perform destructive or externally visible actions.

**Demo pipelines**: the two resolution sources are each isolated in their own reference pack
pipeline — `packs/reference/pipelines/example-when.yaml` gates on
`.artalized/config.json`, `example-when-config.yaml` on the pipeline's own shipped
config file — and shown end-to-end in `demo/pipelines/when-skip.yaml` and
`when-skip-config.yaml` respectively; see [doc/demo.md](demo.md) for the topology and
what to look for in each. `when_false: continue` is isolated in its own reference pack pipeline,
`packs/reference/pipelines/example-when-continue.yaml`; see [doc/demo.md](demo.md) for its
topology. The conjunction is isolated in `packs/reference/pipelines/example-when-conjunction.yaml`.

### Deterministic edge conditions

An `input:` map value may take the object form `{from: "${nodes.<id>.<key>}", when:
"<expr>"}` instead of a plain `${...}` string. Unlike a `when:` gate, `when` here is evaluated
**per edge, at edge-traversal time**, against the **upstream node's own typed output** — not
against config, and not once at startup:

```yaml
when: nodes.<id>.<key>                     # truthy check
when: nodes.<id>.<key> <op> <literal>      # comparison; op is ==, !=, >, <, >=, or <=
```

The operand namespace is `nodes.<id>.<key>` rather than `config.<key>` — the same expression
grammar the `when:` gate uses, extended with a second namespace
(`pipeline/artalized_pipeline/when_expr.py`). `<id>` must be an upstream producer of the consuming
node (the same node `from` already names — a condition referencing a different node than `from` is
rejected at registration), and `<key>` must be one of that node's own declared output keys.

The condition may be a conjunction (REQ-PIPELINE-142): `<clause> && <clause> ...`, every clause
deciding in its own namespace. Node-output clauses must all read the node `from` names (they keep
that scheduling dependency), and `config.<key>` clauses, which are constant for a run, may be mixed
in: `when: "config.strict == true && nodes.check.findings > 0"`. They resolve in the merged config
scope of the node `when:` gate and are validated at startup per clause. The condition needs at
least one `nodes.<id>.<key>` clause. A false conjunction suppresses the edge exactly as a false
single condition does.

A condition that evaluates false does not fail the run and does not error: it suppresses the edge
with the same **branch-suppression** semantics an `agent_router` node's untaken arm gets — the consuming
node is recorded as `skipped` even when another live producer would still have activated it,
`${nodes.<consumer>.*}` resolves to `""` for anything reading past it, and a node transitively
downstream of it is skipped only when it has no other live producer. This is a deliberate reuse: unlike a `when:` gate (a hard startup Fail Fast on a bad
key or type mismatch), a false edge condition is an ordinary, expected runtime outcome, not a
misconfiguration.

Because the check is mechanical and needs no interpretation, it is the construct that belongs
between a `when:` gate (config, not runtime data) and an `agent_router` node (a value that genuinely needs
judgment) — see the trichotomy above and
[doc/nodes/agent_router.md](nodes/agent_router.md#gotchas--common-misreads)'s Gotchas for the same distinction
from the `agent_router` node's side. It is legal on any node's `input:` map entry, regardless of node type.

```yaml
lifecycle_retry_exhausted:
  type: script
  script: acme-ops:scripts/lifecycle_retry_exhausted.py
  input:
    upstream_output:
      from: "${nodes.call_review.output}"
      when: "nodes.call_review.findings_open != 0"
    tag: "${pipeline.identifiers}"
```

(`pipelines/lifecycle.yaml` of the acme-ops pack, a referenced pack in its own repository)

#### Required edge

An object-form `input:` entry may also declare `required: true`, with or without a `when`:

```yaml
second_node_of_arm:
  type: script
  script: echo second
  input:
    previous:
      from: "${nodes.first_node_of_arm.output}"
      required: true
    context: "${nodes.before_the_choice.output}"
```

A false condition decides an edge from the producer's *value*; a required edge decides it from the
producer's *state*. When the producer was skipped (suppressed by a false edge condition, by an untaken
`agent_router` arm, or by a required edge of its own), the consuming node is suppressed with the same
branch-suppression semantics: a `skipped` node run, no script or agent started, `${nodes.<consumer>.*}`
resolving to `""`, and the node's own consumers following. This is what lets a generated pipeline project a
choice as branches: the condition of an arm is declared once on its first node, and every later node of the arm
is skipped with it even when it also reads a value from a node before the choice (an ordinary data reference to a
live node keeps a node live). A node after the choice, ordered after the last node of each arm, runs once after the
taken arm because a skipped producer counts as visited. `required` must be a boolean and its `from` must reference an
upstream node (startup Fail Fast). It is a field of the `input:` entry on any node type, inside a fan-out branch too;
the reference pipeline is `packs/reference/pipelines/example-required-edge.yaml` (see
[doc/demo.md](demo.md#example-required-edge)).

### Bounded retry

A node may declare a `retry:` block that re-enters an ancestor node, at most `max_attempts`
additional times, when a condition over the declaring node's own output stays truthy after an
attempt:

```yaml
retry:
  max_attempts: 2                                   # additional attempts after the first
  from: call_implement                               # re-entry node (must be an ancestor)
  when: nodes.call_review.findings_open != 0          # this node's own typed output
```

This is the one deliberate, bounded exception to the DAG's acyclicity: `from` names the head of the
region the engine re-executes — everything reachable forward from `from` through the declaring
node — as an explicit, declared back-edge, excluded from cycle detection and topological ordering
but present everywhere adjacency, parallel-level and producer bookkeeping are computed
(`pipeline/artalized_pipeline/engine.py`). It is not a general-purpose cycle: the back-edge exists
only where a `retry:` block declares it, points only at a node the declaring node's own forward
reachability already reaches, and is bounded by `max_attempts` — an engine that discovered cycles
by walking edges generically would still find none, because this one is enumerated by construction
rather than detected structurally.

`from` must be an ancestor of the declaring node; `when` must reference the declaring node's own
declared outputs (`nodes.<declaring_node_id>.<key>`), the same `nodes.<id>.<key>` operand namespace
a deterministic edge condition uses. Both are startup Fail Fast checks, not runtime surprises. A
node with no declared output schema cannot carry a `retry:` block — there is nothing for `when` to
observe.

Each attempt is a separate, observable node-run row rather than an overwrite: every node inside the
re-executed region gets one `node_runs` row per attempt, distinguished by an `attempt` column and,
outside a fan-out, a `short_id` suffix, so the run monitor shows every attempt's own output rather
than only the last. A retry around another retry counts on from the highest attempt its part
reached, so no attempt number is recorded twice.
`max_attempts: 0` is legal and means the region runs once with no retry.

`max_attempts` may follow a setting instead of being a fixed number (REQ-PIPELINE-145):

```yaml
retry:
  max_attempts:
    setting: orchestrator.max_iterations            # a bare id of the pipeline's <stem>.config.json
    offset: 1                                       # optional integer, default 0
  from: call_implement
  when: nodes.call_review.findings_open != 0
```

The budget is the run's value of the declared integer setting plus the offset, resolved once when
the run starts from the run's immutable resolved settings
(REQ-PIPELINE-141), so a retry, a resume and a nested pipeline read the
same number. Startup refuses, naming the node, a setting the pipeline does not declare, one declared
as a string or boolean, one whose value is not a whole number, and a sum below 0. The run records
each resolved budget (`retry_budgets` on the run object, see
[Run resolved configuration](server-websocket-api.md#run-resolved-configuration)), and the run
monitor's "attempt N of M" reads M from that record.

**Inside a fan-out branch** the block works per branch:

- The retry re-enters `from` in its own branch only, under `concurrency: sequential` and `parallel`
  alike. Each branch has its own count, so one branch that uses up its attempts changes neither the
  count nor the results of another. Under `sequential` the next branch waits until the retries of
  the current one have ended.
- Every attempt evaluates the edge conditions again and starts with cleared outputs. A later step, in
  the branch or after the merge, reads the last attempt, and an aggregated output holds one entry per
  branch, from its last attempt.
- When the attempts are used up the branch continues along its normal path, as it does outside a
  fan-out.
- Every attempt has its own `node_runs` row, with the branch in `item_key` and the number in
  `attempt`. A branch row keeps its plain `short_id`, without the suffix.

**Scope of `from`**: `from` must be in the same branch scope as the declaring node, and startup
refuses any other place, naming both nodes. For a node inside a branch that rules out the enclosing
fan-out and every step before it; for any node it rules out a step inside a fan-out the node is not
in. To repeat a whole fan-out, put the declaring node after the merge and name the fan-out in `from`.

**Continuing a failed run**: the run records the retries each declaring node used, and a
continuation goes on from that record, so a retry around another retry keeps exactly the rounds it
has left. The attempt number cannot give that count, because it also rises with the other retry; it
stands in only for a source run of a platform version that kept no record. Where a sequential fan-out resumes at its failed branch (see
[`fan-out`](nodes/fan-out.md#concurrency-sequential)), that branch starts again at its first step and
keeps the attempts it already used, so only the remaining ones are left. The count starts over after
a run that ended `incomplete`, and when the branch's item has changed. A fan-out that
cannot resume at a branch, such as a parallel or nested one, reruns whole with fresh counts.

The reference pipeline is `packs/reference/pipelines/example-fan-out-branch-retry.yaml`.

Unlike a `pipeline`-level `watchdog:` (a single, pipeline-wide recovery mechanism for *unhandled*
failure), `retry:` is per-node, ordinary, expected control flow the pipeline author declares
directly — not a failure-recovery escape hatch.

```yaml
call_review:
  type: pipeline
  pipeline: acme:acme-review
  input:
    upstream_output: "${nodes.provision_review_worktree.output}"
  inputs:
    tag: "${nodes.call_breakdown.tag}"
    worktree_path: "${nodes.provision_review_worktree.worktree_path}"
  retry:
    max_attempts: 2
    from: call_implement
    when: nodes.call_review.findings_open != 0
```

(`pipelines/lifecycle.yaml` of the acme-ops pack, a referenced pack in its own repository)

---

## Context

LLM-invoking nodes receive context from several layers, each scoped to a
different concern. The layers combine in a fixed priority order to form
the state each LLM invocation sees.

### Layers

From broadest scope to narrowest:

1. **AI tool auto-loaded context** — the CLI itself (e.g., Claude Code)
   loads workspace files when invoked: `CLAUDE.md` walking up from the
   current directory, `.claude/rules/*.md`, registered skills, commands,
   and agents. Artalized does not control this; it is a function of the
   AI tool and the working directory passed at invocation.
2. **Pipeline context** — a per-pipeline context file that scopes project
   vocabulary, goals, and constraints to all nodes in one pipeline. See
   below.
3. **Node `additional_context`** — an optional string on individual
   nodes, layered on top of pipeline context for that invocation.
4. **Task input** — the resolved values from the node's `input:` expression map,
   sourced from pipeline variables (`${pipeline.*}`), upstream node outputs
   (`${nodes.*}`), or fan-out item values (`${item.*}`).

### Pipeline context file

A pipeline declares pipeline-level context through filesystem convention:

- **Location**: co-located with the pipeline YAML.
- **Name**: `<pipeline>.yaml` pairs with `<pipeline>.context.md`.
- **Format**: Markdown (or any plain text the LLM can consume). The
  contents are injected into a prompt, not parsed.
- **Discovery**: convention-only. The pipeline YAML does not declare the
  file; its presence next to the YAML is the declaration.
- **Scope**: one file per pipeline. Nested pipelines do not inherit
  their parent's context file; each nested pipeline has its own sibling
  file (or none). This is a statement about the context *file* only — a
  distinct mechanism, an AI-tool session id, can cross the nested-run
  boundary explicitly; see "Session boundary" below.
- **Absence**: no sibling file means no pipeline-level context is
  injected (behavior unchanged from pipelines that predate this feature).
- **Empty file**: a sibling file containing no text is treated
  identically to an absent file — no pipeline-level context is injected.
- **Errors**: a sibling file that exists but is unreadable fails the
  pipeline at startup (Fail Fast at Startup).

### Interaction with context modes

Each LLM-invoking node declares `context: fresh` (default) or
`context: shared`:

- **Fresh** — the engine starts a new AI tool session. Pipeline context
  is injected into the first prompt so the session's baseline state
  includes it.
- **Shared** — the engine resumes the predecessor node's session. That
  session already contains pipeline context from when it was first
  started; no re-injection occurs.

Pipeline context is what makes `fresh` mean *fresh-but-still-scoped-to-
the-pipeline*. Every LLM invocation — starting a new session or resuming
one — has pipeline context available.

### Session boundary

Nothing crosses the nested-run boundary implicitly — not pipeline context (above), not
`${pipeline.*}` or `${nodes.*}` (see [`pipeline`](nodes/pipeline.md)'s Lifecycle). An AI-tool
session id is the one thing that can cross it, and only by explicit, paired declaration on both
sides:

- The caller's `pipeline` node names an upstream ancestor via `base_session: <node-id>`, exactly
  as an `agent` or `agent_router` node would name one within a single pipeline.
- The callee declares a pipeline-level input of a distinct kind, `type: session, source: caller`,
  and one of its own nodes consumes it via `base_session: inputs.<name>`.
- The pairing is validated at the **caller's** startup, which already loads every nested config to
  resolve the reference: a caller `base_session` with no matching callee `session` input, or a
  callee `session` input with no caller `base_session`, is refused before the run starts.
- A handed-down session crosses one nesting boundary only — a callee that declares a `session`
  input may not itself contain a `pipeline` node carrying `base_session`.

See [`pipeline`](nodes/pipeline.md)'s Properties, Lifecycle, and Gotchas sections for the full
declaration surface and refusal rules.

### Responsibility table

| Layer | Scope | Owner | Authoring surface |
|---|---|---|---|
| CLAUDE.md, rules, skills | Workspace / project / repo | Workspace author | Implicit (AI tool auto-load) |
| Pipeline context | One pipeline | Pipeline author | `<pipeline>.context.md` sibling file |
| Node `additional_context` | One node instance | Pipeline author | YAML field on the node |
| Task input | One invocation | Upstream node | `input:` map with `${nodes.<id>.<key>}` expressions |

CLAUDE.md and rules describe what the agent *is* (its operating rules
and capabilities). Pipeline context describes what the pipeline is
*about* (project vocabulary, goals, constraints that apply to every
stage). Node `additional_context` adds node-specific hints. Task input
is the work to do.

---

## Runtime Flow

```
1. Read .artalized/pipelines/development.yaml
   → pack: example-framework, nodes map: {implement, review, test}
   → topological sort by ${nodes.*} edges extracted from each node's input: map
     → execution order [implement, review, test]

2. For node "example-framework:implement":
   → parse reference: qualified `<pack>:<node>` → pack-owned namespace
   → validate example-framework:nodes/implement resolves through the pack's layers
     (fail fast if missing — REQ-PIPELINE-002, REQ-PLATFORM-001 AC-010)
   → if the node is a prefab reference: resolve the prefab definition, merge per-instance overrides
   → read input/output contract and optional model hint
   → invoke: claude --model sonnet -p /implement
     (slash command uses the bare node name; the qualifier addressed the contract namespace only)

3. Collect output, pass as input to next node ("review")
```

Startup validation uses directory existence as the convention (REQ-PIPELINE-002); `contract.json`
is read later for node-runtime metadata, not as a validation gate.

---

## Extension Sandbox

Everything the engine dispatches as extension code is untrusted: a `script` node's shell body, an
`agent` node's AI tool CLI, an executed `agent_router` branch, any
script a workflow pack contributes, and a pack-declared client-facing capability handler. That last
one runs out of band — no run, no DAG, no node — but is pack-contributed code all the same, so it is
confined to the single workspace it serves exactly like a node is; only its wall-clock limit
differs: it always has one, the handler request budget. All of them cross a single
boundary,
`pipeline/artalized_pipeline/sandbox.py`, so there is one place where the isolation guarantees are
established and one place to audit.

### Mechanism

Confinement uses [bubblewrap](https://github.com/containers/bubblewrap) (`bwrap`), which builds an
unprivileged user namespace with an explicitly constructed mount table. It was chosen over
containers and microVMs because the engine spawns a sandbox per node: bubblewrap needs no daemon,
no root, and no image management, and starts in single-digit milliseconds.

The mount table is built additively from nothing rather than by subtracting from the host
filesystem. A path is reachable only if a bind explicitly places it there, so anything ungranted
fails with `ENOENT` — genuinely absent, not merely permission-denied.

### What an execution gets

| Capability | Default | How it is granted |
|---|---|---|
| Workspace filesystem | Read-write | Implicit — the one workspace the execution is scoped to |
| Base runtime (`/usr`, `/lib`, ...) | Read-only | Implicit — no binary can load without it; holds no user data |
| Any other host path | Denied | A named `readable_paths` / `writable_paths` entry |
| A project's tool folders | None | Read-only and on the `PATH`, for each folder the owner [approved for the project](#the-tool-folder-grant) |
| Network egress | Denied (`--unshare-net`) | An explicit network grant on the policy |
| Host environment | Denied (`--clearenv`) | Named variables injected onto the policy |
| Git name and email | `user.name` and `user.email` of the owner's global git configuration, as git's system configuration (its weakest level) | Implicit, so that a commit has an author; nothing else of that file is conveyed |
| CPU time (per process) | No limit | Operator setting; a pack can neither set nor remove it |
| Memory and wall clock (per execution) | No limit | Operator settings; a pack can neither set nor remove them |

Configured limits apply in both sandbox modes: they need no namespace support, so an operator who turns
confinement off keeps them. What `disabled` drops is the filesystem, network, and environment
isolation — see [configuration](configuration.md#extension-sandbox).

`/etc` is bound entry-by-entry rather than wholesale, so host secrets conventionally stored there
never enter the namespace. Resolver and TLS-trust entries appear only under a network grant.

The environment inside the sandbox is a synthesized baseline (`PATH`, `HOME`, `TMPDIR`, `LANG` —
constants and granted paths, never readings of the engine's environment) plus whatever the engine
explicitly injected. The host home directory is not in the namespace at all, and `HOME` is never the
workspace or a path inside it: a tool that writes under `$HOME` (corepack's `~/.cache`, a package
manager's dot directory, the `claude` CLI's own `~/.claude`) must not dirty the repository. The
engine always supplies it:

- `<config_root>/home/` for a project with an external config root, which persists between runs;
- otherwise a run-scoped directory `/tmp/artalized/<run_id>/home/`, shared by every execution of
  the run and removed when the run ends;
- for an execution with no run id, its own scratch home outside the workspace, removed when that
  execution ends.

The value is the same in the confined and the `disabled` environment.

### Agent nodes hold explicit grants, not an exemption

An `agent` node legitimately needs egress to a model API and a credential. It receives them as
enumerated grants on that one execution — a network grant, a fixed list of credential variables,
and read-only access to the engine-selected executables — never as an inherited environment. A
variable outside that list never reaches an extension, so widening the grant is a reviewable change
rather than a side effect of the operator's shell.

#### The engine's tools and the state database

The state database holds the runs of every project, the sign-ins and the grants. A step that could
write that file could give itself any right, so no sandbox shows it.

An agent still uses the engine's tools (`write_output`, `read_input`, `human_input` and the rest),
which read and write that database. The engine runs its MCP server for them outside the sandbox
(`engine_tools_host.EngineToolsHost`), one process per connection, with the run and the node fixed
by the engine. The sandbox gets one unix socket, and the MCP configuration of the step names a small
relay (`engine_tools_relay`) that copies the assistant's requests to that socket and the answers
back. A step therefore reaches its own node's outputs, inputs and questions, and for the monitor
tools the runs of its own project.

A project can keep its state database, its credentials and its server settings in `.artalized/` of
the workspace, which a step can write. Every sandbox covers those files (`owner_files`):
`state.db` and its companion files and `credentials.env` show a notice instead of their content, and
`server.json`, `server.local.json`, `dev.json` and `trusted-publishers.json` are read-only.

#### The own-pack read grant

A first-party pack is never copied into the workspace, so an `agent` node whose bundle comes from
one could read the bundle's `context.md` (the engine loads it) but no other file the pack ships.
The node therefore receives its **own pack's directory**, found by the rule `pack_read_grants`
applies to a script node (`runner._agent_pack_read_root`), as a read-only grant:

- the sandbox policy lists it as a readable path and never as a writable one;
- the command carries `--add-dir <pack root>`, because the AI tool's own permission layer refuses
  a read outside its working directory under `agent_environment: isolated` even when the sandbox
  would allow it (verified against Claude Code 2.1: without the flag the read is refused, with it
  the read succeeds);
- the command also carries `--disallowedTools` rules for `Write`, `Edit` and `NotebookEdit` on that
  directory, because `--add-dir` widens it for the editing tools too (verified: a node that declares
  `Write` writes into an `--add-dir` directory unless it is denied), which keeps the grant
  read-only when the sandbox is disabled;
- the absolute path is exported as `ARTALIZED_PACK_ROOT`, the variable a script node already gets.

What it does not cover: a sibling pack, the platform pack source above the pack, the workspace's
own files beyond what the node already had, and any write access. A workspace-local bundle, or an
inline-prompt node with no bundle, gets no grant, no flag and no variable. The grant exposes every
file in the pack to a model running one of its nodes, which is the trust the pack's author already
extends by shipping the node. The agent_router-node invocation does not carry the
grant: no shipped node needs it.

#### The OAuth-session credential grant

The enumerated credential variables above only convey API-key-style Claude credentials. A developer
authenticated to the `claude` CLI via a claude.ai OAuth session — not an API key — has no host
environment variable to grant: a sandboxed `agent` node bound to `claude` fails immediately with
"Not logged in", even though the host machine is fully authenticated.

An operator opts the `agent` nodes of a pack into a scoped, per-execution copy of that host session
with `artalized pack grant --capability oauth_session --pack <pack>` (see
[configuration](configuration.md#the-oauth-session-credential-grant)). Unlike the env-var grants, which flow through
automatically whenever the named variable happens to be set on the engine process, a host OAuth
session file simply existing on disk is ambient state rather than a deliberate per-process signal,
so this grant needs an explicit opt-in rather than inheriting the env-var grants' implicit
posture.

The grant follows the same shape as every other grant:
individually-named files, never the containing directory. The host's Claude Code config
directory (`CLAUDE_CONFIG_DIR` when the operator has set it, else `~/.claude`) holds far more than
the session — conversation history, settings, plugin state — so rather than exposing that
directory, the engine copies exactly the one credential file (`.credentials.json`) into a
run-scoped directory (below) and sets `CLAUDE_CONFIG_DIR` on the granted execution to point at the
copy. Binding the host's file at its own path would not be enough on its own: the host home
directory is not in the sandbox, so the CLI's default `~/.claude` lookup would resolve to the wrong
place — `CLAUDE_CONFIG_DIR` is what makes the scoped copy discoverable.

Every Claude Code execution, granted or not, runs with `HOME` and `CLAUDE_CONFIG_DIR` set to one
run-scoped directory shared by every node of the run with the same grant status, so a
`context: shared` node resumes its predecessor's session from the CLI's own session store. With the
grant it is `/tmp/artalized/<run_id>/claude-oauth-session/`, where the credential copy and the trust
record are materialized; without it, a sibling `/tmp/artalized/<run_id>/claude-home/` that never
holds a credential copy. The two are kept separate because grants are per pack and one run can
execute nodes of several packs, so a node without the grant must never see a copy made for a node
that holds it. This Claude directory wins over an external config root's home for Claude nodes only,
so the CLI's own files never land in the project's config root, and it is removed when the run ends.

Each run, not each execution, receives its own copy rather than a shared mount — concurrent runs can
neither observe nor race one another's copy.
While an execution runs, the engine rewrites its copy whenever the host login changes, because a
rotation of the host login revokes the copied access token and an `agent` node can wait on a human
for hours. The copy never holds the refresh token, and nothing is written back to the host. The grant is additive — an `agent` node without it is unaffected, and the
existing env-var credential grants continue to apply exactly as before, independently.

A Claude-backend `agent` or `agent_router` node that has neither a conveyed
`oauth_session` grant backed by a host login nor an authenticating variable (`ANTHROPIC_API_KEY`,
`ANTHROPIC_AUTH_TOKEN`, `CLAUDE_CODE_OAUTH_TOKEN`, `CLAUDE_CODE_USE_BEDROCK`,
`CLAUDE_CODE_USE_VERTEX`) fails before the CLI starts. The error names the pack `oauth_session` capability,
and `sandbox.grant_oauth_session` when that switch is denied, and is classified `assistant_login_missing` so the Agent
Watchdog does not attempt recovery: no retry can supply a login. `ANTHROPIC_BASE_URL`,
`ANTHROPIC_MODEL` and proxy variables alone do not count as authentication. Mock, scripted and noop
AI tools never reach the check.

A new run makes the same check once for all its AI steps, before its first step starts, so a run whose
last step lacks a login does not do the work before it first (`_refuse_run_without_assistant_login` in
`engine.py`). It covers the steps of called pipelines and leaves out steps that a `when:` condition
already rules out. A pipeline with an AI step it might not reach is therefore refused too. A
continued or resumed run relies on the check at the step.

This sandbox grant is unrelated to, and must not be confused with, the server's own `auth_mode`
policy documented under [Server Policy Config](#server-policy-config-artalizedserverjson) — that
setting controls which credentials the server itself trusts from a *client* connecting to it;
this grant controls what credential material the engine conveys from the *host* into a *sandboxed
extension's* execution. Different mechanism, different boundary.

##### Seeding trust alongside the credential

Authentication alone is not the whole story: the `claude` CLI separately tracks, per project path,
whether the operator has accepted its interactive trust dialog for that path. With no such record
in the scoped config copy above, the CLI silently drops every `permissions.allow` entry from the
workspace's own `.claude/settings.json` and cannot resolve project slash commands (skills) — so a
granted execution that depends on either failed with "Unknown command", even though the credential
grant itself succeeded.

The engine closes this gap by seeding a trust record into the same scoped config copy, alongside
the credentials file, so the granted execution starts already trusted for the directory it is bound
to and never needs to open that dialog itself. The record follows the same "individually named,
never the containing state" shape as the credentials copy: rather than exposing the host's own
trust state for every workspace it has ever seen trusted, the engine synthesizes a minimal record
from scratch, holding exactly one entry for exactly the execution's `exec_cwd` — the path
`SandboxPolicy.for_execution` binds to `--chdir`, i.e. the sandboxed CLI's real working directory.
This is deliberately not always `workspace_root`: a caller that supplies its own invocation
worktree (`exec_root`) makes the two diverge, and keying the record on `workspace_root` in that
case seeds an entry the CLI's own trust lookup — which checks its actual cwd — never finds,
silently reproducing the same "Unknown command" failure this feature exists to close. The on-disk
shape — a `.claude.json` file at the config root, holding a `projects` map keyed by absolute
project path, each entry carrying a `hasTrustDialogAccepted` flag — is the CLI's own undocumented
format; the engine's copy of it was confirmed empirically against the real CLI, which names both
the file and the key in its own warning message when the record is absent.

Like the credential copy, this lives only in the run-scoped directory and is removed when the run
ends, so nothing persists across runs and there is no staleness to design for. A `claude` agent node
without the OAuth-session grant is unaffected — its run-scoped Claude directory holds no credential
copy for it to seed a trust record into in the first place.

The trust record alone is not sufficient, and this is the non-obvious part: the real CLI, confirmed
empirically, never honors a seeded trust record when its working directory is identical to `HOME`
— it treats `cwd == HOME` as a standing "this is somebody's home directory, never auto-trust it"
guard that overrides `projects[...].hasTrustDialogAccepted` outright, regardless of the record's
content. No execution has the workspace as its `HOME`, so that guard cannot fire; it is kept here
as background for why the Claude directory is also the execution's `HOME` rather than only its
`CLAUDE_CONFIG_DIR`.

##### Persisting the off switch per workspace

The env var alone means persisting a personal `denied` choice across every future engine launch
against the same workspace requires exporting it in a shell profile outside the project entirely.
`.artalized/server.local.json` (flat key `sandbox_oauth_session`, gitignored by default) is a
per-workspace, per-host file override for exactly this off switch — `env >
server.local.json > built-in default (granted)`, the same env-over-file-over-default shape
`server.json`'s own settings already follow (see
[Server Policy Config](#server-policy-config-artalizedserverjson)). The environment variable, when
set, decides the outcome outright: the file is not even opened, valid or not. An invalid file
value (outside `{"granted", "denied"}`) or malformed JSON raises rather than silently resolving to
either extreme.

`load_sandbox_settings()` in `pipeline/artalized_pipeline/engine_config.py` takes an optional
`workspace_root` parameter for this lookup; the pipeline package cannot import
`server_config.py` (a one-way dependency — see `runner.py`), so the loader mirrors
`model_mapping.py`'s own lightweight JSON-loading pattern (own loader, own `ValueError` subclass)
rather than sharing code with the server's config loader. This file only sets the server-wide
off switch; it has no bearing on the per-pack `oauth_session` capability grant described next —
both gates still apply.

##### Narrowed per pack

The grant that lets a node use the session belongs to a pack. A pack from others is denied by default:
the executing pipeline's pack must hold its own `oauth_session` sandbox-capability grant. Code the
owner trusts already needs none (`pipeline/artalized_pipeline/claude_login_trust.py`): first-party packs,
fetched releases whose declaration carries Artalized's own signature, the owner's personal packs, and the project's own pipelines
and packs. A name that a pack source of others holds as well never counts as the project's own, so a
pack cannot gain that trust by copying itself into `.artalized/packs/`. When a trusted pipeline calls
a pack from others, that pack has to hold the grant. A server-wide permission
would hand the host's personal claude.ai session to every `claude` agent node from every installed
pack, including untrusted third-party ones. `ARTALIZED_SANDBOX_OAUTH_SESSION` sits above the grants
as a **server-wide off switch**, on by default so that one approval is enough for a first run. Both
gates are ANDed together: the switch set to `denied` denies every pack regardless of its own grant,
and the switch alone gives the session to no pack from others. The pack is read from the pipeline's server-registered row, resolved through the run id (not the YAML's own `id`); see [configuration](configuration.md#narrowing-the-grant-to-one-pack).

The per-pack grant is persisted in a `pack_capability_grants` table on the same physical state-db
the rest of the platform's grant state already lives in — a new table, not a second store,
following the same persistent / deny-by-default / revocable / audited pattern
REQ-SECURITY-001 established for the add-on grant
store, applied to a pack-keyed grant rather than an add-on-identity-keyed one. An operator grants it
to a named pack, or unqualified (covering every pack, including a workspace-local pipeline with no
pack provenance at all) — see [configuration](configuration.md#extension-sandbox) for the exact
command. Granting the capability to one named pack never implicitly extends it to any other pack
installed on the same server; only an *unqualified* grant is that wide, and that is always an
operator's deliberate choice, never an implicit side effect of a narrower one.

The pipeline engine resolves the executing pipeline's pack and checks the grant with a raw
`sqlite3` read straight off the shared state-db file — the same "two-writer convention" the engine
already uses to read `node_runs`/`hitl_items` without importing `artalized_server` (one-way
dependency: the server depends on the engine, never the reverse). An execution with no persisted
state db to read from (`db_path` is `None`) is treated identically to "pack has no grant": denied.

#### The git_signing grant

`git_signing` is a second per-pack sandbox capability on the plumbing described under
[narrowed per pack](#narrowed-per-pack): the same `pack_capability_grants` table, the same
owner-only `pack grant` surface, and the same raw `sqlite3` read by the engine. Only the vocabulary
grows, with a wire value mirrored as a constant in the engine because the engine never imports
`artalized_server`. Operator-facing behavior is in
[configuration](configuration.md#the-git_signing-grant).

**Mechanism.** The runner applies the grant to `script` and `agent` nodes only. For a granted node
the repository's effective `gpg.format` selects one agent. The engine binds that single agent
socket through `SandboxPolicy.socket_binds` (a strict read-only bind, so a vanished socket fails
loudly) and conveys the public half of the signing key by value: a `key::<public key>`
`user.signingkey` override for SSH, a scratch `GNUPGHOME` holding the exported public key for GPG.
Both reach git through the `GIT_CONFIG_*` channel, so no directory of the operator's home is bound.
For an ungranted node, `gpg.program`, `gpg.ssh.program` and `gpg.x509.program` point at a refusal
shim that exits non-zero; git then aborts at the signing step and writes no commit object.

**Boundary.** The enforced boundary is the socket's absence from an ungranted sandbox, not the
shim. The shim is a diagnostic default that names the signing setting and the grant command; a node
that overrides signing configuration can create an unsigned commit, and that is accepted because an
unsigned commit gains it no authority.

**Why signing is not done outside the sandbox.** A trusted post-step running
`git commit --amend -S` was rejected. It would run git outside the sandbox on a repository that
untrusted code had just modified, and that repository's configuration or hooks could then execute
code outside the sandbox.

**Network posture is untouched.** The grant never changes `--unshare-net`. A granted `script` node
without its own network declaration keeps an isolated network namespace, so a forwarded SSH agent
is unusable for remote authentication there. `agent` nodes already hold network access to reach the
LLM API, so for them a forwarded SSH agent is usable for remote authentication, which the
configuration documentation states as a consequence of granting.

#### The github_session grant

`github_session` is a third per-pack capability on the plumbing described under
[narrowed per pack](#narrowed-per-pack): the same `pack_capability_grants` table, the same
owner-only `pack grant` surface, and the same raw `sqlite3` read by the engine, with a wire value
mirrored as a constant in the engine. Operator-facing behavior is in
[configuration](configuration.md#the-github_session-grant).

**Mechanism.** The engine reaches the login through a credential-source interface in
`pipeline/artalized_pipeline/credential_sources.py`: a source names the credential it supplies, the
pack capability that gates it, the host command it runs (which `artalized doctor` looks up on the
registered service's PATH), and a `resolve` that returns either a value or a typed cause
(`missing_tool`, `signed_out`, `keyring_locked`, `unresolved`) with a detail that never holds the
value. A registry maps a credential name to its source; the GitHub source, which runs `gh` on the
host, is registered for `GH_TOKEN`. It runs `gh` without `GH_TOKEN` and `GITHUB_TOKEN`, which `gh`
would otherwise return instead of its stored login. `gh` gives the same "no oauth token" answer when
nobody is signed in and when the keyring cannot be read; a github.com user that its `hosts.yml` still
names without a stored token marks the second case. The conveyance code names no provider, so another credential
joins by registering another source. For each `script` or `agent` step the runner resolves the
executing pack once (walking to the top-level run, so a nested run follows its parent's pack) and
builds a resolver for every declared credential that has a source: a granted pack resolves through
the source, an ungranted pack yields a refusal naming the grant command. Resolution happens when
each step starts and is never cached across steps. An exported value in the engine environment, or one
in the project's `credentials.env` files, wins and the source is not consulted, and a credential withheld by
`ARTALIZED_NODE_CAPABILITY_CREDENTIALS` is never resolved. The names an `agent` step received, never the
values, are kept in memory for its node run, so a failure diagnostic lists them without asking the
source again.

**Boundary.** The value exists only in the declaring step's own environment. The enforced boundary is
the sandbox that confines the step; with the sandbox disabled the grant confines nothing, which the
configuration documentation states.

#### The tool folder grant

Tools that developers install in their home folder (Node through nvm, Rust through rustup, `uv` and
the Python it manages) are absent from the sandbox. The owner can approve tool folders for a project,
and every `script` and `agent` step of that project then gets those folders read-only and on its
`PATH`. The grant is per project and not per pack, because the tools belong to the project whichever
pack runs its tests. Operator-facing behavior is in
[configuration](configuration.md#tool-folders-of-a-project-artalized-project-tools).

**Who can approve.** Only the owner, with `artalized project tools approve` on the server's machine.
The command writes `~/.artalized/tool-folders.json` itself and sends no server request. The approvals
are in none of the places a step can write or reach:

- not in the repository, because a step can write the workspace and a commit could carry an approval;
- not in the state database, which a project can keep inside its workspace;
- not behind a server request, because an `agent` step shares the host's network.

For the same reason the state database and a `.git` file only confirm which project the command works
on; an altered one can cause a refusal but never move an approval to another project. When a step can
write the approvals file after all, as in a project registered at the home folder, `approve` refuses
the project and a starting step ignores all approvals.

**Checks.** One module, `pipeline/artalized_pipeline/tool_folders.py`, holds the approvals and the
refusal rules, so both checks apply the same rules:

| Check | When | What is refused |
|---|---|---|
| Fixed rules | At approval and at each step start | The home folder and its parents, system directories, a path containing `:`, and a folder equal to, inside or above the platform's data or a known credential store |
| Projects | At approval, for all registered projects; at step start, for the step's own | A folder that overlaps a workspace or a config root |
| Unchanged location | At step start | A folder whose stored path no longer resolves to itself, so one replaced by a link is never followed |
| Writable paths | At step start | A folder that overlaps a path the step can write, because the read-only bind would cover it. One exception: a single file in the folder that an [owner link](configuration.md#owner-links) made writable becomes read-only instead, and the folder is kept |

A starting step does not read the project list, because an `agent` step can write the database that
holds it. A project registered later inside an approved folder is therefore not caught at step start;
`artalized project tools list` marks that folder.

**Mechanism.** `runner._extension_policy` passes the accepted folders of the run's `workspace_root` to
`SandboxPolicy.tool_folders`. The match is exact: a worktree run has the registered project as its
`workspace_root` and gets the project's folders, and an unregistered copy of the workspace gets none.
Each folder is bound read-only at its real path, and its `bin`, or the folder itself when it has none,
is added to the end of the `PATH`, so an approval cannot replace `git` or `sh`. The startup probe of a
script's interpreter gets the same folders.

A folder is also bound under the name of each link beside it that resolves to it. `uv` points a virtual
environment at an unversioned alias of its versioned Python folder, and the sandbox resolves that link
as written, so the Python would be missing without the alias. The alias shows the same content under a
second name and exposes nothing more.

**A bad entry only reduces access.** A folder that is missing, replaced or now refused is left out, and
a damaged approvals file grants nothing. The step runs with a warning that names the folder or file and
the reason, on the step's own stderr stream and in the failure message of a `script` step that fails:
the server does not show the engine's stderr. Approvals are read at each step start, so an approval or a withdrawal applies from the next
step without a server restart. A project without approvals has exactly the access it had before.

**The hint is not a grant.** When a confined `script` step without `outputs:` exits with code 127 and
the server's own `PATH` has the command, the failure names the folder and the `approve` command. The
command name comes from the step's own stderr, which is untrusted: only a bare name is accepted, and
nothing is run or approved. The owner still decides, and `approve` still applies the refusal rules.

**Boundary.** Everything in an approved folder is readable by every step of the project. The list of
credential stores is fixed in code and cannot know every one. With the sandbox disabled the grant
confines nothing.

#### What a network grant actually conveys

A grant is implemented by *omitting* `--unshare-net`, which leaves the execution in the **host's**
network namespace. Its scope is therefore host network reach — outbound egress, but also
`127.0.0.1` and the host's private interfaces. An engine service bound to loopback is reachable
from a granted execution and must authenticate its callers on its own (REQ-SECURITY-001) rather
than treat namespace membership as trust.

Narrowing a grant to egress-only needs a userspace network stack (`pasta`/`slirp4netns`) inside a
private namespace. That is a deliberate future step rather than something bubblewrap can express,
and it would add a second hard host prerequisite. Without a grant the sandbox gets its own empty
network namespace and has no reach at all.

### Resource limits

An execution has no CPU, wall-clock or memory limit unless the operator configures one
(REQ-PLATFORM-087). A default cannot tell a runaway step from a long build: the CPU limit that used to
be on ended healthy test workers. Whoever has to limit the hardware does it for the whole service, with
the container or the operating system. Work that is not a step keeps a time limit of its own, because
something waits for its answer: the state probe, a pack generator, a configuration-source command, the
interpreter probe, a capability script handler, a pack fetch and a pack merge.

**When the machine runs out of memory** the kernel must end a step and not the server. Each execution
therefore starts with an `oom_score_adj` of 500 above the engine's own, at most 1000, which needs no
privileges and is inherited by everything it starts. This protects against a step that uses too much,
not against a hostile one: a process may lower its own score again, down to the last value a privileged
process set, which can be below the score of a server that runs as a user service.

**A control group per execution** ends all processes of the execution together and tells why the kernel
ended them. The groups sit next to the server below its systemd unit:

```text
artalized-server.service        Delegate=yes, OOMPolicy=continue
├── artalized-server            the server and its engine workers
└── step-<engine pid>-<id>      one node execution
```

cgroup v2 allows no processes in a group that hands controllers to its children, so the server moves
into the `artalized-server` group when it starts. Only a process in that group creates step groups:
a server started inside a step is in a `step-` group and stays within that group and its limit. The
engine makes the groups itself instead of calling `systemd-run` for each step, which would need the
user bus every time and would let a nested launch leave the limit of its step. `OOMPolicy=continue`
keeps systemd from stopping the service when one of its steps is ended.

`memory.oom.group` is 1 in every group, so the kernel ends the whole execution and never a part of it.

**A configured memory limit** (`ARTALIZED_SANDBOX_MEMORY_MB`) counts the real memory of the whole
process tree: it is the `memory.max` of the group, with `memory.swap.max` at 0.

The host prerequisite is Linux with cgroup v2 and a server in a delegated systemd unit or scope.
Without it the **fallback** for a configured limit is `RLIMIT_AS`: an address-space cap of that value on each
process. It is weaker in two ways. It counts reserved
memory, which stops programs that reserve far more than they use, and it counts each process
separately. `artalized doctor` and `artalized-engine check-sandbox` name the active limit.

**A configured CPU limit** is a POSIX rlimit applied before `bwrap` is exec'd. Rlimits survive `exec` and are
inherited by every descendant, but `RLIMIT_CPU` is per process, not per tree: a forked child inherits
the limit value and starts with its own CPU counter.

**A configured wall clock** bounds the elapsed time of the tree. It is enforced by the engine, which kills the
whole sandbox process group — the sandbox runs in its own session precisely so a backgrounded
grandchild cannot outlive the timeout. With a wall-clock limit a fork-bombing extension is therefore terminated in full.

`RLIMIT_NPROC` is deliberately not used to cap the number of processes. It is counted per real UID
across the whole host rather than per execution, so it would be shared with the engine and every concurrent
run; and setting it on the `bwrap` process makes unprivileged user-namespace creation fail with
`EAGAIN` below a host-dependent threshold, breaking confinement outright. A per-execution
bound on CPU or on the number of processes would use `cpu.max` and `pids.max` of the
step group; neither is set today.

A breach fails the node with a reason naming the limit (`cpu`, `memory`, or `wall_clock`). CPU and
wall-clock verdicts are deterministic, and so is the memory verdict of a control group, read from its
`memory.events` before the group is removed. There `oom_kill` with `oom` is a breach of the execution's
own limit. `oom_kill` without `oom` means the memory ran out outside the group: on the machine, or in a
service or container around the server. The node then fails with "was ended because memory ran out on the
host". Nothing else is read as that cause: without a group, or when `systemd-oomd` ends the group, the
failure names no cause. Under the fallback the memory verdict is inferred from
the captured output, because `RLIMIT_AS` denies the allocation and leaves the program to report it.
Which of the two applies is decided per launch: when the group of one execution cannot be created, that
execution gets the fallback, its exit code says so, and the engine logs a warning with the cause.

### A configured wall clock bounds execution, never a human

A node parked on the engine's human-in-the-loop channel consumes nothing, and the platform's
"Human-in-the-Loop by Design" principle makes such a wait unbounded — it ends through resolution or
explicit run cancellation, never an elapsed-time deadline. By default an execution has no wall-clock
limit at all. A configured one and that
principle coexist because the budget excludes human-wait time: every window in which the node run
sits at `hitl_needed` is credited back, so the ceiling bounds how long an extension may *run*
without ever putting a deadline on a person. One status covers every extension path — the
interactive script dialog transitions the node run directly, and the `human_input` MCP tool does it
server-side for an agent — and both enforcement paths read it: the streaming executors run a watcher
task alongside the drain, while the blocking executors hand the ceiling a probe that reads the same
status between collection slices. A headless, non-streaming run therefore excludes human-wait time
exactly as a streamed one does.

### Startup validation

Under `enforced` mode the engine probes the sandbox end-to-end at startup and refuses to start when
one cannot be established, rather than accepting a pipeline and failing at its first extension
node. The probe catches what a `PATH` lookup cannot: `bwrap` installed while the kernel denies
unprivileged user namespaces, the common hardened-kernel and container-in-container configuration.
The verdict is cached per process, since it measures a host capability that does not change under a
running engine.

A `bwrap` setup failure is also told apart from an extension failure at the node level. Bubblewrap
reports its own inability to build the namespace as exit 1 with a `bwrap:` diagnostic — otherwise
indistinguishable from a script exiting 1 — so the engine names it as a host configuration problem
instead of reporting a broken node.

### Uniformity

Policy construction takes no pack identity, so a first-party pack and a marketplace pack traverse an
identical enforcement path. This is what makes the guarantee auditable rather than aspirational: there
is no code branch that could exempt anything. The origin of a pack decides one thing before that path:
whether its steps need the owner's grant for the Claude login (see
[Narrowed per pack](#narrowed-per-pack)).

### Operator settings

Confinement is on by default. See [configuration](configuration.md#extension-sandbox) for the
environment variables that set the limits and for the escape hatch available to hosts that
cannot provide unprivileged user namespaces.

---

## Responsibility Boundaries

| Concern | Owner |
|---|---|
| When to run a node | Artalized (pipeline YAML) |
| Which AI tool to invoke | Artalized (binding or pack manifest `ai_tool`, resolved to a registered backend; see [assistant-backends.md](assistant-backends.md)) |
| Which model to use | Pipeline YAML default; contract.json `model` field as override hint |
| What data flows between nodes | Shared contract (contract.json, agreed by both sides) |
| What the agent does inside a node | Framework (workflow file) |
| Human-in-the-loop routing | Artalized server |
| Supervision / interaction | Artalized CLI / UI |
| Confining what extension code may reach | Artalized (pipeline engine sandbox) |

Swapping one framework for another means deploying a different pack and different workflows.
The pipeline engine is untouched.

### Modules mirrored across the package boundary

The server and the pipeline engine are independent packages that integrate only through the
CLI/subprocess contract (REQ-SERVER-016) and never by importing each other. A handful of modules
must nevertheless answer identically on both sides, so they exist as hand-kept copies:

| Module | Mirror enforced by |
|---|---|
| `pack_capabilities.py` | byte-for-byte equality test in each package |
| `pack_resolution.py` | public-name, signature and body diff test (`server/tests/test_pack_resolution.py`) |
| `packs.py` | convention only |

A copy that drifts does not fail loudly at run time — it makes the two halves disagree about what a
workspace contains, which surfaces later as a UI that offers a contract the engine cannot resolve,
or withholds one it can. Every mirrored module therefore carries an enforcing test rather than a
docstring asking the next author to remember; a module added to this list without one is the same
defect waiting to recur.

---

## Server Session Config (`.artalized/dev.json`)

`dev.json` is a per-project, per-developer file that anchors the runtime session for the
Artalized server. It is created automatically on first server start when an `.artalized/`
directory is found in the project tree, and is never committed (`.gitignore` excludes it).

**Schema**:

| Field | Type | Required | Description |
|---|---|---|---|
| `port` | integer | yes | TCP port the server WebSocket listener is bound to |
| `state_db_path` | string | yes | Absolute path to the SQLite state database for this project |
| `workspace_path` | string | yes | Absolute path to the Artalized workspace directory for this project |
| `log_path` | string | no | Absolute path to the file this project's server output is persisted to |

**Example**:

```json
{
  "port": 49152,
  "state_db_path": "/home/user/projects/my-app/.artalized/state.db",
  "workspace_path": "/home/user/.local/share/artalized/workspaces/my-app-a1b2c3d4",
  "log_path": "/home/user/projects/my-app/.artalized/server.log"
}
```

**Resolution rules** (applied in order by the server at startup):

1. Walk up from CWD (or `--config-dir` if provided) looking for a directory containing
   `.artalized/`. If no such directory exists, fall back to single-worktree defaults
   (port `8765`, `~/.artalized/state.db`, `/tmp/artalized-demo`) and write nothing.
2. If `.artalized/dev.json` is absent (first start): bind to port `0` to let the OS assign a
   free port, derive `state_db_path` as `<project>/.artalized/state.db`, derive `workspace_path`
   as `${XDG_DATA_HOME:-$HOME/.local/share}/artalized/workspaces/<key>/` (where `<key>` is
   `basename(<project>)` + `-` + first 8 hex chars of SHA-256 of the absolute project path),
   write `dev.json`, then start listening.
3. If `.artalized/dev.json` is present (subsequent start): read the three fields and bind to the
   persisted port. If the port is already in use, exit immediately with a diagnostic message
   naming the port and the `dev.json` path.
4. `--port` and `--db` CLI flags override the corresponding `dev.json` values for the current
   run only (transient — never written back).
5. `log_path` is supplied by the launcher through the `ARTALIZED_SERVER_LOG` environment
   variable and is written back on every start, first and subsequent alike, so a `dev.json`
   created before the field existed still gains it. A server started by hand rather than
   through `scripts/start-server.sh` has no log file and writes no `log_path`.

**Server output log**: `scripts/start-server.sh` creates `<REPO_ROOT>/.artalized/server.log`,
truncates it, prints its path, and tees the server's output into it so output appears live in the
terminal and is persisted for after-the-fact diagnosis. Anchoring the log in `.artalized/` makes
it per-worktree by construction: concurrent dev servers from different worktrees never overwrite
each other's output. Each stream is redirected through its own `tee` (`exec > >(tee -a ...) 2>
>(tee -a ... >&2)`) rather than through a `2>&1 | tee` pipeline, so stdout and stderr both reach
the log while staying separate for the caller. Because that shape keeps the final `exec`, the
server owns the launcher's PID: its exit status is the script's exit status, and a SIGTERM sent to
the script (VS Code task termination, `kill` on the script's PID) reaches the server rather than
leaving it orphaned holding the dev port. The log is gitignored.

**Relationship to demo scripts**: `demo/setup.sh` and `demo/register.sh` read `workspace_path`
and `state_db_path` from `$REPO_ROOT/.artalized/dev.json`. Both scripts exit non-zero when the
file is absent, directing the user to start the server first (via `demo/launch.sh` or
`scripts/start-server.sh`) so the config is created.

## Server Policy Config (`.artalized/server.json`)

`server.json` is the **hand-authored** companion to `dev.json`. Where `dev.json` holds
server-*generated* runtime state (port/db/workspace), `server.json` holds operator-authored
*policy*. It is optional, gitignored, and discovered via the same workspace-bounded `.artalized/`
anchor as `dev.json`.

**Schema** (every key optional):

| Key | Type | Default | Description |
|---|---|---|---|
| `host` | string | `127.0.0.1` | Bind address. |
| `hitl_interval` | integer | `1` | HitL poll interval (seconds). |
| `allowed_accounts` | list of strings | none | The accounts, by email address, that may sign in besides the owner, read at startup. `artalized people add` and `remove` decide at runtime and count more than this list. When neither admits an account, only the owner may sign in. |
| `allowed_origins` | list of strings | none | Websites whose pages may connect, such as `https://ui.example.com`. A connection that a browser makes for any other website is refused. |
| `additional_google_client_ids` | list of strings | none | Google client IDs of other apps, such as an add-on with its own Google sign-in. The server accepts a Google sign-in only when it was made for the Artalized client or for an app listed here. |
| `owner_email` | string | unrestricted | Workspace owner for admin-lifecycle endpoints. |
| `no_auth` | boolean | `false` | No-auth mode: sign-in OPTIONAL (anonymous sessions accepted). **Never enable in production.** |
| `auth_mode` | string | `oauth-personal` | AI-tool credential mode: `oauth-personal` or `api-key`. Fixed at startup; an invalid value aborts startup. |
| `registration_policy` | string | `owner-only` | Who may register workspaces/pipelines: `owner-only`, `allowlisted`, or `open`. Fixed at startup; an invalid value aborts startup. |
| `registration_allowlist` | list of strings | none | Server-level allowlist of identities permitted to register in `allowlisted` mode. Distinct from `allowed_accounts` and the per-project participant allowlist. |

**Example**:

```json
{
  "no_auth": true,
  "hitl_interval": 1,
  "auth_mode": "api-key",
  "registration_policy": "allowlisted",
  "registration_allowlist": ["dev@example.com"]
}
```

**Precedence**: CLI flag > `server.json` value > built-in default. The matching CLI flags
(`--host`, `--hitl-interval`, `--allowed-accounts-file`, `--owner-email`, `--no-auth`/`--auth`)
override the file per-run. Two flags are CLI-only. `--config-dir` is the bootstrap pointer that
*locates* the config, so it cannot live inside it. `--dev-identities` is a development-only
credential path deliberately kept out of the file, so that a checked-in or stale `server.json` can
never be what weakens identity verification — a `dev_identities` key is rejected outright by the
unknown-key check below. Unknown keys or type mismatches abort startup with a clear error.

**Auth mode**: `auth_mode` selects which credentials the underlying AI tool uses — `oauth-personal`
(an OAuth subscription) or `api-key` (an Anthropic API key). It is the *AI-tool credential mode*,
distinct from the *client connection auth* (Google OAuth + session token) above; both operate at
once. The mode is fixed at process startup: it cannot be changed at runtime. Its precedence is
`ARTALIZED_AUTH_MODE` env > `server.json` `auth_mode` > built-in default `oauth-personal` (there is
no CLI flag — the mode is an operator-fixed deployment property). The active mode is recorded as an
`auth_mode.startup` audit event and is reported read-only to authenticated clients via the
`server.info` WebSocket message (`{"type": "server.info", "auth_mode": "..."}`), which they use to
adapt their UI. Any attempt to change the mode at runtime (`auth_mode.set`) returns a structured
error `{"type": "error", "code": "restart_required", ...}`; changing the mode requires editing the
configuration and restarting the server.

**Offline loopback-trust sign-in**: the default mode (`oauth-personal`) is usable fully offline on
the local workstation. Every client authentication normally verifies a Google `id_token`, and that
verification fetches Google's signing certificates over HTTPS on each attempt — a client with no
network reachability to `www.googleapis.com` cannot obtain a session at all. A loopback connection
(`127.0.0.1`, `::1`, `localhost`) that sends an `auth` message with no `id_token` is the offline
signal, and the `artalized` command and the desktop client always sign in this way on the server's own computer: obtaining a real Google `id_token` is itself a network round-trip, so a genuinely offline
client cannot have one to offer. That connection is trusted as the workspace owner with no call to
Google, mirroring the localhost-trust model `is_owner_caller` already applies to mutation
authorization. The minted session carries the configured `owner_subject` / `owner_email` when
present (preserving audit-trail continuity with the real owner), or a synthetic `local-owner`
identity (`user_sub="local-owner"`, no email) when neither is configured. This bypass never applies
outside `oauth-personal` mode, never applies to a request that a tunnel or proxy on this computer
passed on (`connection_trust.is_addressed_locally`), never applies to a non-loopback caller (which always verifies
normally), and never applies to a caller that does present an `id_token` — that caller is always
verified, on any host. If Google verification is attempted (a non-loopback caller, `api-key` mode,
or a loopback caller presenting a real token) and the network is unreachable, the server returns a
structured `auth_error` (`code: "verification_unreachable"`) rather than raising an unhandled
exception or dropping the connection.

**Registration policy**: `registration_policy` gates the `register_pipeline` path — the call that
accepts a caller-supplied workspace filesystem path and creates a pipeline record for it. Three
modes: `owner-only` (default — only the workspace owner, resolved by the same localhost-trust /
`owner_subject` rule that gates the other mutation paths, may register), `allowlisted` (the owner
plus any identity in `registration_allowlist` may register), and `open` (any authenticated caller
may register). The owner is an always-permitted baseline in every mode, so tightening the policy
can never lock the owner out. `registration_allowlist` is a dedicated server-level list, distinct
from `allowed_accounts` (which gates *authentication*) and from the per-project participant
allowlist (which gates *multi-user write*); the registration gate never reads or writes the
per-project store. Like `auth_mode`, the policy is fixed at startup — it is server.json-only (no
CLI flag) and an unknown value aborts startup naming the offending value (Fail Fast at Startup).
The active policy is reported read-only via `server.info`
(`{"type": "server.info", ..., "registration_policy": "..."}`).

Registration captures the registrant's verified identity on the pipeline record. On restart every
persisted pipeline is re-validated against the active policy using that captured identity: a
pipeline whose registrant no longer satisfies the policy is **quarantined** — retained in the store,
flagged, and refused execution by every trigger path (API, scheduler, auto-start) — rather than
silently grandfathered or destroyed. The owner re-authorizes by adjusting the policy/allowlist and
restarting, which clears the flag on any pipeline that again satisfies the policy. Server-internal
registrations (dev-workspace / demo auto-registration) carry no external identity and are never
quarantined.

**No-auth mode**: when `no_auth` is true (file or `--no-auth`), the WebSocket API accepts
connections with no verified identity — a `resume` with a missing/unknown `session_token` succeeds
and any handler may be called with no handshake, all sharing one synthetic `anonymous` session.
This unblocks the autonomous e2e runner (`demo/run-tests.sh --no-auth`) with no prior UI login. As
a safety guard the server refuses to bind a non-loopback `host` while no-auth mode is active and
prints a no-auth-mode banner at startup.

**Dev identity fixture**: `--dev-identities <path>` (CLI-only, development only) verifies `id_token`
values against a local JSON fixture — `{"identities": [{"token": ..., "sub": ..., "email": ...}, ...]}`
— instead of the real identity provider. It exists because the governed add-on surfaces (add-on
classification, allowlisting, capability grants) only engage with two or more *distinct* verified
identities connected at once, which is otherwise unreachable without two production accounts.
Unlike no-auth mode it does **not** waive authentication: it replaces the credential the verifier
accepts and every downstream gate runs unchanged, so any caller knowing a fixture token
authenticates as that identity. Three guards bound it: the fixture must define at least two
distinct identities, the server refuses to bind a non-loopback `host` while it is active, and it is
mutually exclusive with `--no-auth` (whose single anonymous session carries no email claim, so no
identity-derived behavior could engage). A startup banner names the loaded identities. **Never
enable it in production.**

**Client-visible server info**: the `server.info` message reports the read-only startup properties a
client cannot otherwise infer — `auth_mode` and `registration_policy` described above, plus
`no_auth` and `dev_identities`, the two flags describing how the server establishes a caller's
identity. A client whose behavior depends on identity reads these rather than assuming: on a
`no_auth` server no connection can ever be classified as an add-on, so a client built to exhibit
add-on gates can refuse such a server up front instead of narrating gates that cannot engage; and on
a `dev_identities` server the identities came from a local fixture, so nothing observed there is
evidence about a production deployment.

**Managed tunnel**: when started with `--tunnel cloudflare` (plus `--remote-access`), the server owns
the `cloudflared` child process. `artalized_server/tunnel_config.py` resolves and validates the
settings and checks prerequisites before any socket is bound; `artalized_server/tunnel.py` is an
asyncio supervisor that spawns `cloudflared` after the server is listening, watches its output for
the public address, restarts it with bounded exponential backoff after a crash, and terminates it
during graceful shutdown so no orphan survives. The address is exposed through the startup banner
and the additive `server.info` fields `tunnel_status` and `tunnel_url`. The tunnel changes none of
the remote-access security properties: a tunneled caller still reaches the server on loopback and
must authenticate as the owner subject.
