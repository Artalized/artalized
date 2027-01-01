# Node Types

Per-node-type reference documentation for the pipeline DAG. Each file documents its node type's
purpose, properties (with types, defaults, and validation rules), lifecycle, at least one
example YAML snippet, and common gotchas. The authoritative supported node-type list is the
`NodeType` enum in `pipeline/artalized_pipeline/models.py`.

For cross-cutting concepts that apply across multiple node types — context layering, the
multi-output channel grammar, `when:` conditional-execution gates, deterministic edge conditions,
bounded retry, the variable scope model, and the extension sandbox — see
[doc/design.md](../design.md), which each per-type file links to where relevant rather than
duplicating.

For choosing between node types, session modes, model tiers and gating -- not what each property
means -- see [the pipeline authoring handbook](../pipeline-authoring.md).

Two of those cross-cutting concepts are node *fields*, not new rows in the table below:
a deterministic edge condition (the `input:` object form `{from, when}`) and a `retry:` block are
each legal on any node type whose consuming shape they fit — the object `input:` form on any
node's `input:` map entry, `retry:` on any node with a resolvable, non-empty output schema. Neither
is restricted to one row of this table, so both are documented once, in
[doc/design.md](../design.md#deterministic-edge-conditions), rather than duplicated across every
node type that happens to use one.

A required edge (`required: true` in the same object `input:` form) is a field of the same kind: it
makes a node skipped with its producer, so a choice's arm is skipped as one branch. It is documented once, under
[Required edge](../design.md#required-edge), and isolated in the reference pipeline
`example-required-edge.yaml`.

`retry_budget:` is a third such field but, unlike the two above, is restricted to one row: it is
the ceiling on how many times an agent's own captured outputs may be re-prompted after failing
schema validation, so it is documented on [`agent`](agent.md#output-schema-retry-vs-region-retry)
alongside the contrast with `retry:`, which it is routinely confused with.

`capabilities:` (declarative per-node network/credential/executable requests, answered by
operator policy — never a self-grant) is declarable in full on [`script`](script.md#capabilities)
nodes (its `executables` may include names a generating extension declares, granted per generated pack), and `credentials` alone on [`agent`](agent.md#credentials) nodes; every other type either
already holds these grants or executes no extension code, so the field is rejected there at
validation.

`side_effects:` (what replaying a recorded execution of the node may touch: `none`, `workspace` or
`external`, with a missing value meaning `external`) is accepted on the executable types --
[`script`](script.md), [`agent`](agent.md),
[`agent_router`](agent_router.md) and [`review`](review.md) -- and refused at startup on `start`, `watch`,
`merge`, `fan-out` and `pipeline`, which cannot be replayed on their own. Each executable type's
Gotchas section describes how the value shapes its replay.

| Node type | Summary |
| --- | --- |
| [`start`](start.md) | Manual trigger entry point; declares a run-lane and its concurrency policy, optionally counted per `concurrency_key` |
| [`watch`](watch.md) | Monitors an external condition; entry-point trigger or mid-pipeline suspendable gate |
| [`agent_router`](agent_router.md) | Conditional-branching primitive; an LLM contract picks one of several downstream branches |
| [`script`](script.md) | Deterministic shell/script execution — no LLM invoked |
| [`agent`](agent.md) | LLM-backed execution via a workflow-pack contract and/or an inline prompt |
| [`pipeline`](pipeline.md) | Invokes another pipeline as a nested sub-run (bare or `<pack>:<id>` reference), with a bounded I/O boundary, an optional handed-down AI-tool session and an optional `capture_ending` that turns the callee's declared ending into the `ended`, `end_status` and `end_message` outputs so the caller continues |
| [`fan-out`](fan-out.md) | Splits execution into N branches (static or dynamic, parallel or sequential) over an interior subgraph |
| [`merge`](merge.md) | Joins branches back together — a fan-out synchronization barrier, or an agent_router-branch convergence join |
| [`review`](review.md) | Pauses for a human approve/reject decision on a producer's output, with reject-and-rerun loop-back |

## The state probe and assumed nodes

A pipeline may declare one pipeline-level `state_probe:` block (not a node): a `script` or a
`command`, plus `capabilities`, with no timeout key (the engine applies the published limit). The
probe is a script, never an agent. It prints the probe result (`state-probe-result.schema.json`,
version 1): per node `done` with its outputs and evidence, `not_done` or `undecided`, and any
contradictions. A node a run starts past, whose outputs an entry plan supplies, becomes an
**assumed node run**: it executes nothing, reads `assumed: true`, and its outputs are the supplied
ones. See [Starting From Existing Work](../server-websocket-api.md#starting-from-existing-work-runsenter-entry-plans-and-the-state-probe).

## Properties shared by every node type

`_parse_node` (`pipeline/artalized_pipeline/engine.py`) reads these keys on every node type, so
they are documented here once rather than repeated per type. Each per-type file keeps a row only
where a key carries type-specific meaning.

| Property | Required | Type | Default | Validation | Honored on |
| --- | --- | --- | --- | --- | --- |
| `input` | No | mapping of param name to expression string, or to an object `{from, when}` | `{}` (no upstream dependencies) | Must be a mapping; the string and list forms are refused. Keys must be non-empty strings; an object value must declare `from` (a scalar) and may declare only `from`, `when` and `required`; a `when` is a `nodes.<id>.<key>` condition or a conjunction of conditions (`&&`) with at least one node clause, all reading the producer `from` names. Expression references are checked at startup | both paths |
| `when` | No | string (a `config.<key>` comparison, or several joined by `&&`) | none (node always runs) | Parsed at load time; syntax errors refuse the pipeline, including `\|\|`, parentheses and `!`, and a `nodes.<id>.<key>` clause (a node gate is decided at startup, so it reads config only). Every clause is checked at startup: an unknown key or an operand type mismatch is refused naming the node and the clause. The node runs only when every clause holds. A chain of single gates is not equivalent, because the first false gate prunes the second gating node with everything below it (see [conjunction](../design.md#conjunction-)) | both paths |
| `when_false` | No | `prune` \| `continue` | `prune` when `when` is declared | Any other value is refused; refused when the node declares no `when` | both paths |
| `retry` | No | mapping with `max_attempts`, `from`, `when` | none (no bounded retry) | All three keys required and no others; `max_attempts` a non-bool integer, at startup also `>= 0`, or a mapping `{setting, offset}` taking the run's value of a declared integer setting plus an integer offset (default 0), resolved at run start, refused at startup when the setting is undeclared, not a number or not a whole number, or the sum is below 0; `from` a non-empty string naming an ancestor node in the same branch scope as this node (inside a fan-out branch: a step of that branch, not the fan-out or a step before it; never a step inside a fan-out this node is not in); `when` a `nodes.<own id>.<key>` expression or a conjunction of them (`&&`), whose node clauses all read the node's own outputs and which may also carry `config.<key>` clauses. Refused at startup on a node with no declared outputs | both paths |
| `delivery_verdict` | No | mapping with `output` and `reason` | none (the node does not decide delivery) | Both keys required and no others, each a non-empty string. At startup `output` must name one of the node's own declared outputs, an `enum` of exactly `pass` and `fail`; `reason` one of its declared `string` outputs; a second node declaring it is refused. A run whose deciding node reports `fail` ends the terminal `incomplete` status, recording `<node>: <reason>`; downstream nodes still run. Sits beside `result`, which carries text and does not affect run status | both paths |
| `ends_run` | No | mapping with `status`, `message` and optionally `when` | none (the node does not end the run) | `status` and `message` required. `status` is `completed`, `halted` or `failed`; `message` a non-empty string that may carry `${...}` expressions, resolved when the node completes (an expression with no value, such as the output of a node that did not run, reads empty rather than failing the ending). `when` limits the ending to one of the node's own outcomes and declares exactly one of `channel` (a routing channel the node's routing block declares; it holds when the node's exit signal selected that channel) and `output` with `equals` (a typed output of the node and a value of its type; it holds when the node recorded that value); no other key. At startup valid on `script` and `agent` nodes outside a fan-out branch, and a `when` is refused naming the node when its channel is not declared by the routing block, its output is not a declared output, its `equals` does not fit the output's type, or the node declares neither a routing block nor typed outputs. When the node completes (and `when`, if declared, holds) the run ends with that status and message, both recorded on the run (`end_status`, `end_message`); no node not yet reached runs, and no node failure is recorded. When `when` does not hold the node routes along its edges as if it declared no ending. `halted` settles as the terminal `incomplete` run status, `failed` fails the run with the message. A callee pipeline's ending ends the whole run, unless the calling `pipeline` node declares `capture_ending` for its status (see [`pipeline`](pipeline.md)). A stubbed traversal applies a channel condition to the channel the stubbed node fires and treats an output condition as not holding | both paths |
| `non_interactive` | No | mapping with exactly one of `outputs` and `ends_run` | none (the node takes no non-interactive outcome) | Valid on a gate only: a `review` node, or an `interactive: true` `script` or `agent` node, outside a fan-out branch. `outputs` is a non-empty map of the node's own declared output keys to values satisfying its schema (not valid on `review`); `ends_run` takes the `status`/`message` shape above. When the run is non-interactive the gate takes this outcome with no prompt and does not run; when the run is interactive the gate asks the human as usual. A run is non-interactive when it is launched with the run flag, or when a pipeline it runs receives an input named `non_interactive` with a true value (`true`, `1`, `yes`) | both paths |
| `uuid` | No | string (v4 UUID) | none (the short `id` is the storage key) | Must match the UUID pattern; editor-managed, so a hand-authored node normally omits it | both paths |
| `group` | No | string | none (the node is in no group) | Must be a non-empty string, trimmed; a blank or non-string value is refused naming the node. Changes only what the run monitor draws. See [Node groups](#node-groups) | both paths |
| `headline` | No | string | none (no headline emitted) | Must be a non-empty string when present | both paths |
| `result` | No | boolean | `false` | Must be a boolean | both paths |
| `produces` | No | mapping with `in_band` (boolean) and `out_of_band` (list of path strings) | `in_band: true`, `out_of_band: []` | `in_band` must be a boolean; `out_of_band` a list of non-empty strings; at least one of the two must be declared | both paths |

`model` is also read by `_parse_node` for every node type, and `_validate_node_model` checks a
declared value against `llm_model_mapping.json` on every type. Only `agent` and
`agent_router` consume it at run time; on any other type it is accepted, validated and
ignored. It is documented on [`agent`](agent.md#properties).

### Node groups

`group` names the group a node belongs to, and the run monitor draws a group as one node that opens and
closes. The pipeline-level `groups` block, beside `nodes`, puts one group inside another:

```yaml
pipeline:
  groups:
    Publish:
      parent: Release
  nodes:
    package:
      type: script
      group: Release
      script: echo package
    sign:
      type: script
      group: Publish
      script: echo sign
```

- A group exists when a node, a `groups` entry or a `parent` names it, so `Release` needs no entry here.
  An entry may be empty, and `parent` is its only key.
- Names are display names: trimmed, compared exactly and unique within the pipeline.
- Startup validation refuses a blank name, two entries whose names are equal after trimming, and a parent
  cycle, naming the group.
- Groups do not change the order of the nodes, their gates or their results.
- A pack whose pipelines use either key declares `node.group` under
  [`requires`](../artifacts.md#requires-the-platform-features-a-pack-needs) in its manifest.

The reference pipeline `example-group.yaml` isolates both keys. The
[`runs.dag` reference](../server-websocket-api.md#node-groups-group-and-groups) states how a client draws
them.

### Resolution-path convention

A node reaches the engine through one of two paths:

- **Prefab** (`prefab: <pack>:<node>` or `extended/<name>`): the bundle's `node.yaml` is merged
  into the raw node before `_parse_node` runs, so every property it declares is honored.
- **Pipeline node** (`contract:` plus a binding): the pipeline YAML node is the only source of
  execution fields. The bundle's `node.yaml` is not re-read for them; `model` and `context` are
  refused there at startup. See
  [`agent`](agent.md#where-modelcontext-are-honored) for the full statement.

Every per-type property table uses the canonical six-column header
`| Property | Required | Type | Default | Validation | Honored on |`, and its `Honored on` cell
takes exactly one value from a closed vocabulary:

| Value | Meaning |
| --- | --- |
| `both paths` | Honored when declared on a pipeline node and when merged in through a prefab |
| `prefab only` | Honored only when merged in through a prefab bundle |
| `pipeline node only` | Honored only when declared on the pipeline node; a bundle declaration is refused or ignored |
| `n/a -- not resolvable through prefab/binding` | The node type never resolves through `prefab:` or a binding, so the question does not arise |

## Session control on AI-invoking nodes

`agent` and `agent_router` nodes invoke an AI tool, and both accept the
same session-control fields, documented once on [`agent`](agent.md#properties):
`context: fresh | shared | fork` with `base_session`, `tools:` — the built-in tools the
invocation may use — and `mcp_servers:` / `instruction_files:` / `context_sources:` — what an
isolated invocation loads back in. `context: fork`, `tools:`, `mcp_servers:`, `instruction_files:`
and `context_sources:` are refused on every other node type.

## Pipeline-level agent environment

`agent_environment` is a pipeline-level field, beside `binding_profile`:

| Value | Meaning |
| --- | --- |
| `isolated` (default) | Nothing ambient loads: an invocation sees the engine's own `mcp__artalized__*` tools and exactly what the pipeline declares — node bundles, pipeline context, inputs |
| `ambient` | The AI tool's own discovery applies: the workspace's and user's instruction files (`CLAUDE.md`, `CLAUDE.local.md`, rules), settings, plugins and MCP servers load into every invocation. Requires `agent_environment_reason` |

A pipeline that declares no `agent_environment` runs every AI-invoking node isolated
(REQ-PIPELINE-117). A pipeline whose nodes need what isolation removes declares `ambient` and states
why in `agent_environment_reason`:

```yaml
pipeline:
  id: my-pipeline
  agent_environment: ambient
  agent_environment_reason: "Its node dispatches a project subagent, which isolation removes."
  nodes:
    # ...
```

Startup refuses an `ambient` declaration with no reason or an empty one, and refuses a reason on
a pipeline that is isolated or declares no environment, so a reason never outlives the declaration
it justified.

`isolated` is what keeps an unrelated framework's instructions, a developer's personal memory
file or an unused MCP server's tool definitions out of every turn a node takes. It is supported
for `ai_tool: claude` (`--setting-sources "" --strict-mcp-config`). An explicit
`agent_environment: isolated` on another AI tool is refused at dispatch rather than run with its
ambient context. An undeclared environment on a real AI tool that cannot isolate is refused at
startup, naming the pipeline and telling the author to declare `ambient` with a reason; stand-in
tools (mock, noop, scripted, in-process) load nothing ambient and are exempt. Two consequences to
plan for: a node that falls back to a `/skill` slash command (no node bundle) cannot resolve it,
because project skills do not load, so its pipeline declares `ambient` with that reason
(the retired wrapper packs did); and any context a caller used to supply through project memory must
arrive as a declared pipeline input.

### Selecting what an isolated pipeline loads

Isolation need not be all or nothing (REQ-PIPELINE-085, REQ-PIPELINE-124). Three positive lists,
declared on the pipeline as every AI-invoking node's default or on a node to replace that default,
opt specific context back in:

| Field | Loads | Resolved from |
| --- | --- | --- |
| `mcp_servers` | The named MCP servers, beside the engine's own, each pre-allowed | The workspace's `.mcp.json`, then the user's `~/.claude.json` (top level and the workspace's `projects` entry); the workspace wins on a name clash |
| `instruction_files` | The matched files' content, appended to the system prompt of every invocation | Workspace-relative paths or globs (`**` allowed), confined to the workspace; every entry must match a file |
| `context_sources` | The named presets' files, appended to the system prompt of every invocation the same way: `project_memory` (`CLAUDE.md`, `.claude/CLAUDE.md`), `local_memory` (`CLAUDE.local.md`), `rules` (`.claude/rules/**/*.md`) | The workspace only; a preset whose file is absent loads nothing and is reported, never refused |

```yaml
pipeline:
  id: my-pipeline
  agent_environment: isolated
  mcp_servers: [atlassian]
  instruction_files: [CLAUDE.md, ".claude/rules/*.md"]
  context_sources: [project_memory, rules]
  nodes:
    fix:
      type: agent
      contract: my-fix
      mcp_servers: []        # this node loads no MCP server
      context_sources: []    # and no project context preset
```

`context_sources` is the lenient counterpart of `instruction_files`: it names a kind of project
context instead of a path, so a pipeline does not spell out file locations and still starts in a
workspace that lacks one of them. For `project_memory` and `local_memory` the block between a
tool's markers (`<!-- >>> <tool> managed >>> -->` to `<!-- <<< <tool> managed <<< -->`)
is left out of the loaded text, and a file with no complete marker pair is delivered whole and
noted. Nothing outside the workspace is read: there is no user-level preset, and a preset match
whose real path leaves the workspace is skipped and recorded. A node value replaces the pipeline
value, `[]` loads none, and the precedence for each field is node, then pipeline (a project overlay
included), then the [workspace default](#workspace-default-agent-context).

Startup refuses, naming the node: a server configured nowhere (or the engine's own
`artalized`); an instruction-file entry that matches no file, is absolute, contains `..` or
resolves outside the workspace; a `context_sources` name that is not a known preset; any of the
three fields on an `ambient` pipeline, where it would be inert (a pipeline that declares no
environment is isolated, so the lists are valid there); and any of them for an `ai_tool` other
than `claude`. Stand-in AI tools (mock, noop, scripted)
load nothing and skip resolution. The `example-isolated-context` reference pipeline demonstrates
`mcp_servers` and `instruction_files`, `example-context-presets` demonstrates `context_sources`, and
`example-optional-instruction-files` demonstrates `optional_instruction_files`, the list of files a
node loads only when the workspace holds them
([field reference](agent.md#properties)).

### Overlaying agent context from the project

A project adds or changes `mcp_servers`, `instruction_files`, `context_sources` and `tools` on a
pack pipeline without owning a copy of it (REQ-PIPELINE-120). It commits an overlay file naming only the delta:

```yaml
# .artalized/overlays/<pack>/<pipeline>.yaml
mcp_servers: [playwright]          # pipeline-level default for every AI-invoking node
tools: [Read, Grep]                # pipeline-level default for nodes that declare no tools
context_sources: [project_memory]  # pipeline-level default for every AI-invoking node
nodes:
  walkthrough:                     # per node id, the same four fields
    mcp_servers: [playwright]
    tools: [Read, Bash]
    context_sources: [rules]
```

The engine merges the overlay onto the resolved pipeline in memory at load time, for a top-level
run and for the same pipeline run as a nested `type: pipeline` node alike. A node entry replaces
that node's list, a pipeline entry replaces the pipeline default, and lists are replaced, never
appended; a pipeline-level `tools` entry is the default for every AI-invoking node that declares no
`tools`, the inheritance rule `mcp_servers`, `instruction_files` and `context_sources` follow. The
pack's file is never rewritten, and install, deploy and prune never write to or delete `.artalized/overlays/`.

Startup refuses, naming the overlay file and entry: a node id the pipeline does not have, any field
outside the four (nodes, edges, `when:` gates, fan-out, `model`, `context`, `base_session`,
`agent_environment` and anything else), an MCP server configured nowhere, a `context_sources` name
that is not a known preset, and `mcp_servers`, `instruction_files` or `context_sources` on a
pipeline that runs `ambient`. A node entry on a node that invokes no AI
tool is refused too. A project overlay needs no pack-capability grant: it is committed at the same
trust level as the workspace's `.mcp.json`, which still has to configure the server. A pipeline
that belongs to no pack takes no overlay, and an overlay for a pack or pipeline that is not
installed is never read.

Each run records the overlays it applied on its run row (`runs.applied_overlays`: file, content
hash and the AI-invoking node ids whose effective values it changed; nodes that invoke no AI tool inherit nothing
from the overlay and are never listed), and a node's definition hash covers the merged configuration,
pipeline-level values it inherits included, so a difference in behavior or token cost is
attributable to the overlay. The overlay files are read once when the outermost run starts, so an
edit never changes a run in flight and takes effect from the next run. The
`example-project-overlay` reference pipeline demonstrates the construct; see
[the handbook](../pipeline-authoring.md) for when to choose an overlay.

### Workspace default agent context

A workspace sets the `context_sources` and `instruction_files` its isolated pipelines load by
default in `.artalized/agent-context.yaml` (REQ-PIPELINE-124), so a project chooses its context once
instead of overlaying every pipeline:

```yaml
# .artalized/agent-context.yaml
context_sources: [project_memory, rules]
instruction_files: [requirements/prd.md, requirements/trd.md]
```

- **Keys**: only `context_sources` and `instruction_files`, each a list of non-empty strings; any
  other key, a non-list value or an unknown preset name is refused at startup naming the file and
  the entry.
- **Lowest precedence**: the default applies to a node only when neither the node, nor its pipeline
  (a project overlay's values included), declares that field. A node or pipeline value, including
  `[]`, wins whole; lists are never merged across levels.
- **Isolated pipelines only**: an ambient pipeline already loads the project's configuration, so the
  default is neither applied to it nor refused on it, unlike the same fields declared on the
  pipeline.
- **Strict file entries**: the `instruction_files` entries follow the strict rule of the field
  itself, so one that matches no file, is absolute, contains `..` or resolves outside the workspace
  refuses every isolated pipeline the workspace starts. The `context_sources` presets stay lenient.
- **Read once per run**: the file is read through the run's snapshot when the outermost run starts,
  so an edit never changes a run in flight and takes effect from the next run.
- **Survives deploys**: it is committed to the target repository and never written or deleted by
  deploy, install or prune, like `.artalized/overlays/`.
- **Recorded with its level**: each run records, per node, the effective sources and the level each
  came from on `runs.agent_context_sources`: `node`, `overlay:node`, `pipeline`,
  `overlay:pipeline` or `workspace`. A difference in behavior or prefix cost is attributable to the
  default by that level.

The `example-context-presets` reference pipeline demonstrates the precedence.

## Maintenance

Any PR that adds or changes a node type must update the corresponding `doc/nodes/<type>.md` file
in the same PR.
