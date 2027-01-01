# `agent` node

## Purpose

An `agent` node invokes an LLM through the configured AI tool CLI (e.g. `claude`) — either via a
workflow-pack `contract` (a named, versioned skill resolved through the binding file) or an
inline `prompt:` string, or both together. This is the primary LLM-backed execution primitive;
it superseded the earlier `workflow` node type (renamed by commit `fcbd0f7e`).

## Properties

`agent` nodes use the general `PipelineNode` fields (`pipeline/artalized_pipeline/models.py`);
validated by `engine.py::_parse_node` and `_validate_node_type_fields`.

| Property | Required | Type | Default | Validation | Honored on |
| --- | --- | --- | --- | --- | --- |
| `contract` | One of `contract`/`prompt`/`prompt_file` | string | — | Resolved through the active binding to a real or mock implementation; `skill:` is rejected (removed in favor of `contract:`) | both paths |
| `prompt` | One of `contract`/`prompt`/`prompt_file` | string | — | Inline instruction string; may be set together with `contract`, never together with `prompt_file` | both paths |
| `prompt_file` | One of `contract`/`prompt`/`prompt_file` | string | — | File-sourced alternative to `prompt`: a pack address (`<pack>:<relative/path>`) or workspace-relative path of a file whose contents are the instruction text. Mutually exclusive with `prompt` (declaring both is a startup error naming the node); may be set together with `contract`, exactly like `prompt`. An address that resolves to no file is refused at startup; the file is read when the node executes and used verbatim | both paths |
| `interactive` | No | boolean | `false` | Only valid on `script` and `agent` nodes — advertises the `human_input` MCP tool for a human-in-the-loop dialogue | both paths |
| `interpolate_inputs` | No | boolean | `false` | Only valid on `agent` nodes — when `true`, this node's resolved `input:` values are embedded directly into the prompt at build time instead of the `read_input` round trip. Opt-in and per node; both modes coexist on the same pipeline with no code change between runs. In either mode, an input whose map entry carries a `when:` edge condition is delivered with a note that the condition held | both paths |
| `single_shot` | No | boolean | `false` | Only valid on `agent` and `agent_router` nodes; declares that the node only turns a short input into a short output, so the binding may serve it without a Claude Code session. Refused at startup beside a node-level `tools`, `mcp_servers`, `interactive: true` or a `context` other than `fresh`. Implies input interpolation (see [Single-shot nodes](#single-shot-nodes-single_shot)) | both paths |
| `batch` | No | boolean | `false` | Only valid on `agent` nodes that also declare `single_shot: true`; submits the node as a request of the Anthropic Message Batches API, which runs it asynchronously at a reduced price, and the run waits for the result (REQ-PIPELINE-131). Refused at startup on any other node | both paths |
| `output_delivery` | No | `write_output` \| `final_message` | `write_output` | Only valid on `agent` nodes, and a `final_message` node must declare at least one output key (a node declaring none is refused at startup). `write_output` records each key through the `write_output` MCP tool. `final_message` takes them from one fenced `json` block ending the node's final message, validated exactly as `write_output` is, and gives the node no `write_output` directive (REQ-PIPELINE-116). Opt-in and per node; both modes coexist on the same pipeline with no code change between runs. See "Returning outputs in the final message" below | both paths |
| `context` | No | `fresh` \| `shared` \| `fork` | `fresh` | `fresh` starts a new AI-tool session; `shared` continues a prior agent (or contract-bound agent_router) session, chosen by `base_session`, extending it; `fork` starts from a copy of that session and leaves it unchanged, so any number of nodes — concurrent fan-out branches included — can build on one prepared base. Read from the **pipeline node** only — see "Where `model`/`context` are honored" below | both paths |
| `cache_ttl` | No | `5m` \| `1h` | node, else pipeline-level `cache_ttl:`, else the engine default (`ARTALIZED_DEFAULT_CACHE_TTL`, built-in `5m`; `none` disables it) | Explicit prompt-cache retention window for this node's spawned claude subprocess (REQ-PIPELINE-088). A node's own value overrides the pipeline-level default declared on the top-level `pipeline:` block; any other value is rejected at load time. Only valid on nodes that invoke an AI tool (`agent`, `agent_router`) | both paths |
| `model_reason` | No | string | none | Why this `shared`/`fork` node deliberately runs on a different model than its base session (REQ-PIPELINE-095). Silences the startup cross-model warning; no runtime effect | both paths |
| `base_session` | No | `predecessor` \| `<node id>` \| `inputs.<name>` | `predecessor` | Only valid on a `shared`- or `fork`-context node (or on a `pipeline` node). `inputs.<name>` names a `type: session` pipeline input. Names which prior session to continue or fork: the literal `predecessor` (or omitting the field) uses the first upstream node, in input declaration order, that records a session — scripts, the start node and fan-out nodes are skipped, and the choice is the same in every run — while a node id uses that node's session instead, letting a downstream node share a base its own intervening siblings do not. A node with no session-bearing upstream is refused at startup; declare it `fresh` or name its base. A fan-out branch that forks must name its base: its only upstream is usually the fan-out node, which records no session | both paths |
| `tools` | No | list of tool names | the AI tool's full default set (or the pipeline-level `tools` a project overlay sets) | The built-in tools this node's AI tool may use (e.g. `[Bash, Read]`), passed as its only available tools and pre-allowed, so the node's permissions come from this declaration rather than the workspace's settings. The engine's own `mcp__artalized__*` tools are always available. Supported for `ai_tool: claude` only; any other tool is refused at dispatch | both paths |
| `mcp_servers` | No | list of MCP server names | the pipeline-level `mcp_servers` (set in the pipeline file or by a project overlay) | Under `agent_environment: isolated` (the default), the MCP servers this node loads back in (REQ-PIPELINE-085), resolved by name from the workspace's `.mcp.json` and then the user's `~/.claude.json`, added beside the engine's own server and pre-allowed (`mcp__<name>`). Replaces the pipeline-level list; `[]` loads none. An unconfigured name or `artalized` is refused at startup naming the node; so is the field on an ambient pipeline or for any `ai_tool` other than `claude` | both paths |
| `context_sources` | No | list of preset names: `project_memory`, `local_memory`, `rules` | the pipeline-level `context_sources` (set in the pipeline file or by a project overlay), else the workspace default in `.artalized/agent-context.yaml`, else none | Under `agent_environment: isolated` (the default), the named workspace-context presets this node loads into its system prompt on every invocation, resumed sessions included (REQ-PIPELINE-124), the same way `instruction_files` loads. `project_memory` is the workspace `CLAUDE.md` (and `.claude/CLAUDE.md`), `local_memory` is `CLAUDE.local.md`, `rules` is every `.claude/rules/**/*.md`. Presets resolve **leniently**: a preset whose file the workspace does not hold loads nothing and is reported on the run record, never refused. For `project_memory` and `local_memory` a block a tool manages, between the markers `<!-- >>> <tool> managed >>> -->` and `<!-- <<< <tool> managed <<< -->`, is left out of the loaded text; a file with no complete marker pair is delivered whole and noted. A match whose real path leaves the workspace is skipped and recorded. Replaces the pipeline-level list; `[]` loads none. Precedence is node, then pipeline (a project overlay's values included), then the workspace default. An unknown preset name is refused at startup naming the node; so is the field on an ambient pipeline or for any `ai_tool` other than `claude` | both paths |
| `instruction_files` | No | list of workspace-relative paths or globs | the pipeline-level `instruction_files`, else the workspace default in `.artalized/agent-context.yaml` | Under `agent_environment: isolated` (the default), the workspace files this node loads into its system prompt on every invocation, resumed sessions included (REQ-PIPELINE-085). `**` is allowed; matches load sorted and de-duplicated, each under a heading naming its path. Replaces the pipeline-level list; `[]` loads none. Strict, unlike `context_sources`: an entry matching no file, an absolute entry, a `..` segment or a match resolving outside the workspace is refused at startup naming the node; so is the field on an ambient pipeline or for any `ai_tool` other than `claude`. A `.md` file's YAML frontmatter is removed (see Gotchas) | both paths |
| `optional_instruction_files` | No | list of workspace-relative paths or globs | the pipeline-level `optional_instruction_files`, else none (no workspace default, no project overlay) | Under `agent_environment: isolated` (the default), workspace files this node loads **when present**: a pack's fixed place for a project to add context (REQ-PIPELINE-150). It never replaces or alters `instruction_files`. An entry matching no file loads nothing and does not fail startup; a match whose real path leaves the workspace is skipped and recorded as `resolves_outside_workspace`. Matches load after every `context_sources` and `instruction_files` file and are read again on every invocation, so a file created or edited between invocations takes effect. A file also reached by a preset or an `instruction_files` entry loads once, at its earlier position. Replaces the pipeline-level list; `[]` loads none. An absolute entry or a `..` segment is refused at startup; so is the field on an ambient pipeline or for any `ai_tool` other than `claude` | both paths |
| `additional_context` | No | string | — | Layered on top of pipeline context for this invocation | both paths |
| `model` | No | string | none — no `--model` flag is passed, so the AI tool's own default model applies | Optional per-node model hint with no contract or binding fallback, a key of `.artalized/llm_model_mapping.json` (an unknown key is a startup error). Read from the **pipeline node** only — see "Where `model`/`context` are honored" below | both paths |
| `model_when` | No | mapping with exactly `when` and `model` | — | Takes `model` instead of the node's own `model:` while `when` holds: a `nodes.<id>.<key>` condition, or a conjunction of them, over declared outputs of upstream ancestors, decided when the node is dispatched. See "Choosing the model during a run" below | both paths |
| `output_schema` (via `outputs:`) | No | map | `{}` | Typed output schema — only accepted on an inline-`prompt:` agent (no `contract:`); a contract-based agent sources its schema from the contract JSON file, and declaring `outputs:` alongside `contract:` is a startup error | both paths |
| `headline` | No | string | — | Concise progress line emitted when the node starts; supports the same variable interpolation as `input:` values | both paths |
| `result` | No | boolean | `false` | Marks this node's output as (one of) the pipeline's run result | both paths |
| `produces` | No | map | `in_band: true`, no out-of-band paths | Declares in-band/out-of-band output shape for a downstream [`review`](review.md) node | both paths |
| `working_directory` | No | string (a path or `${...}` expression) | none (the agent starts in the run's execution root) | Non-empty string. Valid on `agent` and `pipeline` nodes only. Resolved with the node's own scope when the node starts; a relative path is taken against the execution root. The directory must exist and lie inside the workspace or the run's execution root, otherwise the node is refused before it starts (a literal absolute path outside the workspace is refused at startup). The agent starts in that directory, so the first file it reads by a relative path resolves there. A linked worktree there resolves its config root to the workspace's, so generated packs, fetched packs, schemas and scripts are still read from the workspace's root: see [Config root](../configuration.md#config-root-config_root) | both paths |
| `retry_budget` | No | integer | engine-wide default (`ARTALIZED_AGENT_OUTPUT_RETRY_BUDGET`, 2) | Per-node ceiling on output-schema re-prompts, `0`-`10`. Only valid on `agent` nodes. `0` fails on the first non-conforming write with no re-prompt. **Not** the `retry:` region-retry block — see "Output-schema retry vs region retry" below | both paths |
| `capabilities` | No | map | none declared (deny-by-default) | `credentials` and `repositories` only (lists of names): `credentials` are the host credentials this node asks for, answered by operator policy, never a self-grant; `repositories` are the declared repositories whose checkout, linked worktrees and git directory become writable in the node's sandbox. Every other key (`network`, `executables`, `publish_branch`, `fetch_origin`) is rejected on an agent node (network is already granted to every agent execution, the others are script-only), as is the field on `agent_router` nodes. See [Credentials](#credentials) and [Repositories](#repositories) below | both paths |
| `side_effects` | No | `none` \| `workspace` \| `external` | `external` (a missing value resolves to it) | Must be one of the three values; any other value is refused at startup. Selects the environment a replay of this node's recorded execution runs in — see Gotchas | both paths |

**An instruction source is required** — an `agent` node with none of `contract`, `prompt` and
`prompt_file` is rejected at parse time, as is one with an empty `prompt` or `prompt_file`.
Setting `contract` together with `prompt` (or `prompt_file`) is valid and is the composable form:
the contract supplies the skill reference and structured output schema, and the prompt adds
pipeline-specific instructions layered on top (see
[doc/design.md § Inline prompt length guidance](../design.md#inline-prompt-length-guidance)).
`prompt` and `prompt_file` are two sources for the same text and never combine.

### Prompt from a file (`prompt_file`)

`prompt_file:` keeps a long or shared instruction text out of the pipeline YAML. It resolves the
same way a `script:` address does: a `<pack>:<relative/path>` address through the pack's layers
(the workspace copy first, then the platform source of a first-party pack), anything else as a
workspace-relative path. The file is prompt text and is never executed.

- **Startup** — an address that resolves to no file refuses the pipeline, naming the node and the
  address, and so does an empty or unreadable file. Declaring `prompt_file` alongside `prompt`, or
  on a node that is not an `agent`, is also a startup error.
- **Execution** — the engine reads the file each time the node runs and hands its contents to the
  AI tool as that invocation's prompt, verbatim: `${...}` expressions and
  [config regions](#config-regions-and-substitution-sites-in-the-instruction-text) inside the file
  are not resolved. Route dynamic values through `input:` or `additional_context:`, which keep their
  usual resolution in every prompt source. A file that has disappeared, become unreadable or been
  emptied since startup fails the node with a message naming the node and the address.
- **Replay and repair** — a patched copy may replace the file, matched by its bare file name. On a
  node that also has a `contract:`, a prompt file named `context.md` or `contract.json` cannot be
  patched: that name stands for the contract bundle's own file. A replay that patches it is refused;
  rename the prompt file to patch it.
- **Run detail** — the `runs.dag` reply names the `prompt_file:` address in the node's `config` and
  as its `resource`, and `script.read` returns the file's text.

`prompt_file:` is not `script:`. An `agent` node declaring `script:` is refused at startup with a
message naming `prompt_file:` as the key to use.

The engine reads the file itself, outside the node sandbox, and sends it to a model, so the
address must lead to a file inside the workspace or inside a layer of the pack it names. A path
that leaves both, directly, through `..` or through a symlink, is refused at startup.

In a patched copy and in a replay, the prompt file takes the place a script file has for a
`script` node: it is one of the node's assets and part of its definition hash.

### Migrating from `script_with_context`

The `script_with_context` node type was removed. A pipeline still declaring it is refused at
startup with a message naming the node and this replacement. An `agent` node with `prompt_file:`
naming the former `script:` file, plus the same `additional_context:` and `model:`, sends the
same prompt:

```yaml
contextual:
  type: agent
  prompt_file: reference:pipelines/example-agent-prompt-file.prompt.md
  additional_context: "extra-context payload"
  input:
    upstream_output: "${nodes.begin.output}"
```

An agent node has no `outputs:` routing block (`mode:` with `map` and `default`). Matching a
pattern against a model's prose is a weaker contract than asking the model for a value. A node
that routed on its text migrates to one of two forms.

**A typed output with deterministic edge conditions.** Use this when the node also produces
work, or when the choice is a comparison over a value the node produces. Declare the value as a
typed output (inline `outputs:`, or the contract's `output` when the node has a `contract:`), tell
the model in the prompt file to record it, and put the condition on each downstream input:

```yaml
triage:
  type: agent
  prompt_file: mypack:prompts/triage.md
  outputs:
    verdict:
      type: enum
      values: [approve, reject]
  input:
    report: "${nodes.begin.output}"
publish:
  type: script
  script: "echo publishing"
  input:
    verdict:
      from: "${nodes.triage.verdict}"
      when: "nodes.triage.verdict == 'approve'"
send_back:
  type: script
  script: "echo returning to the author"
  input:
    verdict:
      from: "${nodes.triage.verdict}"
      when: "nodes.triage.verdict == 'reject'"
```

Only the downstream node whose condition holds runs. The enum replaces the routing block's
`default`: the model must record one of the listed values, and a missing or other value fails the
node after its retry budget instead of taking a fallback branch. List a fallback value of your own
when you need one.

**A [`agent_router`](agent_router.md) node.** Use this for a pure branch decision that needs judgment and
produces nothing else. It takes a `contract:` whose branches the downstream inputs reference:

```yaml
gate:
  type: agent_router
  contract: example-gate
  input:
    report: "${nodes.begin.output}"
publish:
  type: script
  script: "echo publishing"
  input:
    report: "${nodes.gate.approved}"
```

**What the migration does not carry over.** A `script_with_context` node ran like a script, with
file and environment channels around the model call. An agent node has none of them:

- no `ARTALIZED_INPUT_<name>` variables, `ARTALIZED_INPUT_OMITTED` or `$ARTALIZED_INPUT_FILE`.
  Inputs still reach the model, through the engine's `read_input` tool or a `${...}` expression in
  `input:` and `additional_context:`. A prompt that told the model to read those variables or that
  file must be reworded.
- no `$ARTALIZED_OUTPUT_FILE`. Typed outputs are recorded with `write_output` (or returned in the
  final message, `output_delivery: final_message`). A prompt that told the model to write JSON to
  that file must be reworded.
- no `outputs.<name>: "stdout"` shorthand. The agent node's `output` channel is its result text.

Context layering (pipeline context file, `additional_context`, task input) and the `when:`
conditional-execution gate are cross-cutting concerns shared by every LLM-invoking node type —
see [doc/design.md § Context](../design.md#context) and
[§ Conditional execution](../design.md#conditional-execution-when-gates).

### Choosing the model during a run

`model_when:` lets one node run on a different tier for one kind of work, instead of the pipeline
carrying the step twice:

```yaml
plan:
  type: agent
  model: opus
  model_when:
    when: "nodes.profile.MODE == 'small'"
    model: sonnet
```

The condition is read when the node is dispatched. A producer that was skipped recorded nothing, so
an equality test on it is false and the node runs on `model:`. Startup refuses a condition on a node
that is not an upstream ancestor or on an output that node does not declare, an unknown tier in
either field, `config.` clauses, and a
`shared` or `fork` node that declares no `model:` while its base session's node declares
`model_when:`, since the tier it would inherit is not known until the run. A replay of the node runs
on `model:`, and the fidelity report names the difference. Isolated in
`packs/reference/pipelines/example-model-when.yaml`.

### Where `model`/`context` are honored

A `contract:` reference can resolve through two different paths, and only one of them honors a
node bundle's `node.yaml` `model`/`context` fields:

- **`prefab: <pack>:<node>`** — the bundle's `node.yaml` is merged into the pipeline node before
  parsing, so a `model`/`context` declared there is honored.
- **`contract:` plus a binding** (every node this repository ships) — a `model` or `context`
  declared in the bundle is refused at startup, naming the node and the resolution path that
  cannot honor it. `model` and `context` belong on the pipeline node itself, which is what the
  engine actually resolves and validates against `.artalized/llm_model_mapping.json`.

`node.yaml` is not read for execution fields on this path.

### Overlaying `tools`, `mcp_servers`, `instruction_files` and `context_sources` from the project

A project can set all four fields on a pack pipeline's nodes, without copying the pipeline, through
an overlay file at `.artalized/overlays/<pack>/<pipeline>.yaml` (REQ-PIPELINE-120). Merged onto the
pipeline at load time, a node entry replaces that node's list and a pipeline-level entry is the
default for every AI-invoking node that declares none of its own; `tools` follows the same
node-replaces-pipeline rule `mcp_servers`, `instruction_files` and `context_sources` do. The node's definition hash
covers the merged values, pipeline-level ones it inherits included. See
[Overlaying agent context from the project](README.md#overlaying-agent-context-from-the-project)
for the full rules and refusals.

### Config regions and substitution sites in the instruction text

An AI-invoking node's instruction text -- an agent's inline `prompt:` and its node bundle's
`context.md`, and the `additional_context` of an agent or an `agent_router` node -- may carry text that applies only under a configuration, and values the text names
(REQ-PIPELINE-143). The engine resolves both when the node starts, from the run's resolved settings
([REQ-PIPELINE-141](../artifacts.md#config-sources-declaration)), so one pipeline file serves every
configuration and the agent receives text that already follows the run. A node whose text carries
no region and no site is passed through unchanged.

**Markup and grammar.** The engine has its own implementation of a format it shares with the
upstream workflow build: export schema version 1. It accepts the same
markup and condition grammar and resolves a text to the same result, so a generator can pass
upstream text through unchanged. The implementation is in one place,
`pipeline/artalized_pipeline/prompt_regions.py`.

```text
<!-- if: review.mode == "strict" && depth -->
Reject on any warning.
<!-- elif: review.mode != "off" -->
Reject on errors only.
<!-- else -->
Reject on nothing.
<!-- fi -->
```

- A condition is a conjunction (`&&`) of operands: `key` (truthy: fails for an empty value,
  `false`, `False` and `0`), `key == "value"` or `key != "value"`, compared as text. A key is the id of a
  setting the pipeline's own `<stem>.config.json` declares, written without a `config.` prefix;
  dotted ids are allowed, and so is the engine-provided `engine.assistant` (the assistant backend
  the pipeline's binding resolves, REQ-PIPELINE-144; a literal that names no registered backend is
  refused at startup). Setting values compare in the canonical text the run records (booleans as
  `true`/`false`). This is not the node `when:` grammar (`config.<id> == 'x'`, typed literals).
- The arms of one `if` ... `fi` chain are tried in order: the first whose condition holds is kept,
  every other is dropped, and an `else` arm holds when none before it did.
- Regions nest to any depth, as the export states (`region_arm.regions`). Only the arms of a region
  an outer arm kept are reached; every region inside a dropped arm is dropped with it.
- Markup shown as code is an example, not an instruction. In a fenced block neither markers nor sites
  are resolved; between single backticks markers are left alone, but a site is still filled in.
- A text with an odd number of ``` delimiters still starts, but the engine can no longer tell code
  from instructions below the unmatched one. Startup prints a warning on stderr and the node run
  records it under `warnings`.

**What the agent reads** (the same bytes the upstream build produces): at most one arm per region
survives, and no marker does. Config values go in where a surviving site names a declared setting.
Dropped arms leave no gap behind, because the finished text never has more than one empty line in a
row, starts and ends on content and closes with a single newline. Text that uses neither a region
nor a site is handed over byte for byte.

**Substitution sites.** `${config.<id>}` (REQ-PIPELINE-055) and upstream's `${<id>}` resolve to the
run's value of the setting, in the canonical text form the run records; a list-valued setting
(REQ-PIPELINE-144) is its items joined by `, `, as upstream renders a list. A key with no setting
stays literal. Substitution happens once, in this resolution, and a substituted value or a fenced block is
never expanded again by the pass that resolves the text's other `${pipeline.*}`, `${nodes.*}` and
`${item.*}` scopes. A site inside a dropped arm is not substituted.

**Startup validation** refuses the pipeline, naming the node, the region and the setting, for a
condition that names a setting the pipeline's `<stem>.config.json` does not declare, a comparison
literal that is not among the setting's allowed `values` (REQ-PIPELINE-141), a malformed, unclosed
or stray marker, an `elif` or `else` after an `else`, and a `${config.<id>}` in a bundle naming an
undeclared setting. A typo therefore never becomes a silently dropped region. The same applies to
every AI-invoking node's `prompt:` and `additional_context`.

**Markup version.** The markup is the one export schema version 1 states
(`IMPLEMENTED_EXPORT_SCHEMA_VERSIONS` in `prompt_regions.py`). A pipeline generated against another
version declares `region_markup_version: <n>` under `pipeline:`; a version the engine does not
implement refuses the pipeline at startup instead of parsing its regions by guesswork. Absent means
the implemented version.

**Recording.** Each node run records every arm of every region at every level and every substituted
site as `prompt_resolution` on the node run the run API returns (`runs.get`; see
[the node run fields](../server-websocket-api.md#node-run-prompt-resolution)), so a run's prompt is
explainable from the run alone. An arm entry carries `source` (`prompt`, `additional_context`,
`bundle` or `reference`, a `script` node's [reference document](script.md#reference-document)), `region` (numbered in order of opening), `parent` (`null`, or the `region` and `branch`
it nests in), `branch`, `condition`, `kept`, `reason` (why it was dropped: `condition_false`,
`earlier_arm_kept` or `enclosing_arm_dropped`; `null` when kept) and `reads` (the value each
condition key held). A site entry carries `source`, `setting`, `reference`, `value` and
`truncated`: a value is cut to 512 characters in the record only. The field is `null` for a node
whose text carried neither, and a continuation that reuses a node run copies it. **The record stores
values in plain text: a setting that holds a secret must not be referenced.**

**Determinism.** The resolution reads only the run's immutable resolved settings, so an output
retry, a resume, a watchdog recovery, a review-rejection rerun and a nested pipeline resolve the
same text for the same values.

Prefer a region to a `when:` gate on a node when the difference is a paragraph or a value inside one
instruction and the rest of the node is the same: a gate forks the graph (a skipped node prunes or
continues its consumers) and multiplies nodes for a sentence, a region keeps one node, one session
and one output contract. Prefer the gate when the whole node should not run. The `reference` pack's
`example-prompt-regions` pipeline isolates one region and one site.

### Where `cache_ttl` is honored

`cache_ttl:` (REQ-PIPELINE-088) is read from the **pipeline node** only, the same place `model`
and `context` are read, and is injected into the spawned claude subprocess's environment rather
than passed as a CLI flag:

- `context: shared` or `fresh` — `cache_ttl` sets `CLAUDE_CODE_PROMPT_CACHE_TTL`,
  the main-conversation cache bucket.
- `context: fork` — `cache_ttl` sets `CLAUDE_CODE_SUBAGENT_PROMPT_CACHE_TTL` instead, the bucket
  the CLI uses for a forked (subagent-style) session.
- Unset on both the node and the pipeline — the engine-wide default applies (REQ-EXTENSION-049,
  `ARTALIZED_DEFAULT_CACHE_TTL`, built-in `5m`), chosen from measured cache-miss concentration. Setting
  `ARTALIZED_DEFAULT_CACHE_TTL=none` restores the pre-049 behavior: no TTL environment variable is
  injected and the ambient auth-mode default applies.
- An invalid value (anything other than `5m`/`1h`) is rejected at pipeline load time (Fail Fast
  at Startup), never passed through to the subprocess.

### Single-shot nodes (`single_shot`)

`single_shot: true` is the author's statement that the node needs no tool loop, no MCP server, no
human dialogue and no session to continue (REQ-FEATURE-004). The binding then chooses how it is
served:

- **`ai_tool: claude` with a credential**: one Messages API request through the built-in
  `MessagesApiBackend` ([assistant-backends.md](../assistant-backends.md#messages-api-backend)).
  The request carries only the node's own prompt, not a Claude Code session's preamble. The model is
  the node's `model` tier resolved through `llm_model_mapping.json`.
- **`ai_tool: claude` without a credential**: the node runs in a Claude Code session as any agent
  node does, and the engine writes a one-line notice to the node's stderr output naming the node
  and the missing `ARTALIZED_MESSAGES_API_KEY`.
- **`ai_tool: artalized-mock-agent`** (the `mock` binding): the node runs on the scripted mock
  backend. No Messages API request is made, whatever the environment holds.

The serving path is recorded per node run as `served_by`: `messages_api`, `claude_code_fallback`, or
null for a node that is not single-shot or that a mock binding served.

Properties of a node the Messages API serves:

- Its resolved `input:` values are always interpolated into the prompt, as if `interpolate_inputs`
  were set, because a single message has no `read_input` tool to fetch them with.
- The model answers with one JSON object holding the declared output keys, which the engine
  persists exactly where `write_output` would put them; a reply wrapped in a single fenced `json`
  block is accepted the same as a bare object. The answer is not repaired.
- The output retry budget is 0: a malformed or non-conforming answer fails the node with no
  re-prompt.

`single_shot` is a declaration, not the inferred set of the previous section. The inferred set
(REQ-PIPELINE-091) only disables prompt caching for a node the engine can prove makes one model
call; routing reads `single_shot` and never that set. A node can be declared and not inferred, for
instance because it declares outputs, and the reverse.

### Batch nodes (`batch`)

`batch: true` on a `single_shot` agent node sends the node's work as a request of an Anthropic
Message Batches job at half price instead of a live call (REQ-PIPELINE-131). Every invocation of the
node in a run, one per fan-out branch, is its own request of one job. See
[assistant-backends.md](../assistant-backends.md#message-batches-backend).

- **The run waits**: while the job is open the node run is `waiting_for_batch`, shown with the job's
  submission time. The run holds no engine worker or run-lane slot, the wait does not count against
  its execution timeout, and it survives a server restart without submitting a new job. Answers
  arrive within 24 hours, most within an hour.
- **Refusals**: a request the API returns as errored, cancelled or expired fails that invocation's
  node run alone with the API's reason, and the other answers are persisted. A node whose requests
  exceed one batch's limit (100,000 requests or 256 MB) fails before submitting.
- **Startup refuses** `batch: true` on a node that is not a `single_shot` agent node, inside a
  `concurrency: sequential` fan-out, inside the part a `retry:` block can repeat (a run submits one job
  per node), and under a binding that would not run the node on the Messages API (a binding that does
  not re-route single-shot nodes, or `claude` with no credential). The `retry:` refusal does not
  apply when `max_attempts` is 0 for the run, or under a binding that submits no jobs. The `mock`
  binding runs the node on the mock backend with no network call and no wait.
- **Reference**: the `example-batch` pipeline in the `reference` pack, see
  [demo.md](../demo.md).

### When prompt caching is disabled (single-shot nodes)

The engine disables prompt caching for an agent node it can prove makes exactly one model call
(REQ-PIPELINE-091): the spawned claude subprocess gets `DISABLE_PROMPT_CACHING=1`, and no cache
TTL variable is injected for it. There is no authoring field; the decision is derived at pipeline
startup from existing node fields and the pipeline's session graph.

A node qualifies only when **all** of these hold:

- `tools: []` -- an explicitly empty built-in tool set. Omitting `tools:` (the full default set)
  or listing any tool disqualifies the node.
- `interactive: false` and `context: fresh`.
- No declared output keys: no contract `output` block and no inline `outputs:`.
- Every declared input is delivered with `interpolate_inputs: true`, or the node has no inputs.
- No node-level `cache_ttl`. A node-level TTL is explicit caching intent; a pipeline-level
  `cache_ttl` does not disqualify the node and is simply not injected for it.
- It is not the producer of a `review` node, because a rejection re-invokes the producer.
- No other node's session resolution names it: not a `shared`/`fork` node whose `base_session`
  names it, nor one whose `predecessor`/omitted `base_session` default resolves to it, nor a
  `pipeline` node that hands its session down via `base_session`.

Why: a request that writes to the prompt cache but is never read back always costs more than
plain input (the cache-write premium buys nothing). A node is therefore eligible only once no
internal tool loop, output re-prompt, or downstream resume exists. The engine always attaches its
MCP tools (`mcp__artalized__*`), so declared outputs (`write_output`) or `read_input`-delivered
inputs each imply an extra model turn that could read the cache back -- that is why they
disqualify a node. See
[doc/cost/session-splitting-tipping-point.md](../cost/session-splitting-tipping-point.md) for the
measured economics. Accepted residual risk: the MCP tools stay callable, so an unrequested tool
call on a qualifying node would pay plain input instead of a cache read.

The engine logs one line per qualifying node at run start (`Prompt caching disabled for agent
node <id>: single-shot ...`). The `mock` binding spawns no claude subprocess, so a mock run
exercises only this classification, not the environment variable. The reference pipeline
`example-single-shot-caching.yaml` places a qualifying node next to a non-qualifying one; see
[doc/demo.md](../demo.md).

### Engine tools callable on the first turn

The claude CLI defers MCP tool schemas behind its tool-search tool, and a deferred tool costs a
whole extra model turn (re-reading the node's entire context) before its first call. The engine
therefore makes the tools it knows a node will call loadable on turn one, with no ToolSearch call:

| Engine tool | Loaded up front when |
| --- | --- |
| `read_input` | the node declares `input:` keys that it does not interpolate (`interpolate_inputs` unset) |
| `write_output` | the node's contract or inline `outputs:` declares at least one output key, and the node keeps the default `output_delivery: write_output` (a `final_message` node returns its outputs in its final message, so `write_output` stays deferred) |
| `human_input` | the node is `interactive: true` |

Mechanism: the node's `--mcp-config` entry for the `artalized` server carries `alwaysLoad: true`
(a per-server field of the claude CLI, verified on 2.1.301 and 2.1.314), which puts every tool of that server in
the first turn's prompt. Because the field is per server, the engine also passes the certainly-needed
tool names to the server in `ARTALIZED_ALWAYS_LOAD_TOOLS`, and the server lists every other tool with
`_meta` `anthropic/alwaysLoad` set to `false`, which the CLI honors by keeping that tool deferred.
The result: `signal_confidence`, `write_draft` and the other engine tools stay behind tool search,
and a node that certainly needs none of the three (no outputs, no non-interpolated inputs, not
interactive) gets no `alwaysLoad` at all, so it spends no schema tokens on engine tools it never
calls.

An engine tool's input schema never carries a top-level `oneOf`, `anyOf`, `allOf`, `not` or `enum`.
The claude CLI either flattens such a schema or, when its schema normalization is off for the
session (a remotely evaluated setting, so it varies from one `claude` process to the next), drops
the tool with a log line saying the server's other tools remain available. A dropped `write_output`
leaves the node unable to record its outputs, and an interactive node then fails with "exited
without opening a human dialogue". `write_output` therefore states in its description that
`outputs` and `name`/`value` are mutually exclusive, and the server rejects a call that mixes
them; `server/tests/test_mcp.py` fails if any engine tool regains a root combinator.

The prompt no longer names these tools by their `mcp__artalized__*` id for discovery. The
interactive directive remains as behavioral guidance (ask the human) without the tool id; the
obligation to write each declared output key is stated once, by the I/O manifest's Outputs section.

### Engine-added content per node

Beside the node's own brief and the Claude Code base system prompt, the engine puts content in
every agent node's session. This section states each block, in the order of the offered-context
prefix composition (REQ-PIPELINE-111), with two figures that carry different derivations:

- **Live tokens**: the first-turn prefix difference between isolated `claude` sessions that add one
  block at a time (`tools/measure_agent_session_prefix.py --engine-blocks`, Claude Code 2.1.316,
  `haiku`, one sample each, repeated once; the two samples differ by at most 2 tokens, and the first is quoted). Informational. A block
  the reference node does not carry has no live figure.
- **Estimate**: `ceil(chars / 4)` of the block's text, from `offered_context.estimate_tokens`, built
  by `pipeline/tests/test_engine_prompt_budget.py` through the engine's own run path. A block the
  reference node does not carry is estimated from a named fixture defined beside the reference
  node in that test (`PIPELINE_CONTEXT_FIXTURE`, `BUNDLE_TEXT_FIXTURE`, `INPUT_KEY_FIXTURE`,
  `INSTRUCTION_FILE_FIXTURE_TEXT`, and the interactive node's `human_input` schema) and counts
  only what the engine adds around the fixture text.

The **reference node** is defined in that test, not taken from a pipeline: an inline-prompt agent
node with a fixed 1,077-byte brief, one declared output key, no declared inputs, no instruction
files, non-interactive, the default tool set, in the default isolated environment. Its live
first-turn prefix is 32,092 tokens with the brief alone and 32,859 with everything the engine adds.

| Block | Added when | Live tokens | Estimate |
| --- | --- | --- | --- |
| `pipeline_context` | the pipeline declares `context:` (new sessions only); the text is the author's, the engine adds the `\n\n` join | not on the reference node | 1 |
| `bundle_context` | the node has a bundle: the input and output MCP segments composed around its `context.md`; the estimate is the non-interactive composition, without the dialogue steps | not on the reference node | 1,330 |
| `io_manifest` | the node declares input or output keys | 88 | 71 |
| `input_manifest_addition` | each declared input key adds its manifest lines (one key) | not on the reference node | 20 |
| `interactive_directive` | `interactive: true` | not on the reference node | 88 |
| `instruction_files_system_prompt` | instruction files are declared on an isolated pipeline (`--append-system-prompt-file`); the engine adds one heading per file | not on the reference node | 6 |
| `always_loaded_tool_schemas` | the node certainly calls an engine tool (`write_output` on the reference node) | 570 | 394 |
| `interactive_tool_schema` | `interactive: true` loads the `human_input` schema in addition | not on the reference node | 217 |
| `deferred_tool_listing` | any engine tool stays deferred (every tool outside the always-loaded set), together with the CLI's own framing for the `--mcp-config` server | 109 (shared with the framing) | 55 |
| `cli_mcp_framing` | the CLI frames any MCP server it is handed; no engine text, so no offline estimate | included in `deferred_tool_listing` | not built offline |

The artalized MCP server returns no `instructions` field in its initialize response, so the CLI's
framing for it is the only text beyond the tool schemas and the deferred listing; the differencing
cannot separate it from the listing, hence the shared figure. The live figure for
`always_loaded_tool_schemas` is the whole step from "every tool deferred" to the reference command,
so it also contains `write_output` leaving the deferred listing.

The live total the engine adds to the reference node is 767 tokens (88 + 109 + 570); the estimate of its offline-buildable blocks is 520 (`io_manifest` 71, always-loaded
schemas 394, deferred listing 55). The estimate undercounts the live figure by about a quarter, because
chars / 4 does not see the structural tokens of a tool schema.

The live figures were measured before `write_output` lost its top-level `oneOf` (about 160 characters
of schema, 40 estimated tokens); the estimate column is rebuilt from the current schema.

**Budget.** The committed budget for the engine-added content of the reference node is **550
tokens** of estimate: the 520 post-change estimate plus 5 percent, rounded up to the next 50.
`ENGINE_ADDED_BUDGET_TOKENS` in `pipeline/tests/test_engine_prompt_budget.py` holds the same
number, and the test fails when the reference node's `io_manifest`, always-loaded schemas and
deferred listing together exceed it. Raise the budget only together with the measurement that
justifies it. The doc test fails when a block above is missing or its estimate drifts from the
test's own computation.

**Removed block.** The engine used to append a declared-output directive to the prompt of every
node that declared output keys (about 35 tokens for one key). It restated what the I/O manifest's
Outputs section already says, so it was removed, not flagged; the budget test asserts the
reference prompt does not contain it.

**Audit finding resolved.** A node with a bundle (`bundle_context`) used to carry the HITL dialogue
steps of the fixed MCP segments (publish a draft, open a turn with `human_input`, process the
reply) even when it was not `interactive: true`, so it never had the `human_input` tool and an agent
could stop on the missing tool and leave its outputs unwritten. Composition now follows the node's
mode: an interactive node keeps the input segment's HITL conversation step and the dialogue loop,
and a non-interactive node gets the non-interactive output segment instead (declared outputs
written with `write_output`, no draft, no turn), about 940 estimated tokens fewer
(`bundle_context` 2,266 before, 1,330 now). A bundle that
carries the fixed markers itself (a hand-written bundle) is not re-composed and keeps the segments
it carries.

### Opening a node's skill in the client (REQ-UI-117)

The client's **Open skill** button, in the pipeline editor's property panel and in the run
monitor's node detail, opens the `context.md` the node's `contract:` resolves to. The contract is
not a file name: the client sends the contract exactly as declared together with the context it
belongs to and the server resolves it through the pipeline's active binding with the engine's own
rule (`resolve_contract_reference` in `pipeline/artalized_pipeline/binding.py`). The editor sends the
pipeline (`pipeline_id`). The run monitor sends the node run (`run_id` and `node_run_id`) of every
agent node it shows that has one, and the server works out from what the run recorded which
pipeline that node run belongs to, at any call depth, and which binding profile and generated-pack
key it ran with (REQ-BUG-031):

- An explicit `binding.resolve` entry for the contract wins, so a generated pipeline's
  `acme-breakdown.check_ready` opens
  `acme:acme-breakdown/check_ready`. The node path of a resolved
  reference may hold forward slashes, but only when the file stays under the resolving pack's
  `nodes/` directory; `..`, a backslash or a path escaping the workspace are refused.
- A contract with no entry resolves into its own pack, else the pipeline's pack.
- A profile that hands the contract to a scripted mock workflow (the `mock:` entries of a `mock`
  profile) runs no agent and has no skill, so the skill shown is the one the pipeline's `default`
  profile maps the contract to. Generated pipelines declare `binding_profile: mock`, so without this
  rule none of their nodes would open.
- With a node run, the profile is the run's recorded `binding_profile`, else the called pipeline's
  declared one, else `default`; with `pipeline_id`, no `binding_profile` sent means the pipeline's
  declared one. A node of the called pipeline (for example `acme-breakdown-create.triage`,
  called by breakdown, called by a lifecycle pipeline) therefore opens the skill its run used
  from the generated pack, even when that pack lives in an external config root, and SOURCE shows
  the file the server resolved to, never `<workspace>/<contract>`.
- A node of a called pipeline that has no node run yet shows its contract as declared and offers no
  Open skill action, because nothing identifies its pipeline to the server. A message with neither
  `pipeline_id` nor a node run resolves the contract as a plain reference under
  `.artalized/nodes/`, so a workspace-owned skill still opens and saves as before.
- A first-party pack skill opens read-only with the copy-into-workspace hint, and so does a skill of
  a generated pack (it is rewritten at the next generation); a workspace-owned pack skill is
  editable. A skill that does not exist reports not found naming the contract and the profile
  consulted, and, for a node run, the pipeline too. An unknown pipeline, profile or node run is not
  found as well, never a silent fall-back to the plain lookup. The request fields are documented in
  [server-websocket-api.md](../server-websocket-api.md#read-and-write-a-skill-skillread-skillwrite).

### Repositories

An agent node may declare `repositories` alongside `credentials`, with the same meaning as on a
[`script`](script.md#repositories) node: the named repository's checkout, linked worktrees and git
directory become writable in the node's sandbox and reachable by the session (`--add-dir`, with no
edit-deny rules). The declaration grants filesystem reach only; a push still needs a credential.

```yaml
capabilities:
  repositories: [client-planning]
```

An `instruction_files` or `optional_instruction_files` entry, or a context preset file, that links into a
granted repository is accepted and read from there. Without the grant the same link is refused at startup,
naming the file and where it resolves. A pipeline-level `instruction_files` entry that links into a
repository requires the grant on every AI node that inherits it. Declared repositories must follow the
rules in [Repositories](script.md#repositories).

A symbolic link the owner made into the workspace is reached under separate rules; see [Owner links](../configuration.md#owner-links).

## Lifecycle

1. The engine resolves the node's `input:` map against upstream outputs, pipeline variables, and
   fan-out item values. With `interpolate_inputs: false` (the default), the resolved values are
   written to the variable store and the agent reads them back one at a time via `read_input`. With
   `interpolate_inputs: true`, the same resolved values are instead embedded directly into the
   prompt's I/O manifest — the agent performs no `read_input` call for this node's keys. The rest
   of the prompt agrees with that mode: the MCP input segment composed around a node bundle
   carries one step-2 variant per mode, and the engine keeps only the matching one, so an
   interpolating node is told its inputs are already in its prompt and is never shown a
   `read_input` call to make. An interpolated key whose value is empty (the start node's output,
   say) is rendered in the manifest as an explicitly named empty value, not as a blank heading.
2. If `context: fresh` (default), a new AI-tool session starts; pipeline context (the sibling
   `<pipeline>.context.md`, if present) is injected into the first prompt. If `context: shared`,
   the session named by `base_session` is resumed instead (the first session-bearing upstream,
   in input declaration order, when `base_session` is omitted or `predecessor`) — already primed with pipeline context. If
   `context: fork`, a copy of that session is started under a new session id and the base is
   left as it was; a base that recorded no session fails the node with the base named, never a
   silent fresh start. When the pipeline declares `agent_environment: isolated`, the session
   loads nothing from the workspace or user configuration — see
   [`agent_environment`](README.md#pipeline-level-agent-environment).
3. The engine invokes the resolved contract implementation (real or mock) and/or the inline
   `prompt`, with `additional_context` layered in. Every Claude Code agent invocation is run as
   `--output-format stream-json --verbose --include-partial-messages` and parsed by one stream
   parser, so each one records its turns, its offered context with the turn-0 prefix composition, its own versus session-cumulative
   usage and a redacted transcript; the binding's `streaming` flag only decides whether output
   chunks are forwarded and persisted live. Each turn row carries its message's final token figures
   (taken from the partial-message `message_delta` events, since an `assistant` event carries only
   the message-start snapshot) and a dispatched sub-agent's messages are their own marked rows
   (REQ-PIPELINE-119), so a node's turn rows sum exactly to its own usage. The engine does not set
   `CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC`: with it the CLI's ToolSearch cannot find the deferred
   `write_output` tool. The per-token partial-message events are not kept in the stored transcript.
3a. When the node's bundle comes from a pack the engine does not copy into the workspace (a first-party
   pack, or a referenced pack's checkout), the invocation also receives that one pack's directory
   as a read-only grant: the sandbox binds it read-only, the command carries
   `--add-dir <pack root>` plus deny rules for the file-editing tools on it, and the absolute path is
   exported as `ARTALIZED_PACK_ROOT`. A node whose bundle lives in the workspace, and an
   inline-prompt node, receives none of this. See
   [An agent node reads its own pack, read-only](#gotchas--common-misreads).
4. If `interactive: true`, the engine starts the node's MCP server with `--interactive`,
   advertising the `human_input` tool. A call to it pauses the run (`hitl_needed`) until a human
   replies through the monitor; the agent then continues with their answer. The wait is not cut
   short by the AI tool's idle limit on tool calls (the engine allows about 23 days). An agent that
   exits while its question is still open fails the node, and the question is closed.
   `human_input` also takes the optional arguments `recommended` and `recommended_reason`, the
   answer the author would take and why; they reach clients as the turn's `recommended` object
   (`value`, `reason`). When the call passes `choices` and `recommended` is not one of them, the turn
   carries no recommendation and a warning in the node run's log names the node, the dropped value
   and the offered set; the call itself succeeds. A call that passes neither argument behaves as
   before. A `review` node has no `human_input` call and carries none.
5. On completion, the output is written to the node's `output` channel (or its declared typed
   channels, for an inline-prompt node with `output_schema`) and made available to downstream
   nodes via `${nodes.<id>.output}` (or `${nodes.<id>.<key>}`).
6. Before step 5's channels are published, the captured outputs are validated against the node's
   effective output schema (the binding-resolved contract's `output` block, or an inline-prompt
   node's `outputs:`). On a mismatch the engine re-prompts the SAME session with the structured
   `output_validation_failed` envelope injected as `additional_context`, up to the node's effective
   output-retry budget; exhausting it fails the node terminally with that envelope.
   With `output_delivery: final_message` the captured outputs are the last fenced `json` block of
   the node's final message rather than its `write_output` rows, and the retry asks for a corrected,
   complete block.
7. If this node is a `review` node's producer, a rejection re-invokes it directly with the
   human's feedback folded into `additional_context` (see [`review`](review.md)).

### Credentials

An agent node receives only the enumerated agent-credential injection by default, and that
injection does not include `GH_TOKEN`. A node that must call `gh` declares the credential:

```yaml
capabilities:
  credentials: [GH_TOKEN]
```

The declaration is a request. The engine conveys it through the same operator-policy intersection a
[`script`](script.md#capabilities) node uses, so `ARTALIZED_NODE_CAPABILITY_CREDENTIALS` still
narrows what reaches the node, and a credential that is declared but not conveyed (unset in the
engine environment, or filtered out by policy) is named in a warning on the node's stderr. A node that
declares nothing never receives it. The declaration adds nothing to
`_AGENT_CREDENTIAL_ENV_GRANTS`, so no other agent node is affected. The decision and the rejected
alternatives are in the pipeline authoring handbook,
[Agent node GitHub credential](../pipeline-authoring.md#agent-node-github-credential).

### Output-schema retry vs region retry

`retry_budget:` and `retry:` are unrelated mechanisms that are easy to confuse:

| | `retry_budget:` (agent only) | `retry:` (any node) |
| --- | --- | --- |
| Fires on | This node's captured outputs failing schema validation | A deciding node's own typed output satisfying a `when:` expression |
| Re-executes | This node, in-turn, in the SAME session, with the validation error injected | An **upstream** node named by `from:`, as a new `node_run` |
| Bound | `0`-`10`; omitted means the engine-wide `ARTALIZED_AGENT_OUTPUT_RETRY_BUDGET` (default 2) | `max_attempts` |
| Reference pipeline | `example-output-retry-budget.yaml` | `example-bounded-retry.yaml` |

### Constraining output content, not just type

A declared output `type:` answers only a shape question — `type: list` accepts **any** list and
`type: string` accepts **any** string. Two optional keys narrow that:

- `pattern` (`string` only): a Python regex the captured value must fully match (`re.fullmatch`).
  Compiled when the schema is parsed, so a malformed regex is a startup error, never a silently
  skipped runtime check.
- `items` (`list` only): a nested element spec (`{type, pattern?, values?}`) every element of the
  captured list must satisfy. A failure names the offending element's index and value in the
  envelope. An empty list always passes — presence is `required:`'s concern, not `items`'. Bounded
  to one level: an `items` spec may not itself declare `items`.

`object` values stay unconstrained beyond the type name (nested JSON-Schema validation of object
shape is an explicit non-goal). Both keys apply equally to an agent contract's `output` block and a
script node's inline `outputs:` block.

### JSON-string output values

The MCP `write_output` tool cannot know an output's declared type, so a model may send a
`list`/`object`/`number`/`boolean` value as its JSON-string encoding (for example `"[\"a\", \"b\"]"`
instead of `["a", "b"]`). At node exit the engine decodes such a string and uses the native value
when the decoded result satisfies the declared type; it is then validated and stored as that type.
`string` and `enum` outputs are never decoded. A string that does not decode to the declared type
fails validation exactly as before, and the failure envelope reports the value as originally
written. This applies to agent outputs only; script node outputs are unchanged.

### Batched `write_output`

`write_output` accepts two mutually exclusive call forms: the single form `write_output(name=...,
value=...)` and the batch form `write_output(outputs={"key": value, ...})`, an object map that writes
every declared key in one call. Supplying both forms in one call, or an empty `outputs` map, is
rejected. The batch is all-or-nothing for invalid entry shape and null values: the call rejects
those before persisting anything and names the offending key. Undeclared keys are not checked at call
time; as with single writes, they are rejected at node exit. Accepted keys are persisted through the same per-key path as the single form (same
UPSERT, same JSON-string handling described above). A node declaring several outputs should batch
them to save tool-call round trips; the generated brief tells it to.

### Returning outputs in the final message

`output_delivery: final_message` removes the `write_output` tool turn, and the turn that reads its
result, by having the node return its declared outputs in its final message instead.

- **Form**: the node is briefed to end its final message with exactly one fenced `json` block
  holding a JSON object that maps each declared output key to its value. The engine takes the
  **last** such block in the message, so leading reasoning text, or the mock agent's whole stdout,
  does not break extraction. The closing fence must be on its own line.
- **Validation**: identical to `write_output` — presence, type, enum, `pattern`/`items`, unknown
  key, JSON-string coercion, explicit-`null` rejection (a `null` value counts as missing) and the
  output retry budget (`retry_budget:`). A final message with no parseable block fails the node
  with the `output_validation_failed` envelope, key `<payload>`.
- **No `write_output`**: the node's brief carries no `write_output` directive and the tool is not
  loaded on the first turn (it stays deferred, see "Engine tools callable on the first turn"), so a run records no `write_output` call for its declared keys. If the node
  calls it anyway, those rows are ignored: the final message is the sole source of its outputs.
- **Retry**: the re-prompt asks the agent to end its reply with a corrected, complete block —
  nothing from the failed reply was kept, so it resends every key, where a `write_output` node
  rewrites only the offending one.
- **`${nodes.<id>.output}`** stays the full final message text; `${nodes.<id>.<key>}` resolves the
  parsed key exactly as for a `write_output` node.

Trade-offs against the default:

| | `write_output` (default) | `final_message` |
| --- | --- | --- |
| Tool turns spent on outputs | one (or one per key) plus the turn that reads each result | none |
| Per-key feedback inside the session | yes, an invalid write is rejected at call time (null, empty batch) | no, the whole block is validated after the node ends and a failure costs a retry turn |
| Retry cost | rewrites only the offending key | resends every key |
| Long or free-form values | passed as tool arguments | must be valid JSON inside a fenced block; the model must escape quotes and newlines |
| Interactive or tool-heavy nodes | the outputs are written wherever the node chooses | the block must come last, after any tool use |

The recommended default is stated in
[Output delivery](../pipeline-authoring.md#output-delivery) of the pipeline authoring handbook,
with the measurement it rests on. Reference pipeline: `example-final-message-outputs.yaml`.

## Examples

Minimal isolated example, contract-based (`packs/reference/pipelines/example-workflow.yaml`):

```yaml
pipeline:
  id: example-workflow
  pack: artalized/reference
  user_invocable: true
  binding_profile: mock

  nodes:
    begin:
      type: start
      run_lane: main

    analyse:
      type: agent
      contract: example-analyse
      input:
        text: "${nodes.begin.output}"
```

Interactive agent — human-in-the-loop dialogue via `human_input`
(`packs/reference/pipelines/example-interactive-agent.yaml`):

```yaml
pipeline:
  id: example-interactive-agent
  pack: artalized/reference
  user_invocable: true
  binding_profile: mock

  nodes:
    begin:
      type: start
      run_lane: main

    converse:
      type: agent
      interactive: true
      contract: example-greet
      label: "Greet and ask"
      input:
        text: "${nodes.begin.output}"
```

Inline prompt, composed with a contract:

```yaml
implement:
  type: agent
  contract: implement
  prompt: "Focus only on the files under pipeline/artalized_pipeline/."
  input:
    requirement_file: "${pipeline.requirement_file}"
```

Shared session — a sequential chain of agent nodes resuming one another's session instead of each
starting fresh (`packs/reference/pipelines/example-shared-session.yaml`):

```yaml
pipeline:
  id: example-shared-session
  pack: artalized/reference
  user_invocable: true
  binding_profile: mock

  nodes:
    begin:
      type: start
      run_lane: main

    describe:
      type: agent
      contract: example-shared-describe
      model: sonnet
      context: fresh
      input:
        text: "${nodes.begin.output}"

    refine:
      type: agent
      contract: example-shared-refine
      model: sonnet
      context: shared
      input:
        text: "${nodes.describe.output}"
```

`describe` starts the session (`context: fresh`, the only correct choice for the chain's first
node — there is no predecessor to resume). `refine` resumes `describe`'s own session
(`context: shared`) rather than starting a new one, so it can read `describe`'s prior reasoning and
turns with nothing re-stated in `additional_context`. Both `model:` and `context:` live on the
pipeline node, never in either node's own bundle — see "Where `model`/`context` are honored" above.

Named base session — a downstream node shares the base's context, not an intervening sibling's:

```yaml
nodes:
  base:
    type: agent
    contract: plan

  sibling:
    type: agent
    contract: side-note
    context: shared
    input:
      upstream_output: "${nodes.base.output}"

  downstream:
    type: agent
    contract: implement
    context: shared
    base_session: base
    input:
      upstream_output: "${nodes.sibling.output}"
```

`downstream` resumes `base`'s session directly; whatever `sibling` said along the way never
reaches it.

Agent node that calls `gh` (`packs/reference/pipelines/example-agent-credentials.yaml`):

```yaml
granted:
  type: agent
  prompt: "Report whether GH_TOKEN is present in your environment."
  capabilities:
    credentials: [GH_TOKEN]
```

The identical node without the `capabilities` block receives no `GH_TOKEN`.

## Gotchas / common misreads

- **`batch: true` is a declaration, not a speed-up.** A batch request is cheaper but finishes
  asynchronously, so the run waits for it. The node must also be `single_shot: true`; startup refuses
  it anywhere else.

- **`single_shot: true` is not the REQ-PIPELINE-091 single-shot set.** The field makes a
  node eligible for the Messages API backend; the inferred set only turns prompt caching off. A
  declared node that falls back to Claude Code (no credential) keeps its interpolated inputs, so it
  still does not qualify for the caching rule when it declares outputs.

- **A `claude` node fails before it starts when no Claude login is reachable.** A Claude-backend
  `agent` node with neither a conveyed `oauth_session` grant backed by a host login nor an
  authenticating variable (`ANTHROPIC_API_KEY`, `ANTHROPIC_AUTH_TOKEN`, `CLAUDE_CODE_OAUTH_TOKEN`,
  `CLAUDE_CODE_USE_BEDROCK`, `CLAUDE_CODE_USE_VERTEX`) raises an error naming
  the pack `oauth_session` capability before the CLI is spawned, classified
  `assistant_login_missing` so the Agent Watchdog does not retry. Grant a pack from others `oauth_session`, or
  export one of the variables; Artalized's own packs and the project's own pipelines need no grant. `ARTALIZED_SANDBOX_OAUTH_SESSION=denied` withholds the login from
  every pack. A new run makes this check for all its AI steps before the first step starts.
  See [configuration.md](../configuration.md#the-oauth-session-credential-grant).
- **The CLI's own files never land in the workspace.** Every `claude` node runs with `HOME` and
  `CLAUDE_CONFIG_DIR` set to a run-scoped directory outside the workspace, removed when the run
  ends, so `.claude.json` and `.claude/` are never written into the repository.
- **`fork` versus `shared`.** A `shared` node extends its base, so everything it does becomes
  part of the next continuation, and two nodes that could run concurrently may not share one
  base. A `fork` copies the base and never changes it: use it whenever several nodes each need
  the base's prepared context but none needs the others' work — a fan-out of reviewers over one
  loaded change is the canonical case.
- **A fork on a different model starts with a cold cache.** The prompt cache is per model, so a
  fork whose `model:` differs from its base's re-writes the whole inherited conversation to the
  cache once. Keep fork chains on one model where you can.
- **A node-level `cache_ttl` opts a node out of single-shot caching-off.** It is read as explicit
  caching intent. A pipeline-level `cache_ttl` does not, and is not injected on a node the engine
  classifies as single-shot (see "When prompt caching is disabled").
- **`cache_ttl` is a deliberate choice, not a free upgrade.** `1h` costs more to write to the
  cache than `5m`/unset; it only pays for itself across chained nodes whose gap exceeds the
  `5m` bucket's lifetime (see [doc/cost/session-splitting-tipping-point.md](../cost/session-splitting-tipping-point.md)
  "Rules of thumb"). Leaving it unset inherits the engine default (`5m`), which is the
  right choice for short, tightly-chained bursts; opt a long-gap node into `1h` explicitly.
- **A `shared`/`fork` resume can silently pay for a lapsed cache.** Before resuming its base
  node's session, the engine compares the time since that node completed against the effective
  cache TTL (`cache_ttl:`, else the engine default, `5m` unless overridden). On a lapse it logs a warning and records
  `cache_lapse_predecessor`, `cache_lapse_elapsed_seconds` and `cache_lapse_ttl_seconds` on the
  node's `node_run_usage` ledger row (REQ-PIPELINE-089); the columns are NULL otherwise. Isolated
  nodes and `base_session: inputs.<name>` handoffs (no predecessor node run in this run) are
  never checked. The check adds no model call. `ARTALIZED_CACHE_LAPSE_CLOCK_OFFSET_SECONDS`
  shifts the engine's clock for demos and tests only.
  Detection only: the engine flags the lapse but does not re-warm the cache or delay the
  resume. The `example-cache-lapse` reference pipeline demonstrates it.
- **Each agent session's offered context is recorded.** The `node_run_offered_context` table (next to
  `node_run_usage`) holds the built-in tools, MCP servers, instruction files and turn-0 prefix tokens the
  backend offered per attempt; NULL means unknown. The same row splits the prefix into components
  (assistant base, MCP tool schemas, instruction files, listings, node prompt, unattributed), each
  with a derivation label, and a redacted transcript of the invocation is stored per ledger row and
  removed by size-cap retention. See
  [pipeline-improver.md](../pipeline-improver.md#offered-versus-used-context).
- **`agent_router` nodes record no turns.** They keep their typed JSON-envelope output format, so only agent nodes run through the stream-json parser and appear
  with turns and a prefix composition in node history.
- **Agent nodes run isolated by default.** A pipeline that declares no `agent_environment` runs
  every agent node isolated (REQ-PIPELINE-117). A pipeline whose nodes need the ambient environment,
  for example to dispatch a project subagent or a `/skill` slash command, declares
  `agent_environment: ambient` with an `agent_environment_reason`, and startup refuses the
  declaration without one. See
  [Pipeline-level agent environment](README.md#pipeline-level-agent-environment).
- **An isolated pipeline receives nothing implicitly.** With `agent_environment: isolated` (the
  default), a node never sees the workspace's `CLAUDE.md`, `CLAUDE.local.md`, rules, plugins or MCP servers,
  so a caller that used to steer nodes through project memory must pass that context as a
  declared pipeline input instead. Declare the MCP servers and instruction files a node does need
  with `mcp_servers` / `instruction_files` / `optional_instruction_files` / `context_sources` rather than switching the pipeline back to ambient.
- **Presets are lenient, instruction files are strict.** A `context_sources` preset whose file the
  workspace does not hold is skipped and reported, so the pipeline starts in any workspace; an
  `instruction_files` entry that matches nothing is a startup refusal, the workspace default's
  entries included. Declare a path you need to exist as an `instruction_files` entry and a
  convenience as a preset.
- **Frontmatter never reaches the prompt.** A YAML frontmatter block (a first line that is exactly
  `---` through the next line that is exactly `---`) is removed from every loaded `.md` file,
  whichever field or preset reached it. A file without one, a file that is not `.md` and a file
  whose opening `---` has no closing line load unchanged.
- **Optional entries are the declared exception to failing fast.** Use
  `optional_instruction_files` for a file a project may or may not add; a typo in such an entry
  loads nothing and only shows on the run record, as a source with no files.
- **There is no user-level preset.** `~/.claude/CLAUDE.md` is never loadable by name: reading a
  user-level file would need a capability grant (Untrusted by Default), and no preset reaches
  outside the workspace. A preset symlink resolving outside the workspace is skipped and recorded
  with the reason `resolves_outside_workspace`.
- **A fresh worktree may load nothing for a preset.** `CLAUDE.local.md` and the deployed
  `.claude/rules/` files of a framework are gitignored, so a clone or a new worktree does not hold
  them and `local_memory` and `rules` resolve to nothing there. Reported on the run record, not an
  error.
- **Every loaded file is re-read on every turn.** The prefix of an invocation grows by the loaded
  text on each turn it takes; see the measured cost in
  [Agent session context](../pipeline-authoring.md#agent-session-context). Declare presets on the
  nodes that need them, not the pipeline, unless nearly every node does.
- **Where the run shows it.** `runs.agent_context_sources` records each node's effective sources
  with the level each came from (`node`, `pipeline`, `overlay:node`, `overlay:pipeline` or
  `workspace`), and `node_run_offered_context.prefix_instruction_sources` records the per-source
  token attribution of the instruction-file prefix (an estimate of characters divided by four; the
  turn-0 prefix total beside it is the measured figure).
- **An agent node reads its own pack, read-only, and nothing else outside its workspace.** A
  node whose bundle resolves from a first-party pack or a referenced pack's checkout (a pack the
  engine does not copy into the workspace) is granted that **one pack directory** for reading, so
  its instructions can name a file the pack ships, such as the pipeline optimizer's handbook at
  `docs/pipeline-authoring.md`. The grant has three parts, all scoped to the same directory: the
  sandbox binds it read-only; the command carries `--add-dir <pack root>`, which is what the
  AI tool's own permission layer needs before it will read outside its working directory (with
  `agent_environment: isolated` it refuses the read without it); and `ARTALIZED_PACK_ROOT` holds the
  absolute path, the same variable a script node reads, so instructions never guess a path. Because
  `--add-dir` also widens the directory for the AI tool's file-editing tools, the command adds
  deny rules for `Write`, `Edit` and `NotebookEdit` on that directory, so a node that declares
  `tools: [Write]` still cannot write there even when the sandbox is disabled. The grant covers
  *only the node's own pack*: not a sibling pack, not the tree that holds the packs, not the
  platform source, and not any write access. A node whose bundle is in the workspace (an authored
  or installed pack, or a bare `<node>` reference) and an inline-prompt node get no extra
  directory, no extra flag and no `ARTALIZED_PACK_ROOT`. A pack file inside the grant is readable
  by the model, so a pack must not ship anything it would not show an agent running one of its
  nodes. With `ARTALIZED_SANDBOX=disabled` the read-only bind does not exist, so the deny rules are
  the only write guard for the file-editing tools, and a node that pre-approves `Bash` through
  `tools:` can write through the shell there exactly as it can anywhere the operator can.
- **A declared MCP server runs inside the node's sandbox.** The server definition is copied
  verbatim from `.mcp.json` / `~/.claude.json` into the invocation's `--mcp-config`, and the AI
  tool spawns it inside the extension sandbox, so its command must be reachable there.
- **A disabled sandbox does not hand the node the server's environment.** With
  `ARTALIZED_SANDBOX=disabled` (or the persisted `sandbox_mode`), the node's shell still starts from
  an allowlist (`PATH`, locale, `TERM`, `TZ`, `USER`, `LOGNAME`, `SHELL`, `TMPDIR`, the git identity
  and configuration names `GIT_AUTHOR_*`, `GIT_COMMITTER_*`, `GIT_CONFIG_*` and
  `GIT_TERMINAL_PROMPT`, and `GIT_CONFIG_GLOBAL` pointing at the owner's global git config) plus the
  node's own credential grants. `ARTALIZED_SANDBOX`, `ARTALIZED_PACK_SOURCE` and `PYTHONPATH` of the
  server are never visible, and `HOME` is the run-scoped Claude directory for a `claude` node (the
  owner's `HOME` is never forwarded), so `~/.artalized/registered-service.json` is not readable by
  default. Ambient
  `SSH_AUTH_SOCK`, proxy, CA bundle, `XDG_*` and `VIRTUAL_ENV` values are no longer inherited: grant
  them through an explicit injection or pass them as a declared input. See
  [configuration.md](../configuration.md#disabling-confinement).
- **Stand-in AI tools do not resolve the declarations.** Under `ai_tool: artalized-mock-agent`,
  `noop` or `scripted` nothing is loaded, so `mcp_servers` / `instruction_files` / `context_sources`
  are not resolved against the workspace and a mock run starts even where a `claude` run would be refused.

- **Omitting `model` runs on the AI tool's own default, which is the most expensive tier.** No
  contract or binding supplies a fallback (the binding schema has no `model` key), so a node that
  declares no `model:` passes no `--model` flag. REQ-EXTENSION-032 measured this: omitted-`model`
  nodes ran on the tool's default. Declare `model:` on every node whose work does not need it.
- **`workflow` is not a valid node type.** The former `type: workflow` was renamed to `type:
  agent` (commit `fcbd0f7e`); the engine rejects `type: workflow` at registration. There is no
  `doc/nodes/workflow.md` — this file (`agent.md`) is its replacement.
- **`skill:` is rejected on `agent` nodes.** It was removed in favor of `contract:`, which is
  resolved to a concrete implementation through the binding file rather than named directly.
- **`outputs:` on an inline-prompt agent is a typed schema, not the `script`-style routing
  block.** Unlike `script`, an `agent` node's `outputs:` key is *always*
  parsed as a typed output schema (`{key: {type, values?, required?}}`) — there is no
  `mode:`-based routing form for agent nodes.
- **`outputs:` combined with `contract:` is a startup error**, even for a composed
  contract+prompt node — the schema must come from the contract JSON file in that case.
- **`interactive: true` is shared with `script` nodes** but the mechanism differs: an agent uses
  the `human_input` MCP tool call; a script uses the dialog-channel file protocol
  (`ARTALIZED_DIALOG_DIR`) — see [`script`](script.md)'s Gotchas section.
- **`context: shared` does not re-inject pipeline context.** The resumed session already has it
  from when it first started; a `shared` node that changed pipeline context files mid-run would
  not pick up the change. This holds regardless of which session `base_session` names — a
  resumed session was already primed with pipeline context when *its own* base session started.
- **A named `base_session` must be an upstream ancestor.** Naming a node id that does not exist,
  or one that is not transitively upstream of the declaring node, is refused at startup, with
  both node ids in the message.
- **Not every node type records a session to resume.** A valid `base_session` target is an
  `agent` node, or an `agent_router` node executed on the real-AI-tool path (one that carries a
  `contract:`); a `script`, `merge`, `fan-out`, `start`, HITL, or `watch`
  node records none and is refused as a base.
- **Two concurrently-executable nodes cannot name the same base.** Nodes on one sequential path
  may share a base — that is the case this field exists for — but two nodes that can execute
  concurrently (neither is an ancestor of the other, e.g. sibling fan-out branches) naming one
  base session is refused, naming the base and every competing node. Sharing a base across
  concurrent branches would need session forking in the AI tool itself and is not supported.
- **A `base_session` can also be handed down from a calling pipeline.** Inside a subpipeline, a
  node names `base_session: inputs.<name>` instead of a node id — `<name>` is a pipeline-level
  `type: session, source: caller` input the callee declares, fed by the calling pipeline's own
  `pipeline` node (`base_session: <node-id>` naming an ancestor in the *caller*). See
  [`pipeline`](pipeline.md)'s Properties, Lifecycle, and Gotchas sections for the full
  cross-boundary declaration, pairing, and one-level-bound rules; they are not repeated here.
- **`base_session` never shows a resumed transcript under the mock agent.** `--resume` is emitted
  only on the real-AI-tool CLI path; the mock agent (`mock/artalized_mock/main.py`) has no
  session concept at all and accepts no `--resume` flag. A `binding_profile: mock` run exercises
  the declaration and its startup/save validation, but never demonstrates an actual resumed
  transcript — that requires a real-AI-tool run.
- **A bundle-declared `model`/`context` on a `contract:`-plus-binding node used to be silently
  ignored.** No `--model` reached the tool and the node ran on whatever the binding's default
  resolved to, with no error at all. It is now a startup refusal instead — declare `model`/
  `context` on the pipeline node, not the bundle.
- **`interpolate_inputs: true` interpolates every declared input key, not a subset.** Opt-in
  granularity is per node (matching the field's own name), so a node cannot interpolate one key
  while reading another lazily via `read_input` — set it on a whole node, or leave it unset. A
  value whose total interpolated size would overflow the model's context window is a detected,
  reported failure at dispatch time, not a silent truncation.
- **An interpolating node once spent a `read_input` turn anyway.** Before REQ-EXTENSION-099 the
  composed MCP input segment illustrated `read_input(name="upstream_output")` for every node, and
  an empty interpolated value rendered as a heading with nothing under it; a Haiku node read the
  two together as "the value is missing, fetch it" and called `read_input` on its first turn. The
  segment now carries only the variant for the node's mode and the manifest names an empty value
  as empty. A hand-authored bundle that copies the template's two `INPUT DELIVERY` variants gets
  the same selection; a bundle without those markers is left as written.
- **A `shared` node with nothing upstream to continue is refused.** Without `base_session`, a
  `shared` node continues the first upstream node, in input declaration order, that records a
  session — an `agent` node, or an `agent_router` node with a contract. When every upstream is a script,
  the start node or a fan-out node, the node would claim a continued session yet start cold on
  every run, so startup (and a save through the public API) refuses it, naming the node: declare
  it `context: fresh`, or name the session it should continue with `base_session`. Before this
  rule the engine picked the upstream from an unordered set, so a node with several upstreams
  could resume a different session from one process to the next.
- **`context: shared` at a fan-out branch has no session to resume.** A fan-out interior node has
  no live predecessor session in the chain sense at all. A generated pipeline never has this shape: the generator projects a fan-out's interior as a
  called pipeline (`type: pipeline`), and a flat agent unit is `fresh` unless it declares `continues` with a stated
  reason (`doc/pipeline-authoring.md#session-mode`). A hand-authored pipeline carries no such generator-side check,
  so declaring `context: shared` on a fan-out interior by hand is a startable-looking pipeline that resumes the
  wrong session at runtime.
- **Declaring `GH_TOKEN` gives the token, not the `gh` binary.** The agent sandbox `PATH` decides
  whether `gh` resolves. A node that declares the credential and still cannot run `gh` is a `PATH`
  problem, not a missing grant; do not respond by granting more.
- **`side_effects` selects what a replay of this node may touch, and a missing value means `external`.**
  `none` replays in place. `workspace` replays in a throwaway worktree at the recorded
  execution-root commit with the recorded uncommitted diff applied. `external` never replays live:
  it uses only recorded responses or, for an agent node in a pipeline with a `mock` binding
  profile, that profile; otherwise the replay is refused. An `agent` node is AI-bound, so a replay runs it N times per side (original definition and patched definition) and compares the two distributions.

  ```yaml
  nodes:
    summarise:
      type: agent
      side_effects: workspace   # replays in a throwaway worktree, never the live checkout
  ```
