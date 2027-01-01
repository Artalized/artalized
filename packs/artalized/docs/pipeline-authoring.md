<!-- Generated from doc/pipeline-authoring.md by tools/project_pack_handbook.py. Do not edit
     by hand: edit the source and regenerate. A relative link to another repository file does
     not resolve beside this file, so it is written out as its text followed by the repository
     path; links to a section of this document keep working. -->

# Pipeline authoring handbook

This handbook helps you choose between options when you design a pipeline: which node type, how
fine-grained, which session mode, which model tier, where to fan out, how to gate optional work,
what an agent node's session loads, and whether a step is a node at all. It is a decision guide,
not a property reference; for what each field means, follow the links to
`nodes/README.md` (`doc/nodes/README.md`) and `design.md` (`doc/design.md#pipeline-authoring`).

The audience is a human pipeline author or an agent running the generator workflow. For each
decision, read the criteria first, then take the recommended default unless a criterion points
elsewhere. The [Recommended defaults](#recommended-defaults) table collects every default in one
place; a generator that falls back to a row in that table labels the choice "handbook default".

## Node type selection

**Options**

- `script`: deterministic shell or script execution, no LLM.
- `agent_router`: an LLM contract picks one of several downstream branches.
- `agent`: open-ended LLM work through a pack contract, an inline prompt, or a prompt file
  (`prompt_file:`).
- `review`: a human approve/reject gate with reject-and-rerun loop-back.
- `fan-out` plus `merge`: independent parallel items and their join.
- `pipeline`: reuse another pipeline as a nested sub-run.
- `start` / `watch`: triggers.

**Criteria for choosing**

- If the work needs no LLM, use `script`.
- If the decision is computable, use a `when:` gate or a deterministic edge condition instead of
  an LLM node (the Deterministic Orchestration principle).
- If an LLM only has to choose one downstream branch, use `agent_router`.
- If an LLM must send one prompt-text file, use an `agent` with `prompt_file:`.
- If an LLM does open-ended work, use `agent`.
- If a person must approve or reject, use `review`.
- If items are independent and parallel, use `fan-out` with a `merge`.
- If another pipeline already does the job, use `pipeline`.
- For inline `prompt:` versus `contract:`, see
  inline prompt length guidance (`doc/design.md#inline-prompt-length-guidance`).

**Recommended default**: the cheapest node type that satisfies the criteria, in the order
`script`, `when:` gate, `agent_router`, `agent`. Rests on the Deterministic
Orchestration principle. Revisit when a new node type lands.

## Node granularity

**Options**

- One node that packs several independent sub-tasks into one prompt.
- Several nodes, one per sub-task.

**Criteria for choosing**

- Pack sub-tasks into one node when they do not need each other's output; this was measured as
  the cheapest shape (rule of thumb 1 in
  `cost/session-splitting-tipping-point.md` (`doc/cost/session-splitting-tipping-point.md`)).
- Split when a step needs a different node type, a different model tier, a human gate between
  steps, a `when:` gate, or independent retry and observability.

**Recommended default**: pack independent sub-tasks into one node. Rests on the session-splitting
measurement (REQ-PIPELINE-087). Revisit when a measurement shows packing hurting output quality
at larger prompt sizes.

## Session mode

**Options**

- `context: fresh`: a new session with clean context and no leakage; reloads scaffolding.
- `context: shared`: continues the prior session, including its transcript.
- `context: fork`: branches from a `base_session` without mutating it.

The field applies only to `agent` and `agent_router` nodes; see
session control (`doc/nodes/README.md#session-control-on-ai-invoking-nodes`) and
`agent` (`doc/nodes/agent.md`).

**Criteria for choosing**

- Use `fresh` unless a later node must read or build on an earlier node's own session state.
- Use `shared` only for that need, never as a cost saving (see
  [Cost consequences](#cost-consequences)).
- Use `fork` for parallel explorations from a common base.
- `model` and `context` live on the pipeline node, not the bundle; see "Where `model`/`context`
  are honored" in `agent` (`doc/nodes/agent.md`). A fork onto a different model starts with a cold
  cache.
- `cache_ttl` (REQ-PIPELINE-088): leave it unset (the default, a 5 minute window) for tight
  bursts; set `1h` only on a long `shared` chain with real gaps, such as a human pause, a slow
  upstream or a scheduled continuation. This is a qualitative judgment; no `1h` versus `5m`
  cell was measured.

**Recommended default**: `fresh`, with `cache_ttl` unset. Rests on rules of thumb 2, 3 and 5 of the
session-splitting measurement. Revisit when a measurement at longer chains or different cache
pricing finds a crossover.


## Model tier

**Options**

- `haiku`, `sonnet`, `opus`: logical tiers resolved to the platform's default model ids, which the
  workspace's optional `llm_model_mapping.json` overrides alias by alias (see
  Project configuration (`doc/configuration.md#model-aliases-configjson`)).

**Criteria for choosing**

- Administrative or mechanical work (format, extract, route, small transforms): `haiku`.
- Judgment work (reasoning, authoring, review): `sonnet`.
- `opus` only with a stated reason.
- A pipeline-level `model:` sets the default tier for every AI-invoking node that declares none; a
  node's own `model:` wins (REQ-PIPELINE-095). A `shared`/`fork` node with no `model:` inherits its
  base session's model rather than the pipeline default, because resuming a session on another model
  discards its prompt cache. Switching models mid-session warns at startup naming both models; declare
  `model_reason:` on the node when the switch is deliberate.
- Mapping: the demo mapping points each tier at the current `claude-*-5-5` id; the engine warns when
  the model actually served differs from the requested id.
- A declared tier is a request, not a guarantee. REQ-PIPELINE-087 recorded the oauth-session
  channel serving the CLI's active model instead of the declared one. Base any per-tier cost
  claim on `node_run_usage.served_model`, never on the declaration. For tier-controlled cost
  see REQ-EXTENSION-043.

**Recommended default**: `haiku` for administrative nodes, `sonnet` for judgment nodes. Rests on
the generator derivation above and REQ-EXTENSION-043. Revisit when the tier mapping changes or
`served_model` shows the declared tier is not honored on your channel.


## Fan-out boundaries

**Options**

- `fan-out` (`doc/nodes/fan-out.md`) with a `merge` (`doc/nodes/merge.md`) join.
- One node handling all items.

**Criteria for choosing**

- Each branch is its own invocation with its own context; a branch sees no sibling's output, and
  the `merge` is the only point where outputs reunite.
- Per-branch scaffolding cost scales with the branch count, like N `fresh` nodes.
- Fan out when items are independent and benefit from isolation or parallel latency.
- Keep items in one node when they are small and cheap to pack (see
  [Node granularity](#node-granularity)).

**Recommended default**: fan out only when isolation or latency justifies the per-branch
scaffolding cost. Rests on the fresh-arm linear scaling in the session-splitting measurement.
Revisit when per-branch overhead changes.

## Config gating

**Options**

- Resolve the condition at generation: evaluate it against the target workspace's config and emit
  the unit ungated, or not at all (build time).
- A runtime `when:` gate on the node.
- Config-conditional prose inside a prompt ("if X is enabled, do Y").

**Criteria for choosing**

- Project every config condition at run time (REQ-EXTENSION-156, which supersedes the generation-time
  resolution of REQ-EXTENSION-122). A generator reads the conditions, the settings, the prompt regions
  and the substitution sites from the unresolved, versioned build-level export of the upstream build it
  supports (REQ-FEATURES-142), never from a list of its own and never from a workflow template, and
  resolves none of them against a workspace: a unit whose condition holds only under a configuration
  is a node with a `when:` gate on a pipeline config setting, a configuration-dependent sentence is a
  region of the node's instruction text, and a value the text names is a `${config.<id>}` reference.
  One pack per build then serves every project's configuration, two generations under different
  workspace configurations are byte-identical, and a verification of the pack (the bump's branch
  coverage) covers every arm of every setting instead of one workspace's.
- A skipped gate costs no tokens: the node is skipped before dispatch. It stays in the graph, which is
  the price of a pipeline that does not depend on configuration; a matrix of packs generated per
  configuration verifies something no project runs and grows with the settings (n boolean settings give
  2^n packs).
- Gate each node of a configuration-dependent arm, not only its first node: a node that follows a node
  skipped by `when_false: continue` through a `required` edge still runs, so the arm's condition is
  stated on every node of the arm, as one conjunction (`&&`) with the conditions of every enclosing arm.
- A condition the gate grammar cannot express (a disjunction, the negation of a conjunction, a truthy
  check of a non-boolean setting, a retry budget named by a setting) is refused at generation, naming the
  workflow, the fragment and the key; the generator offers no fallback to generation-time resolution.
- A setting is declared once in the pipeline's `<stem>.config.json` with the upstream default, under its
  dotted key (`git.remote_provider`), which every use names the same way: a `when:` gate reads
  `config.git.remote_provider`, a region condition reads `git.remote_provider` (upstream's own markup) and a
  reference reads `${config.git.remote_provider}`. A list-valued setting (`requirements.categories`) is
  declared as a JSON list of scalars and renders as its items joined by `, `, which is how the upstream
  build renders it, so upstream text stays byte-identical. The pack's `manifest.json` `config_sources` maps
  each id to the dotted key in the project's configuration files, in the layering the export states, so the
  project's own files decide every gate. A generator's inputs name no configuration file: a change to the
  project's configuration neither invalidates nor regenerates the pack.
- A rule that needs two settings to hold is one gate with `&&`, not two gates in a row:
  `when: config.enable_stage == true && config.tier == 'premium'`. A chain is not equivalent, because
  the first false gate prunes the second gating node and everything below it, so the outcome depends
  on node order and on each node's `when_false`, and one rule is split across two nodes. The
  conjunction is one decision on one node and a false one behaves as a false single gate. `||` is not
  supported. The same `&&` applies to an edge `when` and to `retry.when`, where a `config.<key>`
  clause may be mixed with node-output clauses (REQ-PIPELINE-142).
- A setting that varies per project and is held in a file the project owns is a workspace-sourced
  config setting: the pack declares `config_sources` in its `manifest.json` (the files in overlay
  order, and the dotted key each setting reads), the server resolves the setting at run start in the
  order workspace value, then the `<stem>.config.json` default, and records its value and origin on
  the run. One installed pack then serves every project whose configuration differs, and an edit of
  the configuration needs no regeneration. A `when: config.<id>` gate and a `${config.<id>}`
  reference follow the workspace value; a per-run `config` override of such a setting is refused, so
  the gates and the pack's own scripts cannot disagree. A file entry may be an object with `conditions`
  (a key read from named earlier files, with `absent_value` for an absent key), so the pack states the tool's
  own layering verbatim, such as a personal file read only when the project does not share its compiled
  output; the run records which files were included or excluded and why. A file entry may also carry
  `locations` (a file kept in the repository under one configuration and in a companion directory under
  another), with one `location_selector` naming the setting that picks the set; a companion location
  names a `find` command the pack declares, which the platform runs once per run tree in the script
  sandbox and never replaces with a path of its own. A pack whose tool answers for its own effective
  configuration declares `resolve` instead: a command that prints one JSON object of setting values, run
  once per run tree and validated like a file value, so the run records what the tool's CLI says
  (REQ-PIPELINE-146). Map no secret: the run record stores values
  in plain text. Registration refuses a mapped setting id that no pipeline of the pack declares and
  a declared default outside the setting's `values`, so a generator maps only declared settings. See
  Config sources declaration (`doc/artifacts.md#config-sources-declaration`) and the reference pipeline
  `example-workspace-config`.
- Text inside an AI node's instructions that differs by configuration (a paragraph that applies only
  under a setting, a value the text names) is a config region or a config site in the instruction
  text, not a node. The engine resolves it when the node starts from the run's resolved settings, so
  one pipeline file serves every configuration, and records the kept and dropped arms, why, and the
  substituted values on the node run (`prompt_resolution`). Choose a region when the rest of the node
  is the same -- one node, one session, one output contract. Choose a `when:` gate when the whole
  node should not run, or when the difference is a different node, tool set or model. The markup and
  the condition grammar are upstream's (`<!-- if: key == "value" -->`, bare setting ids, truthy keys,
  `&&`), not the `when:` grammar, so a generator carries upstream text over unrewritten; regions
  nest, and must not reference a setting that holds a secret: the record stores values in plain
  text. See
  config regions in the instruction text (`doc/nodes/agent.md#config-regions-and-substitution-sites-in-the-instruction-text`)
  and the reference pipelines `example-prompt-regions` and `example-engine-settings`.
- For the grammar, see
  conditional execution (`doc/design.md#conditional-execution-when-gates`). For the declarations, see
  pipeline topology declarations.

**Recommended default**: a runtime `when:` gate or a runtime prompt region on a config setting, for every
config condition a generator projects. Rests on REQ-PIPELINE-141, REQ-PIPELINE-142, REQ-PIPELINE-143 and
REQ-EXTENSION-156, which supersedes the generation-time default of REQ-EXTENSION-034 and
REQ-EXTENSION-122.

**Revisit when**: a setting-dependent decision appears that neither a `when:` gate nor a config region can
state, or a measured run shows a gated unit costing tokens it should have skipped.

## Platform-restricted fragments

**Options**

- Resolve the assistant at generation from the workspace's `default_assistant`, and emit only the
  fragments that apply to it.
- Gate the node on the assistant the run targets: `when: config.engine.assistant == '<backend>'` with
  `when_false: continue`.
- Run the node on every assistant and let its prompt say there is nothing to do.

**Criteria for choosing**

- A fragment that declares `assistants` has a body for only those assistants. On any other it has
  nothing to do and cannot write its required output, so running it fails the run after the earlier
  work has been paid for.
- The assistant a run targets is the backend the run uses, not the workspace's `default_assistant`: a
  pack generated once serves every workspace, so the assistant is gated at run time on `engine.assistant`,
  a setting the engine provides (REQ-PIPELINE-144). It is read-only and is the name of the assistant
  backend (`ai_tool`) of the binding the pipeline resolves (`claude`, or the backend a mock, noop or
  scripted binding profile names), so a gate can never follow a claim about the backend instead of the
  binding the run executes on. It needs no declaration in `<stem>.config.json` and no `config_sources`
  entry, the `engine.` prefix is reserved for the engine, and it is recorded with the run's resolved
  settings under the origin `engine`. A gate reads it as `config.engine.assistant == 'claude'`, a region
  as `engine.assistant == "claude"` and a reference as `${config.engine.assistant}`. A literal that names no
  registered backend is refused at startup. The build-time resolution from `default_assistant` is removed
  (REQ-EXTENSION-156).
- A restriction that names several assistants is one disjunction, which the gate grammar has no operator
  for, so a generator refuses it naming the fragment instead of guessing.
- An assistant the platform cannot run (the export names one no registered backend carries) has no gate to
  write: a literal outside the registered backends is refused at startup, so the generator states the unit
  as unreached for it, with a reason in the branch coverage record, and never emits a gate that is
  silently false.
- The value follows the binding, so a mock binding profile resolves it to the mock backend and a gate on
  `claude` is false in a mock run: an arm gated on a real backend is verified by a run on that backend or
  stated unreached with a reason.

**Recommended default**: a runtime gate on `config.engine.assistant`. Rests on REQ-PIPELINE-144 and
REQ-EXTENSION-156, which supersedes REQ-EXTENSION-093 and REQ-EXTENSION-122.

## Non-interactive runs

**Options**

- An instruction in the prompt ("when `NON_INTERACTIVE` is true, ask nothing").
- A deterministic twin: the interactive node is edge-gated off the flag, a twin is gated on it, and
  a join republishes the outputs of whichever ran.
- The run-level non-interactive mode: the run carries the flag (`artalized run --non-interactive`, or
  `non_interactive: true` in the trigger message), and a gate declares the `non_interactive:` outcome it
  takes, with no prompt, when the flag is set (REQ-PIPELINE-126).

**Criteria for choosing**

- The engine's `interactive` flag is static per node, so a prompt instruction cannot guarantee a person is
  never waited on. A gate that is not run in a non-interactive run can.
- A twin costs a node, an edge and a join per gate, and a flag node feeding them; the run-level mode costs a
  field on the gate and nothing else.
- A pipeline that declares an input named `non_interactive` is non-interactive when it receives a true value, so an
  orchestrator launching it with that input needs no run option; the run flag and the input have the same effect.
- The outcome is the interaction's declared `non_interactive` outcome (`continue` with an optional `option`
  and `selects`, `skip`, `end`, `halt`): `continue` and `skip` publish `non-interactive` as the choice and the
  values the option selects, `end` and `halt` end the run with the declared status and message. Absent one,
  the gate continues with `non-interactive` as its choice and no selected values: a non-interactive run never waits
  and never guesses an answer. A `park` outcome has no deterministic outcome and is refused.
- A unit conditioned `when: {interactive: ...}` and a command that takes the manifest's `NON_INTERACTIVE` as a
  value still read the manifest's `NON_INTERACTIVE` (the latest earlier producer, else the launch input); only a
  `when: {interactive}` unit with no earlier producer needs the flag node.

**Recommended default**: the run-level mode with the gate's declared `non_interactive:` outcome. Rests on
REQ-PIPELINE-126 and REQ-EXTENSION-060 AC-005. Revisit when a gate needs an outcome that depends on a value
only known at run time.

## Script network and credentials

A `script` node is confined to its workspace with no network and no host environment, so a node that
runs `gh` or talks to the git remote needs to ask for egress and a token; without them `gh` answers
"please run gh auth login" and `git fetch` or `git push` cannot reach the remote.

**Options**

- Declare nothing and rely on a token the operator puts on the launching shell's `PATH`.
- Have the generator request `network: true` and `credentials: [GH_TOKEN]` for every script node that
  reaches GitHub, by a declared command or by listing `gh` among its executables.
- Have the manifest declare the capability on every such fragment.

**Criteria for choosing**

- A run on the default binding must reach GitHub without operator-side shims: live runs
  needed a `gh` shim on `PATH` for every node that called `gh`.
- The manifest is the framework's contract and knows nothing about the engine's capability vocabulary, so
  a request the manifest does not declare must come from the projection. A partial block
  (`credentials: []`, `network: false`, a block that names the token without the network) is not a
  statement that the node needs no GitHub access, so it is widened; only a wholly empty
  `capabilities: {}` is an explicit empty grant that is honored.
- A manifest that lists `gh` among `capabilities.executables` has said the node runs `gh`, even when
  the declared command is a framework subcommand no prefix names.
- A request is not a grant: operator policy still narrows what is conveyed.

**Recommended default**: the generator request. A script fragment reaches GitHub when a declared
command starts with `gh`, a remote-talking `git` subcommand (`fetch`, `push`, `pull`, `clone`,
`ls-remote`), or a framework subcommand that calls `gh` or pushes the branch, or
when its manifest lists `gh` among `capabilities.executables`. A reaching fragment is projected with
`network: true` and `credentials: [GH_TOKEN]` (the token is appended to a declared credential list that
lacks it), whether its manifest declares no `capabilities` or a non-empty block. It is withheld for a
wholly empty `capabilities: {}` and for a `github_credential: "none"` waiver, which is refused as stale
when the fragment neither lists `gh` nor runs a reaching command. A structure test over every
generated pipeline fails the build when a script node that reaches GitHub has no
`GH_TOKEN`, no waiver and no explicit empty grant. Rests on the 2026-11-02 live runs and on
REQ-BUG-023. Agent nodes that call `gh`: see
[Agent node GitHub credential](#agent-node-github-credential).

## Script origin access

A `script` node is confined to its workspace and binds no SSH configuration, key or agent, so a step that
pushes the requirement's branch over an SSH remote, or lists or fetches that remote, fails inside the
sandbox ("No user exists for uid" from `git ls-remote`, exit 128). A node asks the engine to do the transfer
instead: the engine, running outside the sandbox, relays git's byte stream through its git broker over the
operator's own SSH setup, so no key, agent socket or `~/.ssh` directory ever enters the sandbox and the
remote URL stays as the operator wrote it.

**Options**

- Run the whole server with `ARTALIZED_SANDBOX=disabled`.
- Switch the remote to HTTPS and inject a token.
- Declare `capabilities.publish_branch` (one branch) and `capabilities.fetch_origin` (read-only) on the
  nodes that need them.

**Criteria for choosing**

- The sandbox stays enforced for every node, the node that publishes included. This covers the branch
  transfer only: whatever else a pipeline does must work under the sandbox too, and other refs, such as
  a tool's own bookkeeping refs, are not published.
- The operator's remote URL and SSH host alias are used unchanged.
- A node can publish only the one branch it declared, never a tag, a deletion, another ref or a
  non-fast-forward update unless it declared `force: true`.
- A declaration is a request: operator policy (`ARTALIZED_NODE_CAPABILITY_PUBLISH_BRANCH`,
  `ARTALIZED_NODE_CAPABILITY_PUBLISH_FORCE`) still narrows it, and a node that declared neither capability
  is refused with a message naming it.

**Recommended default**: the declaration, projected by the generator. A script fragment whose commands start
with `git push` or a framework command that pushes is projected with `publish_branch`, whose `branch` is the reference
held by the node input the workflow's topology names (`publish_branch.branch_input`; several producers of
that input are listed in the wrapper's precedence order, so the first non-empty one wins). `force: true` is
declared only where a topology `publish_branch.force` entry, with its reason, or an explicit force flag marks
the push a force-with-lease after a history rewrite. A fragment whose commands start with `git fetch`,
`git ls-remote` or a framework command that reads the remote and that publishes nothing is projected with
`fetch_origin: true`. A pushing fragment in a workflow that declares no `branch_input` is a generator
finding, and so is a `force` entry for a fragment that pushes nothing. The classifier lives in
the extension's pipeline generator (`_PUBLISH_COMMAND_PREFIXES`, `_ORIGIN_PROBE_PREFIXES`); the
topology keys are in pipeline topology declarations.
Rests on REQ-SECURITY-012. A node that pushes several branches in one step (the integration restack cascade)
cannot be expressed with one declared branch and keeps running without the declaration.

## Agent node GitHub credential

An `agent` node receives no `GH_TOKEN` unless it is granted one, so an agent step that runs `gh`
(or a framework subcommand that calls `gh`) answers "please run gh auth login" even though the
same request on a `script` node succeeds. Live runs needed a `gh` shim for
every such step.

**Options**

- (a) An agent node declares `capabilities.credentials`, narrowed by the same operator policy
  (`ARTALIZED_NODE_CAPABILITY_CREDENTIALS`) as a script node.
- (b) Add `GH_TOKEN` to the blanket agent grant (`_AGENT_CREDENTIAL_ENV_GRANTS`).
- (c) Keep agent nodes credential-free and project each `gh`-calling agent fragment as a `script` node.

**Criteria for choosing**

- Deny-by-default: an agent node that does not declare the credential never receives it, and the token
  reaches only the nodes that asked for it (Untrusted by Default).
- A run on the default binding must reach GitHub without operator-side shims.
- The generator must be able to decide the answer for every node mechanically, so no node is silent
  about it.
- No dependency on a change this repository cannot deliver: upstream fragments stay as they are.

**Chosen: (a).** An agent node that does not declare the credential never receives it. A declaration is
a request, not a grant: `ARTALIZED_NODE_CAPABILITY_CREDENTIALS` still narrows what is conveyed, exactly
as for a script node, and a withheld credential is named in a warning on the node's stderr. Only
`credentials` is declarable on an agent node: network egress is already granted to every agent
execution, and `executables` stays script-only. The declaration does not touch
`_AGENT_CREDENTIAL_ENV_GRANTS`.

- Rejected (b): it gives every agent node GitHub write access by ambient default, which the Untrusted
  by Default principle forbids.
- Rejected (c): it needs upstream fragments to become script-kind, which this repository
  cannot deliver (see
  the upstream requirement drafts), and it
  leaves PR resolve and promotion (REQ-EXTENSION-111) with no path in the meantime.

**Recommended default**: the generator projection. An agent fragment with no declared `capabilities`
whose text runs, in a code block or an inline code span, a command that `_command_reaches_github`
classifies as reaching GitHub is projected with `credentials: [GH_TOKEN]`. A line that assigns the
output of a command or substitutes one (`PR_NUMBER=$(gh pr list ...)`) is read as the command it runs
(`_command_forms`); without that the implement Definition of Ready node held no credential and left
`PR_NUMBER` empty (REQ-EXTENSION-111 live run). The only alternative is an
explicit statement that it needs none: manifest-declared `capabilities`, or a topology
`github_credential: "none"` with a reason. Never silence. A structure test over every generated
pipeline enforces it. Rests on the 2026-11-02 live runs of REQ-EXTENSION-067 and on
REQ-EXTENSION-110. Revisit when upstream fragments can be projected as script nodes, or when a real
binding run shows `gh` absent from the agent sandbox `PATH` even with the token conveyed (the credential
is the token, not the `gh` binary).

**Granting past a manifest statement**: an agent fragment whose manifest declares `capabilities` is never
widened by the projection, so one whose manifest states no credential while its text runs `gh` projects a node
that fails at its first `gh` call. The topology states the widening explicitly: `github_credential: "grant"`
with a `reasons.github_credential` entry (see
pipeline topology declarations). It is the mirror of
the `"none"` waiver and is refused as stale in the same two cases. A script fragment needs no grant, because
the projection already widens every reaching script fragment except the explicit empty `capabilities: {}`; a
script grant on a fragment the rule already widens is refused as stale, and on `capabilities: {}` it widens
the explicit empty grant.

## Repository access

Grant a node a second repository, not the whole host, when the work writes outside the workspace.
The alternative, running the pipeline with `ARTALIZED_SANDBOX=disabled`, removes the sandbox for every
node of the run. A `repositories` grant names the repository in the project's `repositories.json` and
binds only its checkout, linked worktrees and git directory, so the sandbox stays on. The declaration,
the pack grant and the risk of a writable git directory are in
Repositories (`doc/nodes/script.md#repositories`). Declare the grant on the smallest set of nodes that write:
a shared pack pipeline cannot hardcode a project's repository name, so the project's own pipeline names it.

## Script working directory

A wrapper-rendered `script` node runs in the directory the engine started it in, so a parent pipeline
that hands over a delivery's checkout (finalize receives `worktree_path`) has every script node
classify the run from the launch checkout's branch instead. The live runs of REQ-EXTENSION-067
measured this (defect 9).

**Options**

- An engine-level per-node working directory field (`working_directory:` on an `agent` or `pipeline` node,
  REQ-PIPELINE-126).
- A wrapper-level directory change: the wrapper changes into a declared `working_directory` input after
  decoding its inputs.
- Tell agents only, through `additional_inputs`, and leave script nodes where they start.

**Criteria for choosing**

- No engine contract change: the node schema and every consumer stay as they are.
- The same `ARTALIZED_WORKSPACE_ROOT` convention as a `command:` node, so workspace-relative script
  paths resolve against the directory the node moved to.
- An empty input means the launch directory, so a run launched alone behaves as before.
- A nonexistent path fails the node with a nonzero exit naming the path; it never falls back to the
  launch directory.
- The worktree must be inside the run's workspace.

**Recommended default**: the engine field for an agent node and a `pipeline` node (the agents of a called
pipeline start in that directory too), declared by the generator from the workflow's `WORKING_ROOT` input or
its first unconditional `WORKTREE_DIR` producer, so an agent unit is not handed the checkout as an input with a
brief instruction. A script node has no such field, so the wrapper-level change stays for it, declared once per
workflow as a topology `working_directory` default (`{"pipeline_input": "<name>"}` with a reason) with a
per-fragment override; it moves every `type: script` node the workflow emits, including synthesized joins and
halts. Rests on the 2026-11-02 REQ-EXTENSION-067 live runs, REQ-EXTENSION-110 and REQ-PIPELINE-126. Revisit when
the engine gives a `script` node a working directory.

## Script reference

The prose written around a script's command (what the step is for, what each of its outcomes means,
when a retry is the right answer) is explanation, not work. Spent by an agent on every run it is a
recurring cost for text a successful script never needs; dropped, the Agent Watchdog's repair sees
only a command and its error.

**Options**

- Leave the prose in the compiled skill only, and give the repair the command and the error.
- Put the prose in an agent node's brief, so the model reads it on every run.
- A script node's `reference:` field (`doc/nodes/script.md`, REQ-PIPELINE-125): a pack address to a
  Markdown file that no script and no agent receives on a successful run and that the watchdog
  hands to the repair when the node fails.

**Criteria for choosing**

- No token is spent on a run where the script succeeds.
- A failing step is repaired with what the author wrote about it, not from the error alone.
- A reference that does not resolve is refused at startup, never discovered when a repair needs it.
- The prose has one source: the framework manifest's `reference_prose` for a generated step.
- Prose that differs by configuration is one text, not one file per configuration: the reference
  carries the same config regions and `${config.<id>}` sites as an agent's instruction text
  (REQ-PIPELINE-143), resolved from the run's settings when a repair reads it, and validated at
  startup like a prompt. The generator copies the upstream prose over unrewritten.

**Recommended default**: the `reference:` field. The generator writes each script or gate unit's
`reference_prose` to `nodes/<pipeline>/<node>/reference.md`, beside the agent bundles, and sets the
node's `reference` to its pack address; a unit with no prose declares none. A hand-written script node
whose step needs explaining declares `reference:` the same way. The Agent Watchdog hands the text to a
bound repair pipeline as the `node_reference` input (cut at 8 KiB, whole in the evidence file) and
renders it in a skill-bound watchdog's prompt. Revisit when a measured run shows the repair does
not use it.

## Agent session context

What an agent node's session loads before it reads its own prompt. An agent node is not an
interactive Claude Code session: it has one declared job, so it loads only what that job needs.
Everything else is a prefix re-read on every turn of every node.

**Evidence**: the 2026-10-27 audit of two live runs of an implementation pipeline,
`01a17e76-cc40-7d31-a846-f488e289c490` (folded) and `01a17e7d-65e2-7447-8c2b-84bac4bb89b4`
(isolated) on the REQ-BENCHMARK-003 probe fixture decomposed the 50.9k-token prefix of a trivial
node call:

| Prefix item | Tokens |
| --- | --- |
| Claude Code base (system prompt and built-in tool schemas) | 20.7k |
| of which built-in tool schemas | 12.4k |
| `CLAUDE.local.md` | 7.5k |
| of which the interactive routing envelope | about 2.2k |
| of which the PRD and TRD core principles | about 2.6k |
| Coding rules (`.claude/rules/`) | 2.3k |
| Agent listing | 1.0k |
| Skill listing | 2.3k |
| Memory files from ancestor directories of the workspace | 16.9k |

**Isolation probe**: a second measurement on 2026-10-27 (Claude Code 2.1.311,
`claude -p --model haiku --output-format json` from a directory nested inside this checkout;
prefix is input plus cache-creation plus cache-read tokens, one sample per mode) shows what each
setting removes:

| Mode | Prefix | What still loads |
| --- | --- | --- |
| Ambient (no flags) | 66.2k | Everything above |
| Isolated: the engine's `--setting-sources "" --strict-mcp-config` | 40.5k | 17 built-in skills, 6 built-in agent types, the full built-in tool set, the auto-memory index (`MEMORY.md`) |
| Isolated plus `--tools "Read,Bash"` | 14.9k | The auto-memory index |
| Isolated plus `--tools "Read,Bash"` plus `CLAUDE_CODE_DISABLE_AUTO_MEMORY=1` | 6.0k | Nothing beyond the base and the two tools |

The table records Claude Code 2.1.311 on 2026-10-27, one sample per mode. Reproduce it with
`tools/measure_agent_session_prefix.py` (from the dev
venv: `python tools/measure_agent_session_prefix.py --describe`), which runs the same tiny prompt
per mode with the engine's own isolation flags and prints this table. Re-measure on a new Claude
Code version, on a change to the engine's isolation flags or the environment it gives an
invocation, and on a change to the project's `CLAUDE.local.md`, rules, plugins or memory.

The engine's flags also keep the account's claude.ai connectors out (REQ-PIPELINE-117, Claude Code
2026-10-29): the `system` init event of an isolated `claude -p` call listed no MCP server, while the
same call with no flags listed twelve (three user-level servers plus nine claude.ai connectors). `ENABLE_CLAUDEAI_MCP_SERVERS=false` is therefore not set.

So isolation alone meets the routing-envelope, PRD/TRD and coding-rule rules but not the listing or
memory rules: the listings go only with a declared tool set that omits `Skill` and `Agent`, and the
memory index only with `CLAUDE_CODE_DISABLE_AUTO_MEMORY=1`, which the engine sets on every isolated
invocation (REQ-EXTENSION-096).

A pipeline sets most of this with its `agent_session` topology declaration
(field reference): `environment: isolated` drops
the workspace's and user's settings, instruction files, plugins and MCP servers; `tools` declares
the built-in tool set; `instruction_files`, `context_sources` and `mcp_servers` load back only what
a node needs (REQ-PIPELINE-085, REQ-PIPELINE-124). Isolation is the engine default (REQ-PIPELINE-117): a pipeline that declares no
`agent_environment` runs every AI-invoking node isolated, so an isolated pipeline needs no
declaration. A pipeline, or a topology, that keeps `ambient` must state why: a hand-authored pipeline
in `agent_environment_reason`, a topology in `environment_reason`, naming the rule below it departs
from. The generator emits the topology's reason into the pipeline's `agent_environment_reason`, and
both the generator and pipeline startup refuse an `ambient` declaration without one.

### Optional instruction files

`optional_instruction_files` is a pack author's extension point: a fixed path or glob where a project
may add context to a node, without editing the pack and without having to create the file
(field reference (`doc/nodes/agent.md#properties`)). An entry matching nothing loads nothing, so the
pipeline starts in any workspace, and what does match renders after the preset and
`instruction_files` content, read again on every invocation. A node's list replaces the pipeline's.

- **Rule**: declare it on the node that acts on what the project adds; keep a file the node cannot
  work without in `instruction_files`, which refuses startup when it is missing.
- **Reason**: a present file is part of the prefix and is re-read on every turn the node takes.

Every loaded `.md` file, whichever field or preset reached it, enters the prompt without its YAML
frontmatter block, so file metadata such as a rule's `paths:` header costs no tokens.

### Context presets

`context_sources` names a kind of project context instead of a path: `project_memory` (the
workspace `CLAUDE.md`), `local_memory` (`CLAUDE.local.md`) and `rules` (`.claude/rules/**/*.md`),
loaded into the node's system prompt like an `instruction_files` entry
(field reference (`doc/nodes/agent.md#properties`)). It differs from `instruction_files` in three ways
that matter to an author: it is lenient (a missing file loads nothing and is reported, so a
pipeline starts in any workspace), it leaves the tool-managed block out of the two memory
presets, and a workspace can set a default for it in `.artalized/agent-context.yaml`
(workspace default (`doc/nodes/README.md#workspace-default-agent-context`)).

- **Rule**: declare a preset only on a node that acts on what it carries; declare it on the pipeline
  only when nearly every node does. Declare `rules` only on a node that edits code.
- **Reason**: every loaded file is part of the prefix and is re-read on every turn the node takes,
  so a preset costs its size times the turns of every node that loads it. The same files measured in
  the 2026-10-27 decomposition above: `CLAUDE.local.md` 7.5k tokens (the routing envelope about 2.2k
  and the PRD and TRD core principles about 2.6k of it) and `.claude/rules/` 2.3k. A preset is the
  by-name way to load those files, not a cheaper one: `local_memory` loads `CLAUDE.local.md` less its
  managed block, and `rules` loads every file under `.claude/rules/`.
- **Measured cost of the presets**: measured on 2026-11-15 on a real run of `example-context-presets`
  (`default` binding, Claude Code 2.1.322, served model `claude-opus-5-5`, run id
  `01a1e121-f46b-7b2c-a139-b69008804835`), in a demo workspace holding this repository's
  `CLAUDE.local.md` (22 KB) and its eight `.claude/rules/` files (no `CLAUDE.md`: the repository has
  none, so `project_memory` loaded nothing and reported no file). The turn-0 prefix is
  `node_run_offered_context.prefix_tokens`, measured from the first turn's input, cache-write and
  cache-read tokens:

  | Node | Sources loaded | Measured turn-0 prefix | Per-source attribution (estimate) |
  | --- | --- | --- | --- |
  | `bare` | none (`context_sources: []`) | 18,667 | none |
  | `step` | `project_memory`, `local_memory` | 18,688 (+21 over `bare`) | `project_memory` 0, `local_memory` 5 |
  | `override` | `rules` | 22,722 (+4,055 over `bare`) | `rules` 2,841 (eight files, 57 to 1,059 each) |

  Read it as follows. `local_memory` costs next to nothing here because the whole of this
  repository's `CLAUDE.local.md` sits inside the tool-managed block, which the preset leaves
  out: the 7.5k tokens measured on 2026-10-27 above are that block, and the by-name preset does not
  load them. `rules` is the one preset that costs real prefix, +4,055 measured tokens on every turn of
  every node that declares it. The per-source column is `estimated:chars/4`, so it undercounts the
  measured delta of `rules` by 1,214 tokens (about 30 percent): quote the measured delta, and use the
  per-source column only to see which file is big. A control run of the same pipeline in an empty
  workspace (run id `01a1e121-409f-76e3-ab63-51a96d5addf0`) measured 18,656 for all three nodes, so
  the run-to-run difference of an unloaded node is about 11 tokens and the +21 of `step` is within
  twice that noise: treat it as "no measurable cost" rather than 21 tokens. The figures are from one
  run each, not a distribution. Reproduce it with:

  ```bash
  # one-time, in the scratch workspace only: the default binding resolves
  # acme:example-analyse, which no installed pack ships, so give it a stub bundle like the
  # node-usage demo's analyse contract (contract.json copied from the reference pack, agent.md
  # saying "echo the input through write_output")
  mkdir -p <workspace>/.artalized/packs/acme/nodes/example-analyse
  ./demo/launch.sh --no-auth --no-flutter
  artalized --workspace <workspace> run reference:example-context-presets --binding-profile default --no-retry
  ```

- **Recommended default**: off, because the measured run above puts `rules` at +4,055 prefix tokens
  per turn and gives `local_memory` no measurable cost. A pack that writes code can declare one
  preset, `rules`, on the nodes that write, plan or review code (see [Coding rules](#coding-rules)); nodes that need the PRD and TRD core principles declare
  `requirements/prd.md` and `requirements/trd.md` as `instruction_files`, because the managed block
  that carries the embedded copy is exactly what the memory presets leave out.
- **Revisit when**: the Claude Code version or the engine's
  isolation flags change, or the project's `CLAUDE.md`, `CLAUDE.local.md` or rules change size.

The run shows what each node loaded: `runs.agent_context_sources` holds the effective sources and
the level each came from, and `node_run_offered_context.prefix_instruction_sources` holds the
per-source token attribution.

### Routing envelope

- **Rule**: an agent node loads no interactive-session routing envelope, such as a framework's
  main-agent block in `CLAUDE.local.md`. It loads a pipeline-specific envelope only when the
  framework ships one. The `project_memory` and `local_memory` presets leave that block out: it is
  the text between `<!-- >>> <tool> managed >>> -->` and `<!-- <<< <tool> managed <<< -->`,
  and a file with no complete pair of markers is delivered whole.
- **Reason**: the envelope (about 2.2k tokens) tells a root conversational session how to route a
  request to a workflow. A node is already the routed workflow step, so the envelope is read on
  every turn and acted on never.
- **Recommended default**: no envelope. No pipeline-specific envelope exists today.
- **Revisit when**: the framework ships a pipeline-specific envelope.

### Skill and agent listings

- **Rule**: no skill or agent listing reaches a node unless the node invokes a skill or agent that
  has no pipeline equivalent. The topology names that skill or agent in its `environment_reason`.
- **Reason**: the agent listing (1.0k) and skill listing (2.3k) are re-read on every turn so the
  model can pick a capability, but a node's capabilities are declared. Work a node would dispatch
  to a subagent is a `type: pipeline` node instead. Isolation does not remove the listings: the
  isolation probe still found 17 built-in skills and 6 built-in agent types at 40.5k, and they went
  only once a declared tool set left out the `Skill` and `Agent` tools (14.9k). The
  [built-in tool set](#built-in-tool-set) rule is what makes this rule hold.
- **Recommended default**: no listing, by a declared tool set without `Skill` and `Agent`.
- **Revisit when**: the engine requires a declared tool set on every agent node
  (REQ-EXTENSION-096), or can scope a listing to the skills or agents one node declares.

### PRD and TRD core principles

- **Rule**: the project PRD and TRD core principles reach every agent node as declared instruction
  content, such as an `instruction_files` entry.
- **Reason**: they are the project's decision rules (about 2.6k tokens) and every node decides
  something. Today they arrive only inside `CLAUDE.local.md`, together with the routing envelope,
  so a node that drops the envelope must declare them to keep them.
- **Recommended default**: declared instruction content on every agent node. The managed block that
  carries the embedded principles is what `project_memory` and `local_memory` leave out, so declare
  `requirements/prd.md` and `requirements/trd.md` as `instruction_files` rather than relying on a
  memory preset to deliver them.
- **Revisit when**: the framework ships a pipeline envelope that carries them, or the principles
  grow large enough that only some nodes should load them.

### Coding rules

- **Rule**: a coding rule reaches a node only when the node declares it, or when the rule's paths
  match files the node edits.
- **Reason**: the rules (2.3k tokens) govern how code is written. A node that writes code follows
  them, a planner plans work that has to meet them, and a reviewer judges code against them. Another
  node, such as a gate, gains nothing from them.
- **Recommended default**: the `rules` preset on the nodes that write, plan or review code, and none
  elsewhere. A generated pack does this for its review nodes, its planning
  node and its code-writing nodes (REQ-EXTENSION-160).
- **Revisit when**: the engine loads a rule by matching its paths against the files a node edits.

### Built-in tool set

- **Rule**: every agent node runs with a declared built-in tool set.
- **Reason**: built-in tool schemas are 12.4k of the 20.7k Claude Code base, re-read on every turn.
  Declaring the set drops unused schemas, and a declared set is pre-allowed, so a node's permissions
  come from its contract rather than the installing workspace's settings. A review pipeline measured
  35.0K isolated against 17.8K isolated with a six-tool set (2026-09-28); the isolation probe
  measured 40.5k isolated against 14.9k isolated with `Read` and `Bash` (2026-10-27), the drop
  including the skill and agent listings.
- **Recommended default**: the smallest set the node uses. `Bash`, `Read`, `Edit`, `Write`, `Glob`,
  `Grep` and `ToolSearch` for a node that edits files; `Bash`, `Read` and `ToolSearch` for one that
  only reads. A reading node uses `Bash` (`grep`, `find`) rather than `Glob` and `Grep`, whose
  schemas are re-read every turn.
- **Generator default**: the extension's pipeline generator projects the read-only set
  (`Bash`, `Read`, `ToolSearch`) for every agent node and cites this section. The editing set needs
  a declaration that the fragment edits files: the manifest's own declaration once the pinned build
  exports one (an upstream follow-up), otherwise an `edits_files`
  declaration with a reason in the workflow's topology overlay. A fragment that needs another set
  declares its own `tools` with a reason. No workflow-wide `agent_session.tools` default reaches a
  node, and each node's set, its source and its reason are recorded in `<pipeline>.sessions.json`.
- **Revisit when**: the assistant loads tool schemas lazily.

### Ancestor memory files

- **Rule**: no memory file from an ancestor directory of the workspace reaches a node.
- **Reason**: they are the largest single item (16.9k tokens) and belong to whatever contains the
  workspace, or to the interactive user's memory of the project, not to the pipeline. Two kinds
  load. Instruction files of ancestor directories: in the audited runs, two ancestor
  `CLAUDE.local.md` files, because the probe workspace sat inside this checkout (see the
  isolated run record);
  isolation removes these, as it removes every `CLAUDE.local.md`. And the assistant's per-project
  auto-memory index (`MEMORY.md`, "# Memory Index"), which isolation does not remove: the isolation
  probe still loaded it at 40.5k and at 14.9k with a declared tool set, and only
  `CLAUDE_CODE_DISABLE_AUTO_MEMORY=1` dropped it (6.0k).
- **Recommended default**: `environment: isolated` (the engine default since REQ-PIPELINE-117) with
  auto memory disabled for the invocation.
  The engine sets `CLAUDE_CODE_DISABLE_AUTO_MEMORY=1` (REQ-EXTENSION-096) in the environment of
  every isolated invocation (`CLAUDE_ISOLATION_ENV` in
  `pipeline/artalized_pipeline/assistant_backends/claude_code.py`, beside `CLAUDE_ISOLATION_FLAGS`),
  for agent and agent_router node alike. There is no opt-in declaration: no node
  of the generated pipelines needs the index, and an opt-in is its own requirement
  when a node does. An ambient node keeps the assistant's own memory behavior.
- **Revisit when**: a node needs the index, which adds a node-level declaration to turn the switch
  off for it, or an isolated node measures well above about 6.0k plus its tools and prompt.

## Binding profiles

A pipeline meant to be used declares no `binding_profile`: a plain run then resolves the `default`
profile and its agents are real. Mock agents are for tests, which ask for them
(`--binding-profile mock`, or `binding_profile="mock"` from code). Ship a `default` binding for every
pipeline that binds a contract, and a `mock` binding for the tests. Only the demo pipelines and the
`reference` pack declare `binding_profile: mock`, so that they can be tried without a model.

## Project overlays

A project that needs a pack pipeline's nodes to load an MCP server, an instruction file, a context
preset or a different built-in tool set has four ways to get there. Choose the lightest one that does the job.

- **Rule**: to change only `mcp_servers`, `instruction_files`, `context_sources` or `tools` on a pack
  pipeline, commit
  an overlay at `.artalized/overlays/<pack>/<pipeline>.yaml` (format and refusals (`doc/nodes/README.md#overlaying-agent-context-from-the-project`)).
  Copy the pipeline, or vendor the pack, only when the change is structural.
- **Reason**: the overlay holds the delta and nothing else. The engine merges it onto the pack
  pipeline in memory at load time, so the pack's file stays untouched and every later upstream fix
  to it still arrives. A pipeline copied under `.artalized/extended/pipelines/` or a vendored pack
  freezes the whole file at the revision it was copied from. Each run records the overlay it applied
  and a node's definition hash covers the merged values, so a change in behavior or token cost is
  attributable to it.

| Situation | Choose | Why |
| --- | --- | --- |
| The pipeline is isolated (the default) and the project needs another MCP server, instruction file, context preset or tool set on some nodes | Overlay | A delta of four fields, nothing copied, upstream changes keep arriving |
| Every isolated pipeline of the workspace should load the same project context | `.artalized/agent-context.yaml` | One file sets the lowest-precedence default for `context_sources` and `instruction_files`; a node or pipeline value still wins |
| The pipeline runs ambient and the project's own `.mcp.json` and rules already load | Nothing to add for `mcp_servers`, `instruction_files` and `context_sources`; an overlay setting any of them on an ambient pipeline is refused at startup. `tools` may still be overlaid | Ambient already loads the project's configuration; moving the pipeline to isolated plus declared fields needs measured cost figures first |
| The project needs a node added, an edge rewired, a `when:` gate, a `model` tier, `context` or `base_session` changed, or a fan-out boundary moved | A pipeline copied under `.artalized/extended/pipelines/`, or a change to the pack | The overlay cannot touch structure, and a structural change goes through the pipeline generator (`.claude/rules/authoring-pipelines.md`) rather than a hand edit of generated output |
| The project needs to change what a node's prompt, script or contract does | A vendored pack | Those assets live in the pack, not in the pipeline file |

- **Recommended default**: overlay first. Start from an overlay whenever the delta is one of the
  four fields, and let the startup refusals tell you when it is not.
- **Revisit when**: the generator promises node-id stability across regeneration. Until then a
  regenerated pipeline that drops or renames an overlaid node id makes startup refuse, naming the
  overlay file and entry, so a stale overlay fails loudly instead of applying to nothing.

## Purpose and keywords

A pipeline declares what it is for with two optional top-level fields (REQ-CLI-032), described in the
pipeline schema (`pipeline.schema.json`):

| Field | Type | Limit | Meaning |
|---|---|---|---|
| `description` | string | one line, at most 160 characters | The pipeline's purpose, in one sentence. |
| `keywords` | list of strings | one to eight entries of at most 40 characters, one line each | Words and phrases that tell an assistant when to reach for the pipeline. |

The generated assistant skill (`artalized skill generate`, see
the configuration guide (`doc/configuration.md#assistant-skill-artalized-skill-generate`)) lists the purpose
beside each launchable pipeline and builds its always-loaded description from the keywords. Both fields
are optional for a pipeline a user owns, which is then listed by its reference alone. A pack is
different: pack validation (`artalized-engine install-packs`, and server pack registration) rejects a
launchable pipeline (`user_invocable` not false) that lacks either field, or whose text is multi-line or
over a limit, and names the pipeline. A pipeline that only runs as a sub-pipeline of another declares
`user_invocable: false` instead and needs neither.

For a generated pipeline the two fields are declared in `projection/topology/launch-metadata.json`, keyed
by pipeline id (`{"description": ..., "keywords": [...]}`, or `{"user_invocable": false}`), and applied by
the extension's pipeline generator; an entry that breaks the limits above is refused at generation
time, and the committed pack is checked against the declaration, so a launchable generated pipeline
with no entry fails pack validation.

## Node shape

Rules for whether a step is a node at all, and which kind. The audit above found each one broken.
They extend [Node type selection](#node-type-selection) and [Config gating](#config-gating)
rather than replacing them.

### Agent node with nothing to do

- **Rule**: an agent node that declares no outputs and changes nothing is not an agent node. Fold
  its work into the node that consumes it, or drop it.
- **Reason**: it pays a full agent prefix to produce nothing a downstream node can read, and nothing
  a check can verify.
- **Recommended default**: every agent node declares an output or a workspace effect.
  A printed message is not by itself a workspace effect (a report, a listing, a restated
  instruction): it reaches no downstream node and no check can verify it. A node that only states is folded into its
  consumer or dropped, not waived.
- **Measured**: in the baseline update run of an integration pipeline,
  `01a1c13f-ba31-7ec1-b40a-a315fdec9249`, the statement nodes `special_directives` (2 turns, 0.0304
  USD reported, 128,086 cache-read tokens) and `overview` (3 turns, 0.0394 USD, 35,743 cache-read
  tokens) together cost 0.0698 USD, 24 percent of the run's reported cost, and produced nothing a
  later node read. This is a measurement from that run, not a forecast.
- **Revisit when**: the engine records side effects a node may legitimately produce without
  declaring them.

### Deterministic CLI step

- **Rule**: a deterministic CLI step is a script node, per the "no LLM, use `script`" criterion of
  [Node type selection](#node-type-selection).
- **Reason**: an agent node running one command pays the prefix to type it, and adds a model that
  may run it differently.
- **Recommended default**: `script`.
- **Revisit when**: the step needs judgment about its own output.

### Prose precondition

- **Rule**: a prose precondition ("skip this when X") is a `when:` gate on a computable signal, per
  [Config gating](#config-gating).
- **Reason**: a node told in prose to check and skip still starts a session and pays its prefix to
  conclude it should do nothing. One such node of an implementation pipeline spent
  3 turns concluding it should skip (run `01a17fa8-4704-7bfa-8218-1dc9c6ddf43d`, 2026-10-28), each
  one on a session that had already paid its prefix.
- **Recommended default**: a `when:` gate, with the signal computed by an upstream script node when
  no existing output carries it.
- **Revisit when**: the condition is not computable.

### Gate-only node in a shared session

- **Rule**: a gate-only node, one that only decides whether work proceeds, does not continue a
  shared session above 50k tokens of session context. It runs as a script, or in a `fresh` or
  `fork` session holding only what it reads.
- **Reason**: on the isolated run `01a17e7d-65e2-7447-8c2b-84bac4bb89b4` one shared session carried
  ten nodes from 44k to 195k tokens; the gate-only tail nodes added 10-16k tokens of work each but
  re-read 0.5M to 1.4M each. A fresh session costs about 47k (a review capture session) to 50.9k
  (the ambient prefix), so above that size continuing costs more per turn than starting fresh.
- **Recommended default**: no shared session for a gate-only node above 50k tokens.
- **Revisit when**: per-turn prefix tokens are recorded for every agent invocation
  (REQ-PIPELINE-111), so the threshold can be measured per pipeline rather than taken from one run.

### Input delivery

- **Rule**: an agent node's declared inputs are interpolated into its prompt by default
  (`interpolate_inputs: true`, `agent` node reference (`doc/nodes/agent.md`)). A node stays on
  `read_input` only through a reasoned opt-out that names the input that is large or optional. The
  engine interpolates per node, not per key, so one such input keeps all of that node's inputs on
  `read_input`. In a generated pipeline the opt-out is a topology declaration: the workflow-wide
  `agent_session` field or the per-fragment
  `interpolate_inputs` object, and
  generation refuses either without a reason. A `single_shot: true` agent node always interpolates
  its inputs, because the Messages API call that may serve it has no `read_input` tool
  (single-shot nodes (`doc/nodes/agent.md#single-shot-nodes-single_shot`)). A `single_shot` agent node
  whose answer nobody waits for can add `batch: true` to be sent as a half-price Message Batches
  request, at the cost of a run that waits for it (batch nodes (`doc/nodes/agent.md#batch-nodes-batch`)).
- **Reason**: each `read_input` call is a tool turn that re-reads the whole accumulated session
  context. The benchmark
  ran one node with a 20,000-character input in both modes, 3 runs per mode back to back, on
  `claude-haiku-4-5-20251001`. Interpolation used about 2.7x fewer total input tokens (about 34,600
  against 93,900) and ran about 2x faster wall-clock (1.9-2.2x; 6.2-7.6s against 12.1-13.9s), with
  no context-window overflow. Caveat: the sample is 3 runs per mode on one synthetic input at one
  size, so it supports the default and says nothing about inputs near the budget below.
- **Threshold**: the engine refuses a node whose interpolated inputs total more than 400,000
  characters (`_MAX_INTERPOLATED_PROMPT_CHARS` in `pipeline/artalized_pipeline/runner.py`), raising
  `InterpolatedInputTooLargeError` before the agent starts. A node whose inputs can approach the
  400,000-character per-node total, or whose input is optional and often unread, opts out and names
  that input in the reason.
- **Recommended default**: interpolate.
- **Revisit when**: the engine gains per-key interpolation, or a measured run shows an interpolated
  input that is routinely unread costing more than its `read_input` turn.

### Output delivery

- **Rule**: an agent node whose declared outputs are a few small structured values returns them in its
  final message with `output_delivery: final_message`. A
  node that does not fit that shape keeps `write_output` until a measurement on its kind of work
  says otherwise. The field is opt-in per node (`agent` node reference (`doc/nodes/agent.md#returning-outputs-in-the-final-message`)).
- **Reason**: a `write_output` node spends a tool turn to write its outputs and a turn that reads the
  result, and each re-reads the whole session context; a final-message node spends neither. What it
  gives up is the call-time rejection of a bad write, and a failed block costs a retry turn that
  resends every key. The server-driven benchmark
  (`doc/cost/REQ-PIPELINE-116-benchmark-results.md`)
  ran one node with four declared outputs and no tool use in both modes, 3 runs per mode, on `haiku`
  (`claude-haiku-5-5`). `final_message` averaged 2.3 turns against 5.0, re-read 37,696 cache tokens
  against 94,325 and wrote 1,977 output tokens against 2,075, at an equal 0% failure rate, but both
  modes retried on every run. The tool-using measurement
  (REQ-EXTENSION-152)
  ran generated pack shapes with 1 to 3 outputs on `sonnet` (`claude-sonnet-5-5`), 3 runs per mode each,
  and was repeated on 2026-12-25. On the two shapes that edit no file, `final_message` took fewer turns
  and cost less both times: a document review 0.0388 against 0.0595 USD, then 0.0335
  against 0.0483; a finding validation 0.0320 against 0.0506, then 0.0274 against 0.0525.
  On the file-editing shape, a triage of findings, the turns were equal both times and
  the cost was lower once (0.0355 against 0.0405) and higher once (0.0338 against 0.0322), so a
  file-editing node does not qualify. The benchmark runs `write_output` first, so that mode also pays
  for the cold cache and its cost is somewhat overstated. The shape with an `enum` output
  is no evidence: its output is optional, and its `write_output` runs did not
  always write it. The sample says nothing about other tiers, a fourth output, or an `enum` or
  `boolean` beside a number or a list.
- **Threshold**: a non-interactive node qualifies for `final_message` in one of two shapes. A node whose
  outputs are all scalars (`string`, `boolean`, `integer`, `path` or `enum`) qualifies with at most 4
  outputs, on any tier and with any tools. A node that returns a `number` or a `list` qualifies with at
  most 3 outputs, each typed `string`, `number` or `list`, on the `sonnet` tier and without a
  file-editing tool (`Edit`, `Write`, `NotebookEdit`); `Bash` and read tools are allowed. That is the
  limit of what REQ-EXTENSION-152 measured. Any other node keeps `write_output` until a measurement
  covers it. The generator (the extension's pipeline generator) applies this threshold and cites this
  section.
- **Narration**: a generated agent node gives no progress narration: it states results, not what it
  is about to do. Narration is output tokens on every turn, and output tokens are the dearest token
  class. The generator's agent-prompt template carries one sentence saying so
  (`NO_NARRATION_INSTRUCTION` in `tools/node_bundle_projection.py`).
- **Recommended default**: `final_message` for a node of the shape above. The engine default stays
  `write_output`, so a node that does not set the field is unchanged.
- **Revisit when**: paired runs, with the mode that runs first alternating, cover a file-editing node,
  another tier, a fourth output, or an `enum` or `boolean` beside a number or a list; or a
  `final_message` node fails first-attempt validation where its `write_output` form did not.

## Efficiency check

`artalized-engine check-efficiency <pipeline>` (REQ-PIPELINE-114) reads a pipeline definition and
the contracts of its agent nodes and reports each rule below that the definition breaks, with the
node, a severity and the rule's section anchor. It makes no AI call, so it costs nothing to run
before a pipeline spends tokens. `--format json` prints the machine form, a list of
`{node, rule, anchor, severity, message}`. It reports a definition pipeline startup would refuse
(an `ambient` environment without a reason) as a finding instead of failing, and exits non-zero only
when a finding is error-level.

| Rule | Severity | Anchor |
| --- | --- | --- |
| An agent node whose contract declares no outputs | error | [Agent node with nothing to do](#agent-node-with-nothing-to-do) |
| `agent_environment: ambient` without an `agent_environment_reason` | error | [Agent session context](#agent-session-context) |
| An isolated agent node whose declared `tools` set includes `Skill` or `Agent` | error | [Skill and agent listings](#skill-and-agent-listings) |
| An agent node with no declared `tools` set | warning | [Built-in tool set](#built-in-tool-set) |
| An isolated agent node with no declared `tools` set, so the listings still reach it | warning | [Skill and agent listings](#skill-and-agent-listings) |
| A gate-only agent node continuing a `shared` session after an upstream agent node | warning | [Gate-only node in a shared session](#gate-only-node-in-a-shared-session) |

Two proxies stand in for facts a definition does not carry. A node declaring no outputs is reported
even when it edits the workspace, because a workspace effect is not visible in a definition; a node
that does edit it is a judgment for the author or the optimizer, not a defect the check can
confirm. A node is gate-only when every output its contract declares is read only by a `when:`
expression, a conditional input edge, a retry condition or a pipeline output (a node declaring no
outputs is gate-only vacuously), and the 50k-token threshold is approximated by any upstream agent
node in the same session chain, because the first turn alone measured 42.6k to 46.3k. Measuring the
real session size is the revisit condition of that rule.

Generation holds the first rule to a stricter line for a node that only states. The generator
refuses a new or reworded waiver of it for a node projected from a fragment that declares no
command, invocation, output, interaction or caller-contract input, unless the committed
efficiency waiver ratchet lists that
node with the same reason, and refuses a list entry no waiver backs, so the list only shrinks.
Whole-pack generation by the extension also writes
`pipelines/efficiency-report.json` into the pack, which the extension commits per supported build under
`projection/builds/<commit>/pack/` (never hand-edited: a change goes through the generator, the topology, the pack-owned
scripts or a ledgered patch in `projection/patches/ledger.yaml`, and `tools/pack_ledger.py check` fails when the committed
pack is not what they produce). The report holds the per-pipeline counts of agent nodes,
shared-session nodes, shared nodes without a stated reason, no-output findings, waivers and
undeclared-tier nodes (the last may only fall, see [Model tier](#model-tier)), and
a regeneration into a directory that already holds a report fails when a pipeline's undeclared-tier count
rises above the one that report records.

The check does not compute the rules that need judgment: a [deterministic CLI
step](#deterministic-cli-step) run by an agent, a [prose precondition](#prose-precondition), model
tier and session mode. The pipeline-optimizer takes the check's findings as given and applies those
by judgment, citing the section of each. the extension's pipeline generator runs the check on
every pipeline it generates and refuses one with an error-level finding unless the topology states
a reason for that node and rule in
`efficiency_waivers`.

The optimizer's script node prints the findings with `--format json-line`, the same list on one
line, because a script node's `outputs.<name>: stdout` channel keeps only the last non-empty stdout
line, and the indented `--format json` form would reach the agent as its closing bracket.

### Where the handbook reaches an agent

An agent node runs in the user's workspace and cannot read this repository's `doc/` directory, so
this file is the single authored copy and the `artalized` pack ships a generated one,
`packs/artalized/docs/pipeline-authoring.md`, which the pipeline-optimizer's instructions name as
the first place to read the rules. `tools/project_pack_handbook.py` writes the copy (`--check`
reports a stale one), and `pipeline/tests/test_pack_handbook_projection.py` fails when the committed
copy differs from its projection. Edit this file, then run the tool. The engine resolves a first-party
pack from the platform and does not copy it into a workspace, so it grants an agent node read access
to its **own pack's directory**, read-only, and nothing else outside the workspace: the absolute
path is exported to the node as `ARTALIZED_PACK_ROOT`, and the optimizer's instructions tell it to
read `docs/pipeline-authoring.md` under that root (see
the agent node's gotchas (`doc/nodes/agent.md#gotchas--common-misreads`)). A live run (2026-10-30)
that handed the agent the pack copy's absolute path before this grant existed was refused
permission to read it.

## Watchdog repair verdict and exit code

A pipeline whose `watchdog:` block binds a repair pipeline (`watchdog.pipeline`) gets up to
`max_attempts` repair attempts per failed node. Two engine contracts keep those attempts cheap and
the repair free of text matching (REQ-PIPELINE-133).

- **Final verdict.** The repair pipeline may declare an optional top-level output named
  `repair_verdict`. When its value is `final`, the engine ends the node's recovery after that
  attempt and starts no other: the node fails terminally, the incident records the verdict as the
  watchdog diagnosis and `attempts` as the number actually made. Any other value, an empty value or
  no such output keeps every attempt up to the cap, so a repair pipeline that declares nothing
  behaves as before. A patched re-run that passes still recovers the node: the verdict only stops
  further attempts and never marks a node recovered. It applies to a pipeline-bound watchdog only; a
  skill-bound watchdog keeps its confidence gate.
- **Exit code.** The failed node's process exit code is the declared repair input `exit_code` and
  the `exit_code` key of the evidence file (`version` stays `1`). It is set when a script node's
  process exited non-zero and is empty (`null` in the evidence file) for every other failure: a
  timeout, an agent node, an agent_router node. A repair pipeline reads it as data instead of parsing
  `failure_reason`. Every repair pipeline must declare the input, like the others in
  `watchdog_repair.REPAIR_INPUT_NAMES`, or startup refuses the binding.

**Criteria for choosing**

- Return `final` only when the repair has established that no attempt can change the outcome, for
  example a node that halted by declaration, so the remaining attempts would spend tokens for nothing.
- Return nothing, or any other value, when another attempt might succeed.

**Recommended default**: declare no `repair_verdict`; a repair pipeline returns `final` only on a
verdict it can justify. See the reference pipeline `example-watchdog-final-verdict`
(demo (`doc/demo.md`)).

**Revisit when** a measured run shows repairs that spend their remaining attempts on a node they
already found unrepairable.

## Self-repair integration

A pipeline whose `watchdog:` block binds a repair pipeline (`watchdog.pipeline`) also names the
pipeline that consumes the repair findings of that repair through `watchdog.integration`, a
`<pack>:<id>` reference the engine validates at startup (the pipeline must resolve and declare
`finding_path` as its only required input). Without it a defect repaired in one run is met again
in the next, because the patched copy lives only in the run that produced it.

- **Generated default**: the integration pipeline of the extension, declared once for the whole pack in
  `projection/topology/watchdog.json` (`watchdog.integration`, with a stated reason) and emitted
  into every generated pipeline's watchdog block. Change it there and regenerate,
  never in a generated file.
- **Cost**: none in tokens. The integration pipeline has no agent node, and it runs as a run of its
  own after the recovering run has ended, so it is outside the watchdog `max_budget`.
- **Starting it is an operator opt-in**: the engine only records which node run carries a proven
  repair finding. The server starts the integration run when the `watchdog_integration` setting in
  `.artalized/server.json` is on, which it is not by default. A merge without a pull request needs
  the owning repositories' branch protection to admit the integration identity, so that decision
  belongs to the operator, not to the pipeline author
  (branch protection (`doc/repair-finding.md#branch-protection-for-patch-integration`)).
- **Scope**: trusted development only; the production integration runs with
  `ARTALIZED_SANDBOX=disabled`.

**Revisit when** the integration identity can be scoped narrowly enough to make the server
setting default to on, or when a measured run shows the finding is consumed by something other
than a pipeline.

## Cost consequences

The measurement in `cost/session-splitting-tipping-point.md` (`doc/cost/session-splitting-tipping-point.md`)
(REQ-PIPELINE-087) ranks the three shapes qualitatively as `single < fresh < shared`, with no
crossover found at chain lengths 1 to 5.

- Packing independent sub-tasks into one node was cheapest.
- N `fresh` nodes cost roughly linearly in N, because each reloads scaffolding.
- Chained `shared` was measured more expensive than `fresh` at every tested length, because each
  later turn re-reads the growing transcript. `shared` is justified by needing prior session
  state, never as a cost saving.
- Served-model caveat: the measurement declared `sonnet` but was priced against what the oauth
  session actually served, overwhelmingly `claude-opus-5-5`. The ranking, not any absolute
  figure, is the durable takeaway, so this handbook quotes none.

**Revisit when** a future measurement at longer chains or under different cache pricing finds a
crossover.

## Recommended default on a gate

**Options**

- No default: every gate waits for a person, whatever the run.
- A `non_interactive:` outcome on the gate node: the whole node takes it when the run is non-interactive.
- A recommended default on the waiting turn: the asking node states `recommended` and
  `recommended_reason` (`request.json` of an `interactive: true` script, the `human_input` arguments of an
  `interactive: true` agent), and a client sees it on the gate.

**Criteria for choosing**

- Declare a recommended default only for a decision that is safe to take unattended: a choice between
  equivalent routes, a retry, a scope the author would pick anyway, a confirmation whose refusal is
  harmless.
- Do not declare one for an approval of spend, a credential, a merge or a deletion, nor for anything hard to
  undo. A `review` node carries none, and a gate without one always goes to the user.
- A chat assistant answers by it only when the user's own request authorized unattended work, and reports
  each gate it answered that way, so a default is a suggestion the user can audit, not a bypass.
- A recommended value outside a closed set of choices is dropped with a warning in the node run's log.

**Recommended default**: none; declare one per gate that meets the first criterion. Rests on REQ-CLI-037.

## Recommended defaults

| Decision | Default | Criterion | Rests on | Revisit when |
| --- | --- | --- | --- | --- |
| Node type | Cheapest type that fits: `script`, `when:` gate, `agent_router`, `agent` | No LLM if the decision is computable | Deterministic Orchestration principle | A new node type lands |
| Node granularity | Pack independent sub-tasks into one node | Sub-tasks need no shared output | REQ-PIPELINE-087 rule 1 | Packing degrades quality at larger sizes |
| Session mode | `fresh`, the generator default for every agent node; `shared` only when a flat agent unit declares `continues` with a stated `session_reason` | No later node needs earlier session state | REQ-PIPELINE-087 rules 2 and 3, REQ-EXTENSION-119 | A crossover is measured |
| Cache TTL | Unset (5 minute window) | Tight back-to-back bursts | REQ-PIPELINE-087 rule 5, REQ-PIPELINE-088 | A `1h` versus `5m` cell is measured |
| Model tier | `haiku` administrative, `sonnet` judgment, `opus` only with a reason; the generator records each node's tier source (`overlay`, `manifest`, `default`, `inherited`) and a reason for any tier above `haiku`, and the efficiency report ratchets the count of undeclared tiers | Kind of work | Generator tier derivation, REQ-EXTENSION-043, REQ-EXTENSION-119 | The mapping changes or `served_model` disagrees |
| Fan-out | Only when isolation or latency pays for per-branch scaffolding | Independent, non-trivial items | REQ-PIPELINE-087 fresh arm | Per-branch overhead changes |
| Config gating | Runtime `when:` gate or prompt region on a pipeline config setting, for every config condition; nothing resolved against a workspace at generation | One pack per build serves every project's configuration and the bump verifies every arm; a false gate skips the node before dispatch, so it costs no tokens | REQ-PIPELINE-141, REQ-PIPELINE-142, REQ-PIPELINE-143, REQ-EXTENSION-156 (supersedes REQ-EXTENSION-034 and REQ-EXTENSION-122) | A setting-dependent decision appears that neither a gate nor a region can state, or a measured run shows a gated unit costing tokens it should have skipped |
| Platform-restricted fragment | Runtime gate `when: config.engine.assistant == '<backend>'`; the build-time resolution from `default_assistant` is removed | The fragment has a body for only some assistants, and a pack generated once serves every workspace | REQ-PIPELINE-144, REQ-EXTENSION-156 (supersedes REQ-EXTENSION-093 and REQ-EXTENSION-122) | An assistant the platform cannot run must be run, or a restriction needs a disjunction the gate grammar lacks |
| Agent node GitHub credential | Generator projection of `credentials: [GH_TOKEN]` onto an agent fragment whose code reaches GitHub; `github_credential: "none"` with a reason as the only alternative | Deny-by-default, mechanically decidable, no upstream change | [Agent node GitHub credential](#agent-node-github-credential), REQ-EXTENSION-067 live runs, REQ-EXTENSION-110 | Upstream fragments can be projected as script nodes |
| Script working directory | Agent and `pipeline` nodes declare the engine's `working_directory:`; a script node keeps the wrapper-level change into a declared `working_directory`, as a workflow default with a per-fragment override | An agent's start directory is the engine's; a script's empty means the launch directory, nonexistent fails naming the path | [Script working directory](#script-working-directory), REQ-EXTENSION-067 live runs, REQ-EXTENSION-110, REQ-PIPELINE-126 | The engine gives a script node a working directory |
| Agent environment | `isolated`, the engine default, with auto memory disabled; `ambient` only with an `agent_environment_reason` (`environment_reason` in a topology) naming the rule it departs from | No routing envelope, listing or ancestor memory file reaches a node | [Agent session context](#agent-session-context), 2026-10-27 prefix decomposition and isolation probe | the engine disables auto memory on every isolated invocation (REQ-EXTENSION-096) |
| Tool set | Declared, the smallest set the node uses, without `Skill` and `Agent`; the generator defaults to the read-only set (`Bash`, `Read`, `ToolSearch`) and adds `Edit` and `Write` only for a node the overlay declares `edits_files` | Built-in tool schemas are 12.4k of the 20.7k base, and the set is what removes the listings | [Built-in tool set](#built-in-tool-set), a review pipeline 2026-09-28, isolation probe 2026-10-27, REQ-EXTENSION-119 | The assistant loads tool schemas lazily |
| Input delivery | `interpolate_inputs: true`; opt out only with a reason naming the large or optional input | Inputs total well under the 400,000-character interpolation budget and are read on most runs | [Input delivery](#input-delivery), REQ-PIPELINE-065 | The engine gains per-key interpolation, or a measured run shows a routinely unread interpolated input costing more than its `read_input` turn |
| Output delivery | `final_message` for a non-interactive node with at most 4 scalar outputs, or on `sonnet` without a file-editing tool with at most 3 outputs typed string, number or list; `write_output` otherwise | Measured twice on tool-using sonnet shapes, 3 runs per mode: fewer turns and a lower cost per run on both shapes that edit no file, no turn saved on the file-editing shape | [Output delivery](#output-delivery), REQ-EXTENSION-152 | Paired runs with alternating mode order on a file-editing node, another tier, a fourth output, or an enum or boolean beside a number or a list |
| Instruction content | PRD and TRD core principles declared on every agent node; coding rules on the nodes that write, plan or review code | Every node decides; only those nodes act on the rules | [Agent session context](#agent-session-context) | The framework ships a pipeline envelope carrying the principles |
| State probe | Declared only when artifacts can show the work's progress; a read-only script, never an agent; entry boundaries at session chains | A probe costs no tokens, an agent probe would | [State probe and entry plans](#state-probe-and-entry-plans), REQ-PIPELINE-136 | A probe needs judgment the artifacts cannot give |
| Self-repair integration | `watchdog.integration` on every generated pipeline that binds a repair pipeline; started only when the operator enables `watchdog_integration` | A proven repair must not be lost with the run that made it; it costs no tokens | [Self-repair integration](#self-repair-integration), ADR 0008 flow step 4 | The integration identity can be scoped narrowly enough to default the setting on |

## State probe and entry plans

Declare a `state_probe:` when the artifacts of a pipeline's work (files, git refs, commits) can
show how far the work got outside any run: a developer wrote the spec by hand, or a run record is
missing. The probe is a script and never an agent, so it spends no tokens; it reads and never
writes. It reports each node `done` (outputs plus evidence), `not_done` or `undecided`, and states a
contradiction rather than guessing.

A pipeline is enterable when the nodes before a plausible entry have typed outputs (the plan
supplies them and the engine validates them) and when no session chain crosses the entry: a
session chain is an entry boundary, because a node cannot continue the session of a node that was
assumed. A pipeline that declares no probe can still be entered with a caller's plan that decides
every node before the entry.

## Exercises

A pipeline ships its own named exercises (`<pipeline>.exercises.json`,
exercises.md (`doc/exercises.md`)). Cover each branch a routing node can take with one exercise that
declares it, and cover a mode decided inside a node with one whose `checks` assert the outcome; do
not add an exercise per input value that follows the same path. Give a mocked agent that decides a
branch a mock workflow that routes on the request, or every exercise falls to the default arm. A
generated pipeline's exercises are declared in its topology and regenerated, not edited.

## Related

- Node types (`doc/nodes/README.md`) and the per-type files it indexes
- Overlaying agent context from the project (`doc/nodes/README.md#overlaying-agent-context-from-the-project`):
  the overlay file format, merge rules and refusals
- Pipeline exercises (`doc/exercises.md`): the named scenarios a pipeline ships with
- Pipeline authoring in the design document (`doc/design.md#pipeline-authoring`)
- Context in the design document (`doc/design.md#context`)
- Session-splitting tipping point (`doc/cost/session-splitting-tipping-point.md`)
- Agent session prefix probe (`tools/measure_agent_session_prefix.py`): reproduces the isolation
  probe table in [Agent session context](#agent-session-context)
- Generator workflow source (`packs/artalized/sources/pipeline.generator.workflow.md`)
- Optimizer workflow source (`packs/artalized/sources/pipeline.optimizer.workflow.md`)
- Project rule routing pipeline changes through the generator (`.claude/rules/authoring-pipelines.md`)
