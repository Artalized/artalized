# `pipeline` node

## Purpose

A `pipeline` node invokes another pipeline by reference as a nested sub-run. The target
pipeline executes under the same top-level `run_id` — it is part of the same run, not a separate
one — and its terminal state surfaces as this node's output. This is the nested-pipeline
composition primitive.

The reference takes one of two forms:

- **Bare** (`sub-validate`) — resolved from `.artalized/pipelines/`, then
  `.artalized/extended/pipelines/`, then each installed pack's own `pipelines/`. First match wins,
  and inside each pack the authored, fetched and platform layers are searched in that order. The
  two workspace-owned namespaces come first, so a workspace's own pipeline always shadows a
  same-named pack pipeline.
- **Pack-qualified** (`acme:acme-verify`) — resolved under that pack's own
  `pipelines/` only, through the same authored, then fetched, then platform layers. It never falls
  back to a bare search.

Both forms name a **YAML file stem**, not a pipeline's declared `id:`. `packs/noop/pipelines/test.yaml`
declares `id: noop-test`, so `noop:test` resolves and `noop:noop-test` does not.

## Properties

Declared via `pipeline/artalized_pipeline/models.py::PipelineNodeConfig`.

| Property | Required | Type | Default | Validation | Honored on |
| --- | --- | --- | --- | --- | --- |
| `pipeline` | Yes | string | — | Reference to the target pipeline: a bare file stem, or the pack-qualified `<pack>:<id>` form. Registration fails if it cannot be resolved, naming the reference and every layer searched | both paths |
| `inputs` | No | map | `{}` | Must be a mapping. A list value is refused; a mapping value must be exactly `{default: <scalar>}`. Call-site parameter bindings for the subpipeline. Each value is a `${...}` expression resolved in the **parent's** scope, or a scalar literal | both paths |
| `inputs.<name>.default` | No (longhand form) | scalar | — | The optional `{default: <scalar>}` form: the call site binds no parent value, and the engine seeds this declared default into the subpipeline's `${pipeline.<name>}` scope | both paths |
| `working_directory` | No | string (a path or `${...}` expression) | none (the callee runs in the caller's execution root) | Same rules as on [`agent`](agent.md): resolved when the node starts, refused outside the workspace. The callee's agents start in that directory, so a nested pipeline's agents work in the caller's checkout. A linked worktree there resolves its config root to the workspace's, so generated packs, fetched packs, schemas and scripts are still read from the workspace's root: see [Config root](../configuration.md#config-root-config_root) | both paths |
| `capture_ending` | No | list of strings | none (a callee's ending ends the caller's run) | A non-empty list of `ends_run` end statuses: `completed`, `halted` or `failed`; a string instead of a list is refused when the pipeline loads. Refused at startup, naming the node, when it is empty, names another status, sits on a node of a type other than `pipeline`, sits on a `pipeline` node inside a fan-out region, or the callee declares an output named `ended`, `end_status` or `end_message`. When the callee ends the run through `ends_run` (its own node, a gate's `non_interactive.ends_run`, or an ending of a deeper callee this one did not capture) with a listed status, the ending is taken out of the run: this node completes, the run's ending is not set by the callee, and the caller continues. An ending with another status, an ending declared by a node of the caller itself, and a node failure inside the callee behave as without the property | both paths |
| `base_session` | No | string | — | Names an upstream ancestor node in **this** pipeline whose AI-tool session is handed down to the subpipeline. The named node must be a valid session base (see [`agent`](agent.md)'s Gotchas). `predecessor` is also accepted. Paired one-to-one with a `type: session` input the callee declares — see Lifecycle step 5 | both paths |

The shared properties in [README](README.md#properties-shared-by-every-node-type) apply unchanged;
`pipeline` runs no AI tool itself, so `model` is accepted and ignored here.

Registration rejects a call site that omits a parameter the subpipeline declares with no
default. Startup refuses a run whose resolved `binding_profile` a called pipeline does not
provide: the message names the called pipeline, the profile and the profiles it offers (for
example `subpipeline 'sub-check' does not provide binding profile 'default'; it offers: mock`).
A called pipeline that ships no binding profile at all keeps resolving its contracts implicitly
through its pack, whatever the profile — see
[doc/design.md § Binding profiles across the boundary](../design.md#binding-profiles-across-the-boundary).

## Lifecycle

1. The engine resolves `inputs:` (and any `defaults:`) against the parent's scope and seeds them
   into the subpipeline's own `${pipeline.*}` namespace — the subpipeline cannot reach the
   parent's `${pipeline.*}` or `${nodes.*}` on its own; every value crosses the boundary only
   through this explicit binding. A handed-down session (step 5 below) is the one deliberate,
   narrowly-typed exception to this closed boundary — everything else about the boundary
   statement above still holds.
2. The subpipeline runs to completion inside the same run tree, under a variable-scope namespace
   qualified by this node's storage key (`<run_id>/<invocation_key>`, composing once per nesting
   level — see
   [doc/design.md § Sub-run variable namespaces](../design.md#sub-run-variable-namespaces)).
3. If the subpipeline declares a top-level `outputs:` block (`SubpipelineOutput` entries), those
   named values are returned to the parent and read back as `${nodes.<invocation_id>.<name>}`.
   Reading any other key on this node is rejected at registration. A subpipeline declaring no
   `outputs:` returns nothing (fire-and-forget composition is valid).
   A node that declares `capture_ending` gains three more readable outputs, written on every
   execution: `ended` (`boolean`, whether the callee ended the run with a captured status),
   `end_status` and `end_message` (`string`s, the ending's status and its resolved message; both
   empty when `ended` is false). They join the node's output schema, so `retry.when`, a `when:`
   gate and an `input:` reference read them like a declared callee output. A callee output the
   callee did not produce before it ended reads empty and does not fail the node. The captured
   ending is also recorded on this node's own node-run (`output_detail` of `kind` `pipeline`, key
   `captured_ending` holding `end_status` and `end_message`, `null` when the callee completed), so
   a reader tells a captured ending from a completed callee in `artalized runs status` and the run
   monitor.
4. A run has one binding profile, resolved once when it is triggered: the explicit
   `binding_profile` option, else the top-level pipeline's declared `binding_profile`, else
   `default`. That profile applies to every `pipeline` node at any depth, to the nested watchdog
   repair pipeline and to the integration run the server starts for a proven repair. A callee's
   own declared `binding_profile` never applies; it counts only when that pipeline is the
   top-level pipeline of a run. A callee that ships binding profiles but not the resolved one
   is refused at startup, before the first node runs, instead of silently running on its own
   declared profile.
5. When this node carries `base_session: <node-id>`, the caller's registration resolves the
   named ancestor's session id and validates it is paired with exactly one `type: session,
   source: caller` input the callee declares (see the Example below and
   [`agent`](agent.md#gotchas--common-misreads)). The resolved session id is threaded into the
   sub-run at start; the callee's own node consumes it via `base_session: inputs.<name>`, which
   resumes that AI-tool session exactly as `base_session` naming a node id would within a single
   pipeline. Handing down a session crosses one nesting boundary only — a callee that itself
   declares a `session` input may not contain a `pipeline` node carrying `base_session` — and the
   pairing is exact: a caller `base_session` with no matching callee input, or a callee `session`
   input with no caller `base_session`, is refused at the caller's startup, naming both the node
   and the callee input.

## Examples

Minimal isolated example — call site only, no return value read
(`packs/reference/pipelines/example-pipeline-nested.yaml`):

```yaml
pipeline:
  id: example-pipeline-nested
  pack: artalized/reference
  user_invocable: true

  nodes:
    begin:
      type: start
      run_lane: main

    sub:
      type: pipeline
      pipeline: sub-validate
      input:
        upstream_output: "${nodes.begin.output}"
      inputs:
        analysis: "reference nested invocation"
        environment: "demo"
        strictness: "normal"
```

Full I/O boundary — parent-scope expression, parent variable, optional-parameter default, and
reading a declared return value (`packs/reference/pipelines/example-subpipeline-io.yaml`):

```yaml
pipeline:
  id: example-subpipeline-io
  pack: artalized/reference
  user_invocable: true
  variables:
    region: "eu-west"

  nodes:
    begin:
      type: start
      run_lane: main

    seed:
      type: script
      script: echo "quarterly release notes"
      input:
        upstream_output: "${nodes.begin.output}"

    call:
      type: pipeline
      pipeline: sub-validate
      input:
        upstream_output: "${nodes.seed.output}"
      inputs:
        analysis: "${nodes.seed.output}"          # upstream output, parent scope
        environment: "${pipeline.region}"          # parent variable, passed explicitly
        strictness:
          default: "normal"                        # optional parameter default

    report:
      type: script
      script: 'echo "[example-subpipeline-io] returned: $(cat)"'
      input:
        upstream_output: "${nodes.call.verdict}"    # the subpipeline's declared output
```

The target pipeline declares the matching surface, e.g. (`demo/pipelines/sub-validate.yaml`):

```yaml
pipeline:
  id: sub-validate
  pack: artalized/demo
  user_invocable: false
  variables:
    analyser: "validate.py"
  inputs: {}
  # ... nodes ...
  outputs:
    verdict:
      type: string
      value: "${nodes.check.output}"
```

Pack-qualified reference — naming the pack that owns the target
(the `lifecycle.yaml` of an `acme-ops` pack, which lives in its own repository
and is referenced from `.artalized/dependencies.json` by checkout path; it calls the generated
`acme` pack by address, never the other way round):

```yaml
pipeline:
  id: lifecycle
  pack: artalized/acme-ops
  user_invocable: true

  nodes:
    # ... begin ...

    call_breakdown:
      type: pipeline
      pipeline: acme:acme-breakdown   # another pack's generated pipeline
      input:
        upstream_output: "${nodes.begin.output}"
      inputs:
        identifiers: "${pipeline.identifiers}"
        non_interactive: "${pipeline.non_interactive}"

    call_review:
      type: pipeline
      pipeline: acme:acme-review      # the pack is named explicitly
      input:
        upstream_output: "${nodes.provision_review_worktree.output}"
      inputs:
        tag: "${nodes.call_breakdown.tag}"
        worktree_path: "${nodes.provision_review_worktree.worktree_path}"

    call_test:
      type: pipeline
      pipeline: acme:acme-verify      # returns the promoted and reason outputs bound below
      input:
        upstream_output: "${nodes.call_review.output}"
      inputs:
        tag: "${nodes.call_breakdown.tag}"
      result: true
```

A generated pipeline calls a generated callee the same way. `acme-breakdown-create` calls
`acme-breakdown-refine` (its technical-refinement role) as the `refine_call` unit, hands it the values the
call unit names, and the units after it read the callee's declared outputs:

```yaml
    refine_call:
      type: pipeline
      pipeline: acme:acme-breakdown-refine   # a generated callee in the same pack
      inputs:
        requirement_file: ${nodes.resolve.REQUIREMENT_FILE}
        tag: ${nodes.provision_local.TAG}
        working_root: ${nodes.provision_local.WORKTREE_DIR}
      input:
        after_clarify: ${nodes.clarify.output}
        upstream_output: ${nodes.archive_context.output}
      working_directory: ${nodes.provision_local.WORKTREE_DIR}
    # later units read ${nodes.refine_call.<output>}
```

Two packs may ship a pipeline of the same name (a workspace's own `acme-breakdown` beside the
`acme` pack's, say), so each call site names the pack it means rather than depending on which
pack a bare name happens to reach first.

The construct on its own, with nothing else in the pipeline
(`packs/reference/pipelines/example-pipeline-nested-cross-pack.yaml`):

```yaml
pipeline:
  id: example-pipeline-nested-cross-pack
  pack: artalized/reference
  user_invocable: true

  nodes:
    begin:
      type: start
      run_lane: main

    sub:
      type: pipeline
      pipeline: noop:test        # a second pack's pipeline, addressed by pack
      input:
        upstream_output: "${nodes.begin.output}"
```

Note `noop:test`, not `noop:noop-test`: the target file is
`packs/noop/pipelines/test.yaml`, and the reference names the file stem while `noop-test` is the
`id:` declared inside it.

Handing a session down across the boundary — the caller names an upstream ancestor node via
`base_session`, and the callee declares receiving it as a `type: session` input
(`packs/reference/pipelines/example-pipeline-base-session.yaml` and
`demo/pipelines/example-pipeline-base-session-callee.yaml`):

```yaml
# Caller
pipeline:
  id: example-pipeline-base-session
  pack: artalized/reference
  nodes:
    base:
      type: agent
      contract: example-analyse
      input:
        text: "${nodes.begin.output}"

    sub:
      type: pipeline
      pipeline: example-pipeline-base-session-callee
      base_session: base                          # names the ancestor above
      input:
        upstream_output: "${nodes.base.output}"
```

```yaml
# Callee
pipeline:
  id: example-pipeline-base-session-callee
  pack: artalized/demo
  user_invocable: false
  inputs:
    caller_session:
      type: session                                 # distinct kind — never externally triggered
      source: caller                                # only a caller's base_session may supply it
  nodes:
    step:
      type: agent
      contract: analyse
      context: shared
      base_session: inputs.caller_session            # resumes the handed-down session
      input:
        text: "callee turn, resuming the caller's handed-down session"
```

Capturing the callee's declared ending instead of ending the caller's run
(`packs/reference/pipelines/example-pipeline-capture-ending.yaml`; its callee
`example-pipeline-capture-ending-callee` ends the run `halted`):

```yaml
    call:
      type: pipeline
      pipeline: reference:example-pipeline-capture-ending-callee
      input:
        upstream_output: "${nodes.begin.output}"
      capture_ending: [halted]          # the callee's halted ending becomes this node's outputs

    report:
      type: script
      script: 'echo "[example-pipeline-capture-ending] ended=$(cat)"'
      input:
        ended: "${nodes.call.ended}"
        end_status: "${nodes.call.end_status}"
        end_message: "${nodes.call.end_message}"
        verdict: "${nodes.call.verdict}"      # a callee output it never produced reads empty
```

A hand-off to another pipeline whose verdict the caller reads. The run condition of such a call,
when it has one, is an edge condition on an upstream output:

```yaml
release_gate:
  type: pipeline
  pipeline: my-pack:release-gate
  input:
    upstream_output: ${nodes.sign_off.output}
  inputs:
    repository: ${nodes.prepare.REPOSITORY}
    change_number: ${nodes.prepare.CHANGE_NUMBER}
    needs_sign_off: ${nodes.sign_off.NEEDS_SIGN_OFF}
    unattended: ${pipeline.unattended}
  working_directory: ${pipeline.worktree_path}
```

A `{from, when}` edge on a `pipeline` node is validated at pipeline startup against the producer's declared output
schema: an unknown output or a literal whose type does not match the output is refused before the run starts.

## Gotchas / common misreads

- **The subpipeline boundary is closed in both directions.** The subpipeline sees only what the
  call site's `inputs:`/`defaults:` bind — never the parent's `${pipeline.*}` or `${nodes.*}`
  directly. Symmetrically, the parent may read back only the keys the subpipeline's `outputs:`
  block declares; any other key on the `pipeline` node is rejected at registration.
- **The boundary does not isolate the run itself.** Subpipeline node runs belong to the parent's
  run — their live output streams to the same run-monitor subscribers, and the run's one
  `binding_profile` applies to the child; the child's own declared profile never does. Only the variable namespace and I/O surface are boundaried;
  see [doc/design.md § Sub-run variable namespaces](../design.md#sub-run-variable-namespaces) for
  the full membership-discriminator rule (`variable_scope` on `node_runs`).
- **A callee's declared `binding_profile` is ignored.** A callee that declares `mock` runs its
  agents on its default binding when the run resolved `default`, and the run is refused at
  startup if the callee ships profiles but not `default`. To run a tree on mock, launch the run
  with `--binding-profile mock` (or let the top-level pipeline declare it).
- **A missing required parameter is a startup error, never a mid-run failure** — the parent's
  own registration resolves and validates the target pipeline's declared parameter surface
  before the run starts, matching Fail Fast at Startup.
- **`user_invocable: false` on the target does not gate this node.** It only hides the target
  from UI launchers as a top-level trigger; a `pipeline` node invokes it regardless of the flag.
- **A bare reference keeps working unchanged.** The two workspace-owned namespaces are searched
  before any pack, so every pipeline that referenced a target in `.artalized/pipelines/` or
  `.artalized/extended/pipelines/` resolves exactly as it did before pack layers were searched at
  all. Adding a pack cannot shadow a workspace-owned pipeline.
- **A bare reference to a colliding id resolves by search order, not by intent.** When two
  installed packs ship a pipeline under one file stem, a bare reference reaches whichever pack
  comes first in pack-name order. That is deterministic but almost never what the author meant —
  use `<pack>:<id>` whenever the target could be ambiguous. Generated pipelines always emit the
  pack-qualified form for this reason.
- **A pack-qualified reference never falls back.** `ghost-pack:sub` and `acme:missing` are both
  errors, not invitations to find some other pack's `sub`. Silently resolving elsewhere is exactly
  the ambiguity the explicit form exists to remove, so the two failure shapes are reported
  distinctly: the pack occupies no layer at all, versus the pack exists but ships no such pipeline.
- **A `pipeline` node may run inside a fan-out region's interior** — it executes once per branch
  like any other interior node type — but carries no fan-out-specific fields of its own; see
  [`fan-out`](fan-out.md) for the interior node-type list and per-branch scoping rules.
- **A `pipeline` node may carry a `retry:` block** the same as any other node type with a
  resolvable output schema — a delivery `lifecycle.yaml`'s
  `call_review` node re-enters at an ancestor `pipeline` node on a nonzero `findings_open` count,
  re-running the whole nested review sub-run on retry. See
  [doc/design.md § Bounded retry](../design.md#bounded-retry) for the full mechanism; nothing
  about the boundary or I/O rules above changes across a retry attempt.

- **A captured ending is a result, not a failure.** `capture_ending` takes a declared ending out of
  the run so the caller can read it (`ended`, `end_status`, `end_message`) with a deterministic gate,
  run the callee again through a `retry:` block (each execution records its own captured ending on its
  own node-run), or end the run on an outcome of its own. A `failed` ending that is captured is still a
  declared ending, not a node failure; a node failure inside the callee declares no ending and always
  fails this node. The property is not honored on a node that fans out, because a branch is one of
  many runs of the same node.

- **A handed-down session crosses exactly one nesting boundary.** A callee pipeline that itself
  declares a `type: session` input may not contain a `pipeline` node carrying its own
  `base_session` — that would be a second hop and is refused at startup, naming the offending
  node and the pipeline's own `session` input(s).
- **The caller/callee pairing is exact, not best-effort.** A `pipeline` node's `base_session` with
  no matching `type: session` input on the callee is refused, as is a callee `session` input with
  no `base_session` on the calling node — the input has no default and no other source. Both
  refusals name the caller node id and the callee input name.
- **The concurrency refusal that applies within one pipeline also applies across this
  boundary.** Two nodes that can execute concurrently (neither an ancestor of the other) may not
  name the same session as a base; a `pipeline` node carrying `base_session` participates in that
  same pairwise ancestor check as any other node — see [`agent`](agent.md)'s Gotchas for the
  single-pipeline statement of the rule.
- **A resumed session's context cache is model-scoped.** Handing a session down lets the callee
  resume a warm prefix instead of rebuilding one, but that benefit only exists when the callee's
  node runs the same model tier as the base session did — a callee node on a different tier gains
  nothing from the hand-down beyond the conversational history itself.
- **`side_effects` is refused at pipeline startup on a `pipeline` node**, because a structural node cannot be replayed on its own; declare it on the executable node instead.
