# `agent_router` node

## Purpose

An `agent_router` node is the conditional-branching primitive. It invokes an LLM through its bound
`contract` to decide which of several downstream branches should activate, then emits a branch
key. Only the downstream node(s) wired to the matching branch key activate; the rest of the
DAG below the unmatched branches is skipped.

Unlike [`agent`](agent.md) nodes, an `agent_router` node has no static `output` channel — its output
side is a dynamic set of branch keys, derived entirely from how downstream nodes reference it.

### Naming rule

The `agent_` prefix means the node calls a model. An `agent_router` spends tokens to pick a branch.
A [`script`](script.md) node, a `when:` gate (static configuration, resolved at startup) and a
deterministic edge condition (an upstream node's typed output, resolved at traversal) do not call
a model. Prefer them whenever the decision is computable. The type was called `logic` before
REQ-PIPELINE-132; `type: logic` is refused at startup with an error naming the node and this
replacement, and a run recorded before the rename is reported by the server as `agent_router`.

## Properties

`agent_router` nodes use the general `PipelineNode` fields (`pipeline/artalized_pipeline/models.py`);
there is no dedicated `LogicNodeConfig`. Validated by `engine.py::_validate_node_type_fields`.

| Property | Required | Type | Default | Validation | Honored on |
| --- | --- | --- | --- | --- | --- |
| `contract` | Yes | string | — | Rejected at startup if absent (`'agent_router' node requires 'contract' field`) — resolves the agent contract that decides the branch | both paths |
| `additional_context` | Yes | string | — | Rejected at startup if absent (`'agent_router' node requires 'additional_context'`) — the routing instruction the model uses to pick a branch | both paths |
| `input` | No | map | `{}` | Upstream data the routing decision is based on, wired like any other node | both paths |
| `model` | No | string | none — no `--model` flag is passed, so the AI tool's own default model applies | Optional per-node model hint with no contract or binding fallback, a key of `.artalized/llm_model_mapping.json` (an unknown key is a startup error). Read from the **pipeline node** only — see "Where `model`/`context` are honored" below | both paths |
| `context` / `base_session` / `tools` | No | see [`agent`](agent.md#properties) | `fresh`, full default tool set | Session control shared by every node that invokes an AI tool: continue (`shared`) or copy (`fork`) an earlier session, and bound the built-in tools this invocation may use. Read from the **pipeline node** only — see "Where `model`/`context` are honored" below | both paths |
| `mcp_servers` / `instruction_files` / `context_sources` | No | see [`agent`](agent.md#properties) | the pipeline-level lists | Under `agent_environment: isolated`, the MCP servers, workspace instruction files and named context presets this invocation loads back in (REQ-PIPELINE-085, REQ-PIPELINE-124); a node value replaces the pipeline-level one. A project overlay (`.artalized/overlays/<pack>/<pipeline>.yaml`, REQ-PIPELINE-120) may set these and `tools`, see [the nodes index](README.md#overlaying-agent-context-from-the-project) | both paths |
| `single_shot` | No | boolean | `false` | Declares that the node only picks one branch key from its inputs, so the binding may serve it with one Messages API request instead of a Claude Code session. Refused at startup beside a node-level `tools`, `mcp_servers` or a `context` other than `fresh` | both paths |
| `cache_ttl` | No | `5m` \| `1h` | none — the pipeline-level `cache_ttl` applies, else the engine default (`ARTALIZED_DEFAULT_CACHE_TTL`, built-in `5m`) | Same rule as [`agent`](agent.md#where-cache_ttl-is-honored); any other value is refused at load time | both paths |
| `model_reason` | No | string | none | Why this `shared`/`fork` node deliberately runs on a different model than its base session (REQ-PIPELINE-095). Silences the startup cross-model warning; no runtime effect | both paths |
| `side_effects` | No | `none` \| `workspace` \| `external` | `external` (a missing value resolves to it) | Must be one of the three values; any other value is refused at startup. Selects the environment a replay of this node's recorded execution runs in — see Gotchas | both paths |

`interactive`, `interpolate_inputs` and `retry_budget` are refused on an `agent_router` node at load time
(`interactive` is valid only on `script` and `agent`; `interpolate_inputs` and `retry_budget` only
on `agent`). `outputs:` is refused too: the node's channels are its branch keys. `prompt` is not read on an `agent_router` node; `additional_context` is the routing instruction.

### Single-shot agent_router node (`single_shot`)

With `single_shot: true` the binding chooses the backend, exactly as for an
[`agent`](agent.md#single-shot-nodes-single_shot) node: under `ai_tool: claude` with an
`ARTALIZED_MESSAGES_API_KEY` (or `ANTHROPIC_API_KEY`) in the server environment the node is one
Messages API request, without it a Claude Code session plus a fallback notice, and under the `mock`
binding the scripted mock backend. The node's resolved `input:` values ride in the prompt and the
model is asked for exactly one of the node's branch keys; an answer that names no branch key fails
the node. `served_by` records `messages_api` or `claude_code_fallback` per node run. The
`example-single-shot.yaml` reference pipeline shows one.

### Where `model`/`context` are honored

`agent_router` resolves its `contract:` through the binding exactly like a contract-bound `agent`, and the
runner reads `model` and `context` from the **pipeline node** (`execute_agent_router_node`). Unlike
`agent`, the startup check that refuses a `model`/`context` declared in the bundle's `node.yaml`
(`_validate_bundle_execution_fields`) only runs for `agent` nodes, so on an
`agent_router` node such a bundle declaration is not refused: it is silently ignored. Declare `model` and
`context` on the pipeline node itself. A `prefab:` reference merges the bundle's `node.yaml` into the
raw node before parsing, so a value declared there is honored.

Branch keys are **not declared on the `agent_router` node itself**. They are derived at startup by
`branch_keys_for_agent_router_node`: every downstream node whose `input:` map contains
`${nodes.<agent_router_id>.<key>}`, and every `merge` node whose `converge` list references
`<agent_router_id>.<key>`, contributes `<key>` as a valid branch — in first-seen order. An `agent_router` node
therefore requires at least one downstream consumer; a dangling `agent_router` node with no consumer
declares no branches at all and is rejected.

## Lifecycle

1. The engine resolves the node's `input:` map and invokes the bound contract (an LLM call,
   real or mock) with `additional_context` as the routing instruction.
2. The contract's result selects exactly one branch key.
3. The engine activates only the downstream node(s) wired to that branch key
   (`${nodes.<agent_router_id>.<selected_key>}`); every other branch — and everything transitively
   downstream of it that has no other live path — is skipped.
4. Activation alone does not carry that rule. A branch target that also reads an ordinary
   producer further upstream is a consumer of that producer too, and an ordinary producer
   activates every consumer it has unconditionally — so the engine applies the decision itself,
   at the moment the `agent_router` node completes, and **suppresses every branch target whose agent_router
   producer chose a different key, regardless of what else that target reads and regardless of
   whether anything else had already queued it**. The decision is the one point at which all the
   arms are knowable at once, which is why it is enforced there rather than when an arm happens
   to reach the head of the dispatch queue. A node reading a branch channel therefore **waits
   for the decision** before it dispatches, the same way it waits for any other producer; it
   cannot wait forever, because the decision either activates it or suppresses it.
   A node can be wired to branch channels of **multiple independent `agent_router` nodes** at once — the
   rule then applies per producer, not once across the whole node: the target is suppressed as
   soon as it is untaken with respect to **any one** of them, even if every other wired `agent_router`
   producer chose the channel it reads. Being spared by one producer's decision never overrides
   another producer's decision against it.
5. A suppressed arm is recorded as a `skipped` node run, and so is every node transitively
   downstream of it that is left with no live producer — a multi-arm subtree surfaces in the
   monitor as skipped rather than vanishing from the run. A converge join reading the arm that
   *did* run keeps a live producer and is untouched; a join whose *every* arm was suppressed has
   none, so it is skipped too and the node past it reads it as an empty value.
6. On a `review` node's reject loop-back, an `agent_router` node is one of the producer types the engine
   can re-invoke directly (`_REVIEW_RERUNNABLE_PRODUCER_TYPES`), re-running the routing decision
   with the human's feedback folded into `additional_context`.

## Examples

Minimal isolated example, both branch targets declared (`packs/reference/pipelines/example-agent-router.yaml`):

```yaml
pipeline:
  id: example-agent-router
  pack: artalized/reference
  user_invocable: true
  binding_profile: mock

  nodes:
    begin:
      type: start
      run_lane: main

    analyse:
      type: script
      script: |
        printf '{"processed_output": "analysis complete"}' > "$ARTALIZED_OUTPUT_FILE"
      input:
        upstream_output: "${nodes.begin.output}"
      outputs:
        processed_output:
          type: string

    gate:
      type: agent_router
      contract: example-gate
      additional_context: "Route the upstream output to the 'approved' or 'rejected' branch."
      input:
        processed_output: "${nodes.analyse.processed_output}"

    approved:
      type: script
      script: echo "[example-agent-router] routed to approved branch"
      input:
        routed_output: "${nodes.gate.approved}"

    rejected:
      type: script
      script: echo "[example-agent-router] routed to rejected branch"
      input:
        routed_output: "${nodes.gate.rejected}"
```

Under `binding_profile: mock` the `example-gate` scenario routes to the `approved` branch.

## Gotchas / common misreads

- **`single_shot` is a declaration, not the REQ-PIPELINE-091 inferred set.** It lets the binding
  serve the routing call without a Claude Code session; the inferred set only turns prompt caching
  off for agent nodes.
- **No `branches:` map exists on the node.** Branch keys come entirely from how downstream
  nodes reference the agent_router node's output — `${nodes.<agent_router_id>.<key>}` — not from any field
  declared on the `agent_router` node itself. To add a branch, wire a new downstream consumer to a new
  key; there is nothing to edit on the `agent_router` node.
  Requires a chosen "typed" downstream producer for cross-node
  type-compatibility checks (`REQ-PIPELINE-053`): an `agent_router` node consuming another `agent_router`
  node's dynamic branch-key output skips the static type check (`# agent_router node channels are
  dynamic branch keys — no static check`), but consuming a typed `script`
  `outputs:` channel exercises it — see `example-agent-router.yaml`'s `analyse` node.
- **Both `contract` and `additional_context` are mandatory**, unlike an `agent` node (where
  `prompt` can substitute for `contract`, and `additional_context` is optional). Omitting either
  is a startup Fail Fast, not a runtime surprise.
- **An `agent_router` node requires at least one downstream consumer.** With none, it declares zero
  branch keys and is a dangling node — the engine rejects it rather than letting it silently
  execute and route nowhere.
- **An agent_router-branch output feeding a `merge` node requires `converge:`**, not a plain `input:`
  reference — see [`merge`](merge.md)'s Gotchas section for the full convergence rule.
- **A reference to a node on an untaken arm resolves to an empty string**, not to a failed run.
  A consumer past a branch join deliberately reads every arm so it can take whichever one
  actually ran — the alternative-path shape the `example-alternative-path-nary` reference pipeline
  uses does exactly that, with a `converge` merge joining the arms and the node after it reading a shared output
  from both. Only the arms of a runtime branch decision resolve this way. A node a `when:` gate
  turned off is static configuration, so a reference to *it* stays a Fail Fast resolution error
  (`node '<id>' has no recorded output`), never a silent empty value.
- **Three constructs branch, not two, and they answer different questions.** A `when:` gate is a
  config lookup resolved once at startup — use it when the branch is decided by *how the workspace
  is configured*, not by anything a node produced at runtime. A deterministic edge condition (an
  `input:` value in the `{from, when}` object form, evaluated at edge-traversal time against an
  upstream node's own typed output — see [doc/design.md § Deterministic edge
  conditions](../design.md#deterministic-edge-conditions)) is a mechanical, model-free comparison —
  use it when the branch is decided by *a value a node already produced* and the comparison itself
  needs no interpretation (an exit code, a count, an enum). An `agent_router` node costs a model call and
  exists for the judgment a comparison cannot make — reach for one only when picking the branch
  requires interpreting unstructured content, not when a `nodes.<id>.<key> <op> <literal>`
  expression already says everything the decision needs. Modeling a mechanical comparison as an
  `agent_router` node turns a deterministic decision into a non-deterministic one and pays for a model
  call the pipeline never needed.
- **On a `review` node's reject loop-back, an `agent_router` producer is re-invoked whole** — the entire
  routing decision re-runs with feedback appended to `additional_context`, potentially selecting
  a different branch than the first pass. See [`review`](review.md).
- **`side_effects` selects what a replay of this node may touch, and a missing value means `external`.**
  `none` replays in place. `workspace` replays in a throwaway worktree at the recorded
  execution-root commit with the recorded uncommitted diff applied. `external` never replays live:
  it uses only recorded responses or, for an agent node in a pipeline with a `mock` binding
  profile, that profile; otherwise the replay is refused. An `agent_router` node bound to an AI tool replays N times per side and compares the branch distributions; an `agent_router` node with a non-AI binding replays once per side and compares the output diff.

  ```yaml
  nodes:
    summarise:
      type: agent_router
      side_effects: workspace   # replays in a throwaway worktree, never the live checkout
  ```
