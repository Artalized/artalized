# `merge` node

## Purpose

A `merge` node joins multiple execution paths back into one. It has two distinct forms, selected
by which fields are declared — there is no `mode:` field; the form is inferred structurally:

- **Single-input form** (`input:` referencing a [`fan-out`](fan-out.md) node): a
  synchronization barrier that waits for every spawned branch to reach a terminal state before
  continuing. This is the only way a fan-out's branches rejoin the main DAG.
- **Multi-input form** (`converge:` list, 2+ entries): a convergence join for
  [`agent_router`](agent_router.md)-branch splits, where exactly one branch executes. Fires on the first
  arriving input rather than waiting for all listed upstreams.

A `merge` node only exists in conjunction with an upstream fan-out or agent_router split — there is no
"merge in isolation."

## Properties

Declared via `pipeline/artalized_pipeline/models.py::InputRef` (the `converge` list entry type);
validated by `engine.py::_validate_merge_upstream`.

| Property | Required | Type | Default | Validation | Honored on |
| --- | --- | --- | --- | --- | --- |
| `input` | Single-input form only | map | — | Must resolve to an upstream `fan-out` node — directly, or transitively via the region's interior nodes. Rejected if the merge has no fan-out ancestor at all. Declared together with `converge`, it is not refused: validation follows the `converge` form and `input` is only reference-checked | both paths |
| `converge` | Multi-input form only | list of `<node>.<channel>` strings | — | At least 2 entries; each must reference a real upstream node's real output channel; at least one entry's upstream must be an `agent_router` node, a node declaring an `outputs:` routing block, or a node whose own direct input comes from one of those (one hop, not a transitive trace); a named literal entry is rejected. A list of fewer than 2 entries is refused at parse time | both paths |

A `merge` node declaring neither `input:` nor `converge:` is rejected at startup.

## Lifecycle

**Single-input form (synchronization barrier):**

1. The merge does not start until every branch spawned by the upstream fan-out has reached a
   terminal state.
2. It produces no aggregated output of its own — aggregation, if any, is declared on the
   fan-out's `outputs:` block (see [`fan-out`](fan-out.md)), not on the merge.
3. Execution continues downstream of the merge once the barrier clears.

**Multi-input form (convergence join):**

1. Because only one of the branches feeding an agent_router split actually executes, the merge fires on
   whichever converge entry's upstream first produces output — it does not wait for the others
   (they will never fire, since the agent_router node routed to exactly one branch).
2. Execution continues downstream with that single arriving value.

## Examples

Single-input form — synchronization barrier after a static fan-out
(`packs/reference/pipelines/example-merge.yaml`):

```yaml
pipeline:
  id: example-merge
  pack: artalized/reference
  user_invocable: true

  nodes:
    begin:
      type: start
      run_lane: main

    regions:
      type: fan-out
      items:
        - one
        - two
      input:
        upstream_output: "${nodes.begin.output}"

    sync:
      type: merge
      input:
        upstream_output: "${nodes.regions.output}"
```

Multi-input form — agent_router-branch convergence, two independent gates
(the git-ops pack's `pipelines/rebase.yaml`, released from Artalized/git-ops):

```yaml
route_rebase_result:
  type: agent_router
  contract: route-rebase-result
  additional_context: "... output exactly 'clean' or 'conflicts' ..."
  input:
    rebase_attempt_context: "${nodes.attempt_rebase.output}"

agent_rebase:
  type: agent
  contract: rebase
  context: fresh
  input:
    conflict_context: "${nodes.route_rebase_result.conflicts}"

merge_rebase_paths:
  type: merge
  converge:
    - route_rebase_result.clean
    - agent_rebase.output
```

Only one of `route_rebase_result`'s `clean` branch or `agent_rebase` (fed by the `conflicts`
branch) actually runs per invocation; `merge_rebase_paths` continues with whichever one fired.

## Gotchas / common misreads

- **There is no "merge in isolation."** A `merge` node with neither a fan-out ancestor nor a
  `converge:` list is meaningless and rejected at startup — it always exists to close a specific
  upstream split.
- **The single-input and multi-input forms have opposite waiting semantics.** The single-input
  form waits for *all* branches (a true barrier); the multi-input `converge:` form fires on the
  *first* arrival, because exactly one agent_router branch is expected to produce output. Using
  `converge:` where a barrier is intended silently proceeds on the first live path rather than
  waiting for siblings that were never going to fire.
- **A single-input merge may sit downstream of a fan-out region's interior nodes, not only
  directly on the fan-out node.** Any merge transitively downstream of a fan-out (through
  interior nodes) satisfies the "must be downstream of a fan-out" check — it need not wire
  `input:` to the fan-out's own output channel directly.
- **`converge:` requires at least 2 entries and at least one agent_router-branch upstream.** A
  `converge:` list of one entry, or one whose every upstream is a plain non-branching node, is
  rejected — that is a plain `input:` reference dressed up as convergence, not real convergence.
- **A `converge:` entry's upstream must declare the referenced output channel.** For an `agent_router`
  upstream, any branch key is accepted (branch keys are dynamic — see [`agent_router`](agent_router.md)); for a
  node with a typed `outputs:` routing block, the channel must be one of its declared names; for
  any other node type, only the implicit `output` channel is available.
- **Aggregated output lives on the fan-out, not the merge.** A single-input merge produces no
  output of its own beyond signaling the barrier cleared — read collected per-branch values via
  the fan-out's `outputs:` aggregation block instead (see [`fan-out`](fan-out.md)).
- **`side_effects` is refused at pipeline startup on a `merge` node**, because a structural node cannot be replayed on its own; declare it on the executable node instead.
