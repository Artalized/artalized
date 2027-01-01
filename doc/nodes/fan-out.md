# `fan-out` node

## Purpose

A `fan-out` node splits execution into N branches over a list of items — either declared
inline (static fan-out) or resolved at runtime from an upstream node's output (dynamic
fan-out). The `concurrency` property chooses how the branches run: `parallel` (the default)
or `sequential`, one branch at a time in item order. Parallel branches run concurrently, at
most `max_parallel` at a time. The fan-out node itself runs no user
code: it is the structural splitter. Each branch runs an isolated interior subgraph, closed
by a downstream [`merge`](merge.md) that acts as a synchronization barrier (or none, for a
fire-and-forget fan-out).

## Properties

Declared via `pipeline/artalized_pipeline/models.py::FanOutConfig`,
`AggregatedOutputRef`, and `FanOutRegion` (the latter computed at startup, not authored).

| Property | Required | Type | Default | Validation | Honored on |
| --- | --- | --- | --- | --- | --- |
| `items` | Static fan-out only | list of strings | `[]` | Must be a YAML list of scalars (a mapping or list element is refused) and non-empty; declaring it together with `dynamic: true` is refused; length must not exceed the platform-wide arity cap (`ARTALIZED_MAX_FAN_OUT_ARITY`); non-string YAML scalars are coerced to their string form | both paths |
| `dynamic` | No | boolean | `false` | Must be a boolean. `true` selects dynamic fan-out; requires an `input:` reference to the upstream node whose output is parsed as a newline-delimited item list at runtime | both paths |
| `policy` | No | string | `"fail_fast"` | One of `fail_fast` (abort as soon as any branch fails) or `partial_success` (every branch runs to a terminal state; failed branches pass to the downstream merge as error records) — `VALID_FAN_OUT_POLICIES` | both paths |
| `concurrency` | No | string | `"parallel"` | One of `parallel` or `sequential` — `VALID_FAN_OUT_CONCURRENCY`; any other value (or a non-string) is refused at pipeline startup, naming the node. `sequential` starts a branch only once the previous branch is terminal, in item order; `parallel` starts branches concurrently, up to `max_parallel` at once, with no ordering promise. Accepted on `fan-out` nodes only | both paths |
| `max_parallel` | No | positive integer | `ARTALIZED_MAX_FAN_OUT_PARALLEL` (4) | A positive integer (booleans, zero and negatives refused). Bounds how many branches of this fan-out run at once under `concurrency: parallel`; a larger item list runs in waves as branches finish. Refused at startup, naming the node, on a `concurrency: sequential` fan-out and on any node that is not a `fan-out` | both paths |
| `outputs` | No | map of `{name: "${nodes.<inner>.<key>}[]"}` | `{}` | Aggregation block: collects one inner-node output across all branches into an ordered list, written to `nodes.<fanout>.output.<name>` | both paths |
| `as` | No | string | — | Non-empty string; the reserved names `pipeline`, `nodes` and `item` are refused. Named iteration scope alias (`${<name>.*}`) so a nested fan-out's `${item.*}` (always the innermost iteration) can be disambiguated from an outer one | both paths |
| `stub_arity` | Dynamic fan-out only | positive integer | — | Declared branch count consulted only by a stubbed run's path enumerator/coverage generator (see [`doc/stub-run.md`](../stub-run.md)); has no effect on a real run, where N is still resolved from the upstream node's output at runtime. Positive integer (booleans refused). Rejected on a static fan-out (its arity is already `len(items)`) | both paths |

The shared properties in [README](README.md#properties-shared-by-every-node-type) apply unchanged;
`fan-out` runs no AI tool, so `model` is accepted and ignored here.

### Interior region membership

A fan-out region's interior — the nodes strictly between the fan-out and its closing merge —
may only contain: `script`, `pipeline`, `agent`, a nested `fan-out`, or
`merge`. `agent_router`, `watch`, and `start` are rejected inside a fan-out region.

## Lifecycle

**Static fan-out:** the branch count and per-branch item values are known at startup from
`items:`; the arity cap is checked at registration.

**Dynamic fan-out:** the fan-out node reads its upstream node's output at runtime, parses it as a
newline-delimited list of strings, and spawns one branch per non-empty line; the arity cap is
enforced at runtime once the list resolves, not at startup. Empty or whitespace-only upstream
output (or an empty JSON list) is **zero branches** (REQ-PIPELINE-126): no branch row exists, the
aggregated output is an empty list, and the merge and every node after it run. Isolated in
`packs/reference/pipelines/example-fan-out-empty.yaml`.

For both modes:

1. The fan-out node records one node-executions row per item, carrying the item value as the
   per-branch `${item.*}` scope (or the `${<as>.*}` alias when `as:` is declared).
2. Every interior node executes once per branch, scoped to that branch's iteration value —
   variable writes are qualified by branch index so two branches never collide.
3. `policy` governs branch-failure behavior: `fail_fast` aborts the whole fan-out on the first
   branch failure; `partial_success` lets every branch reach a terminal state and hands failed
   branches to the merge as error records. See "Concurrent dispatch" below for how each policy
   behaves while branches run at the same time.
4. If `outputs:` (aggregation) is declared, each named entry collects its referenced inner-node
   output across every branch into an ordered list once all branches complete, exposed as
   `${nodes.<fanout>.<name>}` to nodes outside the region. A direct reference to an interior node
   from outside the fan-out is rejected at registration — only the parent-side aggregated
   reference is visible.
5. The region closes at its single-input `merge` (the synchronization barrier), if one exists.

### Retry inside a branch

An interior node may carry a `retry:` block ([Bounded retry](../design.md#bounded-retry)). It repeats
steps of its own branch only, under both `concurrency` values:

- Each branch has its own attempt count. A branch that uses up its attempts continues along its
  normal path and leaves the other branches unchanged.
- Steps after the deciding node, the merge and the aggregated `outputs:` get the last attempt of each
  branch, one entry per branch. An edge condition is evaluated again in every attempt.
- Each attempt is a `node_runs` row of its own, with the branch in `item_key` and the number in
  `attempt`; the `short_id` stays the plain node id.

Isolated in `packs/reference/pipelines/example-fan-out-branch-retry.yaml`.

### `concurrency: sequential`

Under `concurrency: sequential` the branches run one at a time, in item order, for static and
dynamic fan-outs alike:

- A branch starts only once the previous branch is terminal (`complete` or `failed`). Aggregated
  outputs keep item order, as they do under `parallel`.
- A branch is terminal only after its retries have ended, so the next branch waits for them.
- `policy: fail_fast`: the first failed branch stops the fan-out, and every later branch is
  recorded `not_started`; none of its interior nodes runs.
- `policy: partial_success`: a failed branch is recorded `failed` and the next branch still
  starts; the failure reaches the merge as an error record.
- `runs.get` reports a `fan_out_branches` list with one entry per branch and its status:
  `pending` (not yet started), `running`, `complete`, `failed`, `not_started` (skipped by a
  `fail_fast` stop) or `cancelled`. A branch that has not started yet therefore shows as
  `pending` while the run is live.
- Cancelling a run stops the branch in progress (it reads `cancelled`) and starts no other
  branch.
- Continuing a run that failed inside a sequential fan-out reuses the completed branches and
  resumes at the failed branch, rather than rerunning the whole fan-out. This applies only
  where the Gotchas below say it does. The failed branch starts again at its first step and keeps
  the retry attempts it already used; after a run that ended `incomplete` its count starts over.

### Concurrent dispatch (`concurrency: parallel`)

Under `concurrency: parallel` the branches run at the same time, at most `max_parallel` of
them at once (default `ARTALIZED_MAX_FAN_OUT_PARALLEL`, 4); as a branch becomes terminal the
next unstarted branch, in item order, takes its slot. Aggregated outputs keep item order
whatever order the branches finish in. Isolated in
`packs/reference/pipelines/example-fan-out-parallel.yaml`.

- `policy: fail_fast`: when a branch fails, the branches still running are cancelled and their
  processes terminated, every unstarted branch is recorded `not_started`, and the fan-out fails
  with the reason of the first failure.
- `policy: partial_success`: a failed branch is recorded `failed` and every other branch still
  runs to a terminal state; the failure reaches the merge as an error record.
- `runs.get` reports each branch in `fan_out_branches` with one of six statuses: `pending`,
  `running`, `complete`, `failed`, `not_started` or `cancelled`. While a parallel fan-out is live
  several branches read `running` together.
- Cancelling the run cancels every running branch, including one waiting on a human turn, and
  starts no other branch.
- A branch whose called pipeline ends the run through `ends_run` stops only that branch: every
  sibling still runs all its nodes. The run takes the ending once every branch has returned; when
  several branches end, the first in item order gives the status and message.

## Examples

Parallel fan-out bounded by `max_parallel`
(`packs/reference/pipelines/example-fan-out-parallel.yaml`, interior and report abbreviated):

```yaml
    steps:
      type: fan-out
      items:
        - left
        - right
      concurrency: parallel
      max_parallel: 2
      policy: fail_fast
      outputs:
        spans: "${nodes.step.output}[]"
```

Minimal static fan-out + merge (`packs/reference/pipelines/example-fan-out-static.yaml`):

```yaml
pipeline:
  id: example-fan-out-static
  pack: artalized/reference
  user_invocable: true

  nodes:
    begin:
      type: start
      run_lane: main

    regions:
      type: fan-out
      items:
        - alpha
        - beta
      policy: fail_fast
      input:
        upstream_output: "${nodes.begin.output}"

    sync:
      type: merge
      input:
        upstream_output: "${nodes.regions.output}"
```

Dynamic fan-out — branch count resolved at runtime
(`packs/reference/pipelines/example-fan-out-dynamic.yaml`):

```yaml
pipeline:
  id: example-fan-out-dynamic
  pack: artalized/reference
  user_invocable: true

  nodes:
    begin:
      type: start
      run_lane: main

    producer:
      type: script
      script: printf "alpha\nbeta\n"
      input:
        upstream_output: "${nodes.begin.output}"

    regions:
      type: fan-out
      dynamic: true
      policy: fail_fast
      input:
        upstream_output: "${nodes.producer.output}"

    sync:
      type: merge
      input:
        upstream_output: "${nodes.regions.output}"
```

Sequential fan-out — one branch at a time, in item order
(`packs/reference/pipelines/example-fan-out-sequential.yaml`):

```yaml
pipeline:
  id: example-fan-out-sequential
  pack: artalized/reference
  user_invocable: true

  nodes:
    begin:
      type: start
      run_lane: main

    regions:
      type: fan-out
      items:
        - alpha
        - beta
        - gamma
      concurrency: sequential
      policy: fail_fast
      input:
        upstream_output: "${nodes.begin.output}"

    work:
      type: script
      script: echo "processing ${item.value}"
      input:
        upstream_output: "${nodes.regions.output}"

    sync:
      type: merge
      input:
        upstream_output: "${nodes.work.output}"
```

Explicit aggregation and a named iteration scope
(`packs/reference/pipelines/example-fan-out-aggregation.yaml`):

```yaml
pipeline:
  id: example-fan-out-aggregation
  pack: artalized/reference
  user_invocable: true

  nodes:
    begin:
      type: start
      run_lane: main

    regions:
      type: fan-out
      items:
        - alpha
        - beta
      as: iteration
      outputs:
        labels: "${nodes.label.output}[]"
      input:
        upstream_output: "${nodes.begin.output}"

    label:
      type: script
      script: |
        python3 -c 'import sys, json; d = json.load(sys.stdin); print("labelled:" + d.get("branch", "?"))'
      input:
        upstream_output: "${nodes.regions.output}"
        branch: "${iteration.value}"

    sync:
      type: merge
      input:
        upstream_output: "${nodes.label.output}"

    emit:
      type: script
      script: echo "[example-fan-out-aggregation] consumed aggregated labels"
      input:
        upstream_output: "${nodes.sync.output}"
        labels: "${nodes.regions.labels}"
```

## Gotchas / common misreads

- **The fan-out node runs no user code.** It is a pure structural splitter — the per-branch work
  happens entirely in the interior nodes, not on the fan-out node itself.
- **`concurrency: parallel` runs branches at the same time and makes no ordering promise.**
  Branches start, finish and write in any order. A pipeline whose branches must not overlap or
  must run in item order declares `concurrency: sequential`.
- **Branches that share a checkout or a file must declare `concurrency: sequential`.** Parallel
  branches run concurrently in the same workspace, so two branches that edit, commit to or lock
  the same working tree or file race each other.
- **A branch waiting at a human gate keeps its `max_parallel` slot.** `max_parallel` bounds the
  branches in the `running` state, and a branch parked at a gate or a dialogue turn is still
  `running`. The gate blocks only that branch's own nodes, but once as many branches wait at
  gates as the limit allows, an unstarted branch waits until a gate is answered (with
  `max_parallel: 1` an open gate holds back every later branch). Raise `max_parallel` for a
  fan-out whose branches open gates.
- **Nested parallel fan-outs multiply their limits.** `max_parallel` bounds one fan-out; a
  parallel fan-out inside a parallel branch starts up to `max_parallel` of its own per outer
  branch, and there is no run-wide cap on the total.
- **Per-branch continuation applies only to a sequential fan-out at its scope's top level.**
  A sequential fan-out nested inside another fan-out, one whose interior holds a `pipeline`,
  `merge` or nested `fan-out` node, and every parallel region rerun whole when the run is
  continued, with fresh retry counts.
- **`retry.from` cannot leave the branch.** Startup refuses a `retry:` on an interior node whose
  `from` is the enclosing fan-out or a step before it, and a `retry:` on any node whose `from` is
  a step inside a fan-out that node is not in. The message names both nodes. To repeat the whole
  fan-out, put the deciding node after the merge and set `from` to the fan-out.
- **`agent_router`, `watch`, and `start` cannot appear inside a fan-out region.** Only `script`,
  `pipeline`, `agent`, nested `fan-out`, and `merge` are valid interior
  node types.
- **The arity cap is checked at different times for the two modes** — static fan-out at
  registration (Fail Fast at Startup), dynamic fan-out only once the item list resolves at
  runtime, since the count is not knowable earlier.
- **Empty dynamic-fan-out input is zero branches, not a failure** (REQ-PIPELINE-126). Empty or
  whitespace-only upstream output (or `[]`) runs no branch, aggregates to an empty list, and the
  merge and everything downstream of it still run. A pipeline that must not run on an empty list
  guards it with a `when:` on the producer, not by relying on a failure.
- **A direct reference to an interior node from outside the region is rejected at
  registration.** Only the parent-side aggregated output (`${nodes.<fanout>.<name>}`) is
  addressable from outside; there is no way to reach one specific branch's raw interior value.
- **`${item.*}` always binds the innermost fan-out's iteration**, even inside a nested fan-out.
  Use `as:` on an outer fan-out to get an explicit, unambiguous alias
  (`${<name>.*}`) for its iteration value when nesting.
- **`aggregated_outputs` is opt-in.** A fan-out with no `outputs:` block produces no aggregated
  output at all (legacy structural fan-out) — it still fans out and synchronizes at the merge,
  it simply has nothing named to read back.
- **`stub_arity` is a stub-run-only declaration, not a real-run arity cap.** A real run's
  dynamic fan-out still resolves N entirely from the upstream node's output; the declared value
  only tells the stubbed-run path enumerator how many stub branches to drive when it cannot
  execute the pipeline for real to find out. A dynamic fan-out with no `stub_arity` still runs
  correctly in production — it is simply reported "non-derivable" by the stub-run tooling.
- **`side_effects` is refused at pipeline startup on a `fan-out` node**, because a structural node cannot be replayed on its own; declare it on the executable node instead.
