# `start` node

## Purpose

A `start` node is a manual trigger entry point. It carries no upstream `input:` map and
performs no work itself — it exists to declare the run-lane a triggered run executes on and
the concurrency policy for that lane. A pipeline with a single `start` node and no downstream
is the smallest valid pipeline.

Every entry point in a pipeline DAG is either a `start` node (manual/API trigger) or an
entry-point [`watch`](watch.md) node (external-event trigger) — see that doc for the
run-lane/cap properties they share.

## Properties

Declared via `pipeline/artalized_pipeline/models.py::StartNodeConfig`.

| Property | Required | Type | Default | Validation | Honored on |
| --- | --- | --- | --- | --- | --- |
| `run_lane` | Yes | string | — | Must be unique across every `start` node and entry-point `watch` node in the pipeline (Fail Fast at Startup — duplicate names are rejected at registration); a missing or blank value is refused at parse time (`'start' node requires a non-empty 'run_lane' field`) | both paths |
| `max_concurrent_runs` | No | integer | `1` | Positive integer (`>= 1`); `0`, negatives, non-integers and booleans are refused at parse time. Maximum number of concurrent runs permitted on this run-lane | both paths |
| `on_cap_reached` | No | string | `"queue"` | One of `queue`, `drop`, `cancel_oldest` — policy applied when a new trigger arrives while the lane is at capacity | both paths |
| `concurrency_key` | No | string | — | A non-empty string that references only the pipeline's declared inputs (`${pipeline.<input_id>}`), see [Concurrency key](#concurrency-key). Only valid on a `start` node | both paths |

A `start` node declaring an `input:` map is rejected at parse time — it must be an entry node. The shared properties in [README](README.md#properties-shared-by-every-node-type) apply unchanged; `start` runs no AI tool, so `model` is accepted and ignored here.

## Lifecycle

1. A trigger (API call, launcher UI, CLI) targets the pipeline; the engine resolves which
   `start` (or entry-point `watch`) node begins the run from the trigger's declared run-lane.
2. The run-lane's concurrency cap (`max_concurrent_runs`) is checked. If capacity remains, the
   run starts immediately; otherwise `on_cap_reached` decides whether the trigger is queued,
   dropped, or made to cancel the oldest in-flight run on that lane.
3. The `start` node itself produces no output; execution proceeds directly to its downstream
   consumers.

## Concurrency key

`concurrency_key` makes the lane's cap count per thing the run works on, not per lane:

```yaml
inputs:
  identifiers:
    type: text
    label: "Requirements to work on"
    source: external
nodes:
  begin:
    type: start
    run_lane: main
    max_concurrent_runs: 1
    on_cap_reached: drop
    concurrency_key: "lifecycle:${pipeline.identifiers}"
```

The key is resolved at launch from the run's inputs, after declared input defaults are applied,
and is stored on the run's record. It may hold literal text around the references; the resolved
string is compared as it is and never interpreted.

**Per-key semantics.** `max_concurrent_runs` and `on_cap_reached` count only the active runs of
the lane whose key equals the launch's key, so a launch whose key has no active run starts at once
whatever other keys are running. `queue` and `cancel_oldest` keep their meaning, applied to the
runs of the same key: `cancel_oldest` never cancels a run of another key. A start node without a
`concurrency_key` keeps the lane-wide cap.

**When a key is held.** A run holds its key exactly while it is `running` or `paused`. There is no
lock to release: a run that ends in any terminal status, including one failed by the startup
recovery after a server crash, no longer counts. A run-level retry carries the key, and is
abandoned when a newer launch took the key during the backoff, unless the policy is `queue`. A
continuation carries the key and is subject to the cap policy like a launch.

**Exclusion.** A keyed pipeline is excluded by its key and by nothing else: its runs take no
[worktree occupancy lock](../server-websocket-api.md#worktree-occupancy-worktreeslist) and are
never refused with `worktree_locked`, so runs with different keys started from one checkout run
concurrently. They are also not listed by `worktrees.list`, and a run of another pipeline is not
refused because of them. A pipeline that works in the checkout it was launched from, and not in a
directory of its own per key, should not declare a key.

**Refusal.** Under `drop`, a launch whose key is at the cap creates no run. The server answers
`trigger_pipeline`, `runs.enter` and `runs.continue` with code
[`concurrency_key_held`](../server-websocket-api.md#concurrency-key-refusal), naming the key and
the holding run; the engine's run launcher raises a refusal naming the same two values.

**`drop` or `queue`.** Choose `drop` when a second run of the same key would repeat or disturb the
work of the first: the caller learns at once which run holds it. Choose `queue` only when every
launch must run, and note that on the server's trigger path `queue` starts the run at once, so it
does not serialize two runs of one key.

**Validation.** Pipeline startup refuses, naming the node, a key that is not a string, is empty,
references anything other than a declared input (`${config.*}`, a node output, an undeclared
input), has an unterminated reference, or sits on a node that is not a `start` node, an
entry-point `watch` node included. A launch whose referenced input is empty is refused with an
error naming the input (`invalid_input` on the server), never treated as a shared key.

The minimal example is `packs/reference/pipelines/example-concurrency-key.yaml`.

## Examples

Minimal isolated example (`packs/reference/pipelines/example-start.yaml`):

```yaml
pipeline:
  id: example-start
  pack: artalized/reference
  user_invocable: true

  nodes:
    begin:
      uuid: b2914b58-4c3a-43e8-a9bc-45f9805b59ef
      type: start
      run_lane: main
```

A `start` node feeding a downstream node (excerpt from `demo/pipelines/development.yaml`
conventions — every demo pipeline begins this way):

```yaml
nodes:
  begin:
    type: start
    run_lane: main
    max_concurrent_runs: 2
    on_cap_reached: drop
  implement:
    type: agent
    contract: implement
    input:
      upstream_output: "${nodes.begin.output}"
```

## Gotchas / common misreads

- **`run_lane` uniqueness spans node types.** A `start` node and an entry-point `watch` node
  cannot share the same `run_lane` name — the uniqueness check treats both as competing
  trigger sources for the same lane.
- **A `start` node with an `input:` map is invalid**, not merely unusual — it is rejected at
  parse time because a `start` node must be an entry node by construction.
- **`on_cap_reached: queue` is the default**, not `drop`. A lane with no explicit policy
  queues excess triggers rather than discarding them.
  A scheduled pipeline (see [pipeline-schedule.md](../pipeline-schedule.md)) that must never run
  twice at once needs `max_concurrent_runs: 1` with `on_cap_reached: drop`: under `queue` a tick that
  finds a run active still starts a second one.
- **Do not confuse a `start` node's `run_lane` with the unrelated "server watchdog" naming
  used elsewhere in this codebase for `watch`-node condition monitoring** — see
  [`watch`](watch.md)'s Gotchas section for the full disambiguation.
- **`side_effects` is refused at pipeline startup on a `start` node**, because a structural node cannot be replayed on its own; declare it on the executable node instead.
