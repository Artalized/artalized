# `watch` node

## Purpose

A `watch` node monitors an external condition and reacts when it fires. It operates in two
modes depending on its position in the pipeline DAG:

- **Entry-point mode** (empty or absent `input:` map): the node acts as a conditional entry
  point. Each time the configured condition fires, the Artalized server watchdog activates a
  new run starting at the node immediately downstream. This mirrors the [`start`](start.md)
  node but replaces the manual API trigger with an external event.
- **Mid-pipeline mode** (non-empty `input:` map): the node acts as a suspendable gate within an
  already-running run. The engine invokes the condition handler and blocks until the condition
  fires; from the user's perspective the run is paused. When the condition fires, execution
  resumes at the next downstream node. No new run is created; the paused run continues.

A `watch` node with an incoming edge stays dormant at registration and is armed only when the
run's traversal actually reaches it — without the upstream edge, the same node would instead be
treated as an entry point and fire at registration (REQ-PIPELINE-009).

## Properties

Declared via `pipeline/artalized_pipeline/models.py::WatchNodeConfig` and `WatchCondition`.

### Run-lane and cap properties

A `watch` node shares the run-lane/cap properties of the [`start`](start.md) node:

| Property | Required | Type | Default | Validation | Honored on |
| --- | --- | --- | --- | --- | --- |
| `run_lane` | Yes | string | — | Required on every `watch` node: an entry-point watch and a mid-pipeline (activatable) watch are both refused at startup without one. Must be unique across every `start` and entry-point `watch` node | both paths |
| `max_concurrent_runs` | No | integer | `1` | Positive integer (`>= 1`); `0`, negatives, non-integers and booleans are refused at parse time. Maximum concurrent runs on this run-lane | both paths |
| `on_cap_reached` | No | string | `"queue"` | One of `queue`, `drop`, `cancel_oldest` — policy when capacity is reached | both paths |
| `condition` | Yes | mapping | — | Must be a mapping with a non-empty string `type`; refused at parse time otherwise. See Condition types below | both paths |
| `condition.type` | Yes | string | — | One of `VALID_WATCH_CONDITION_TYPES` (below); an unrecognized value is refused at startup | both paths |
| `condition.events` | No | list | none (`null`) | Must be a list when present. Declared in the parser for any condition type; documented for `git.pr_review` | both paths |
| `condition.path` | No | string | none (`null`) | Glob pattern; not validated at load time. Documented for `fs.change` | both paths |
| `condition.cron` | No | string | none (`null`) | Cron expression; not validated at load time. Documented for `schedule`, which does not fire today (see Gotchas) | both paths |

The shared properties in [README](README.md#properties-shared-by-every-node-type) apply unchanged;
`watch` runs no AI tool, so `model` is accepted and ignored here.

A paused mid-pipeline run counts against the `max_concurrent_runs` cap of its run-lane. No
distinct "suspended" state exists — the run remains active while the handler blocks.

### Condition types

The `condition` field is required. Supported types (`VALID_WATCH_CONDITION_TYPES`):

| Type | Description | Type-specific fields |
| --- | --- | --- |
| `git.commit` | Fires on each new commit to the monitored branch | — |
| `git.pr_review` | Fires when a pull request receives a review | `events` (list; none when omitted) |
| `git.pr_opened` | Fires when a new pull request is opened | — |
| `fs.change` | Fires when files matching a glob pattern change | `path` (glob; e.g. `"src/**/*.py"`) |
| `schedule` | Intended to fire on a cron schedule; no handler is wired to it today (see Gotchas) | `cron` (cron expression; e.g. `"0 9 * * 1-5"`) |

The parser stores an omitted `events` as `None`; no `[approved]` default is applied anywhere in the engine, and `git.pr_review` firing is not implemented in this release, so no handler reads the field. An unrecognized condition type causes the engine to reject the pipeline at startup (Fail Fast
at Startup).

## Lifecycle

**Entry-point mode:**

1. The server registers the condition handler for the node at pipeline registration.
2. Each time the external condition fires (a new commit, a scheduled tick, a matching file
   change, etc.; only the conditions that have a handler, which is none today), the server watchdog starts a new run beginning at the node immediately
   downstream of the `watch` node, subject to the run-lane's concurrency cap.

**Mid-pipeline mode:**

1. Execution reaches the `watch` node from its upstream producer.
2. The engine arms the condition handler and blocks the run at this node — the run is
   effectively paused, though no distinct suspended state is recorded.
3. When the condition fires, the run resumes at the node(s) downstream of the `watch` node.

## Examples

Minimal isolated example — entry point (`packs/reference/pipelines/example-watch.yaml`):

```yaml
pipeline:
  id: example-watch
  pack: artalized/reference
  user_invocable: true

  nodes:
    begin:
      uuid: 884faed7-a1ab-42b8-b246-1f275c766468
      type: start
      run_lane: main

    on_commit:
      uuid: fa5bd264-6263-4a42-b8ff-049fc1b1cedc
      type: watch
      run_lane: guard
      condition:
        type: git.commit
      input:
        upstream_output: "${nodes.begin.output}"
```

Entry-point watch (own run-lane, capacity policy):

```yaml
pipeline:
  id: ci
  pack: example-framework
  nodes:
    on_commit:
      type: watch
      run_lane: main
      max_concurrent_runs: 2
      on_cap_reached: drop
      condition:
        type: git.commit
    implement:
      type: agent
      contract: implement
      input:
        upstream_output: "${nodes.on_commit.output}"
```

Mid-pipeline watch (approval gate):

```yaml
pipeline:
  id: review-flow
  pack: example-framework
  variables:
    requirement_file: "requirements/pipeline/REQ-PIPELINE-028.md"
  nodes:
    implement:
      type: agent
      contract: implement
      input:
        requirement_file: "${pipeline.requirement_file}"
    wait_for_approval:
      type: watch
      condition:
        type: git.pr_review
        events: [approved]
      input:
        upstream_output: "${nodes.implement.output}"
    deploy:
      type: script
      script: scripts/deploy.sh
      input:
        upstream_output: "${nodes.wait_for_approval.output}"
```

## Gotchas / common misreads

- **No `watch` condition fires today, a `schedule` condition included.** A `watch` node whose
  condition is `git.commit`, `fs.change` or `schedule` registers and arms, but no handler fires
  it, so a run gated on it waits forever. This is a known beta limit listed in
  [beta.md](../beta.md#known-limits). To run a pipeline on the clock, declare the pipeline-level
  `schedule:` block instead, which the server registers from the pipeline's YAML; see
  [pipeline-schedule.md](../pipeline-schedule.md).
- **Two unrelated things share the word "watchdog" in this codebase.** The Agent Watchdog
  (`pipeline/artalized_pipeline/models.py::WatchdogConfig`, a pipeline-level `watchdog:` block)
  is run-level autonomous recovery for unhandled node failures — a completely different
  mechanism from the `watch`-node condition monitor, which the codebase calls the "server
  watchdog" elsewhere (`engine.py`, `runner.py`). Do not conflate the two.
- **Mode is inferred from the `input:` map, not declared explicitly.** Whether a `watch` node
  behaves as an entry point or a mid-pipeline gate depends solely on whether it has an incoming
  edge — there is no separate `mode:` field.
- **A dormant `watch` node with an incoming edge does not fire at registration.** It is armed
  only when the run's traversal actually reaches it. Omitting the incoming edge changes it into
  an entry point that fires immediately at registration — a common accidental-trigger source.
- **`run_lane` is required on every `watch` node**, mid-pipeline ones included — a node with
  incoming edges is an "activatable" watch and is refused at startup without a run-lane.
- **A paused mid-pipeline run still counts against its run-lane's concurrency cap.** There is no
  separate accounting for "suspended" runs.
- **Related gotcha (REQ-PIPELINE-025):** the `run_lane` field was renamed from `branch` — a YAML
  file still using `branch:` on a `start` or `watch` node is rejected at parse time with an
  explicit rename error, not silently ignored.
- **`side_effects` is refused at pipeline startup on a `watch` node**, because a structural node cannot be replayed on its own; declare it on the executable node instead.
