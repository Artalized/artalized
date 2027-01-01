# Pipeline schedule

A pipeline can run on a timer without anyone triggering it. It says so in its own YAML, with a
pipeline-level `schedule:` block, and the Artalized server acts on it.

```yaml
pipeline:
  id: nightly-report
  schedule:
    cron: "0 2 * * *"
  nodes:
    begin:
      type: start
      run_lane: main
      max_concurrent_runs: 1
      on_cap_reached: drop
```

The smallest working example is `packs/reference/pipelines/example-schedule.yaml`, documented in
[demo.md](demo.md#example-schedule).

## The block

| Field | Required | Type | Meaning |
| --- | --- | --- | --- |
| `cron` | Yes | string | A standard 5-field expression: minute, hour, day of month, month, day of week. Each field takes numbers, `*`, lists (`,`), ranges (`-`) and steps (`/`). Day of week is `0`-`6` with `0` as Sunday. Times are evaluated in UTC. |

`schedule:` accepts no other field. An empty `schedule:` (YAML null) declares no schedule. A block that is not a mapping, has no `cron`, or whose `cron`
is not a valid expression refuses the pipeline: the engine will not start it
(`validate_pipeline_startup`, as for any other configuration error), registration will not
register it, and the error names `schedule` and `cron`. Validation is the same single parser
(`artalized_pipeline.cron`) the scheduler evaluates the expression with, so an accepted
expression is one the scheduler can fire.

## What the server does with it

The pipeline YAML is the only source of a schedule. The server reads it, never a client message:

- **Registering the pipeline registers its schedule.** A pack install, a referenced-pack
  registration, a direct `register_pipeline` and the dev-workspace shortcut that registers a demo
  workspace's pipelines all do. Re-installing a pack re-reads the YAML, so
  a kept pipeline replaces a changed `cron` and drops a removed one.
- **A restart registers it again.** The scheduler keeps its entries in memory, so every live,
  non-quarantined pipeline's schedule is registered on each server start. A pipeline whose YAML was
  edited to an invalid expression since it was registered is left unscheduled and the reason is
  logged; the server still starts.
- **Retiring or deleting the pipeline drops it.** A pack version that stops shipping a pipeline
  retires it, and removing a project removes its pipelines' schedules.
- **A save never schedules.** `pipeline.write` (the editor's save and copy-into-workspace) registers
  a new file but arms no schedule, so a save cannot start timed runs as a side effect. The schedule
  is armed at the next restart, or by re-registering the pipeline.
- **A `schedule` field on the `register_pipeline` message is not read.** It was never documented,
  was lost on restart, and has been removed.

`register_pipeline` is not idempotent: each call creates its own registration, and every live
registration arms its own schedule. Registering the same scheduled pipeline twice therefore fires it
twice per tick. A pack install keeps one registration per pipeline, so prefer it for a scheduled
pipeline.

A scheduled tick starts a run exactly as an API trigger does, with `trigger_source: scheduler`, and
supplies no inputs, so every declared input needs a `default:`. A pipeline whose input has none
cannot be triggered by its schedule.

## The home project

A schedule on a pipeline registered in the [home project](home-project.md) behaves like one on any
other project: it is armed on registration, again at every server start, and a tick runs the
pipeline in the home workspace (`~/.artalized/home/workspace/`). The scheduler holds no project
state, so the home project needs no extra setup beyond registering the pipeline there.

## Overlapping ticks

A tick goes through the pipeline's start node like any trigger, so the node's `max_concurrent_runs`
and `on_cap_reached` decide what happens to a tick that arrives while a run is active. The default
`on_cap_reached: queue` creates the run and starts it immediately, so it does **not** stop two runs
overlapping. Use `on_cap_reached: drop` with `max_concurrent_runs: 1` for a pipeline that must never
run twice at once; see [nodes/start.md](nodes/start.md).

## Not the `watch` node's `schedule` condition

A [`watch`](nodes/watch.md) node's `condition: {type: schedule, cron: ...}` gates a step inside a
pipeline. It is a different mechanism from this block, and no scheduler is wired to it. Only the
pipeline-level `schedule:` described here fires on the clock.
