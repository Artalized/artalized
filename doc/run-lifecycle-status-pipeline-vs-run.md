# Run Lifecycle Status — Pipeline vs Run

The system maintains two distinct status fields with overlapping but **not equivalent**
semantics. Both are written to `~/.artalized/state.db`. REQ-SERVER-016 AC-006 mandates this
documentation; OQ-003 explicitly resolved that the two fields are kept separate (no future
convergence requirement).

## `pipelines.status` — per-pipeline-record lifecycle

Owned by `server/artalized_server/registry.py:PipelineRegistry`. Describes the state of the **pipeline
registration record** — "does this pipeline exist", "is the registration healthy", "has the
overall lifecycle been completed or has it given up after exhausting retries".

| Value | Meaning |
|-------|---------|
| `registered` | The pipeline is known to the server but has never been dispatched. |
| `running` | The runner is currently executing some attempt of this pipeline. |
| `completed` | The most recent attempt succeeded. |
| `failed` | All retries have been exhausted; the runner has given up. |
| `retrying` | The previous attempt failed; the runner is waiting on backoff before the next attempt. |

There is **one row per pipeline registration**. The status mutates in place across attempts.

`registered` means "never run", not "can run": the first run overwrites it and nothing sets it back.
So `status` is the state of the latest run. Whether a registration can run is a third concept.

## Registration state — can this registration run

Reported as `registration.state` on each `list_pipelines` entry (REQ-SERVER-043). It is computed from
the files when asked and never stored, so it cannot disagree with them.

| Value | Meaning |
|-------|---------|
| `ready` | The registration resolves to a pipeline file and is not quarantined. |
| `unresolved` | The registration resolves to no file. |
| `waiting_build` | The workspace selects a pack build that lacks the pipeline. |
| `quarantined` | The registrant no longer satisfies the registration policy. |

The check for "registered and can run" is a `list_pipelines` with `project_id` and `name` whose entry has
`registration.state` `ready`. It holds whatever `status` says: a pipeline whose last run `failed` is `ready`
and runs again. A trigger, a schedule firing and `auto_start` resolve the file when they run, so a file that
returns after the server started runs without a restart, and one that went is refused with
`pipeline_unresolved`.

## `runs.status` — per-attempt lifecycle

Owned by `server/artalized_server/run_monitor.py:RunMonitorStore` on the server side and
`pipeline/artalized_pipeline/identity.py:IdentityStore` on the engine side (parallel writers, one schema).
Describes the state of **a single execution attempt** of a pipeline. New rows are created for
every trigger and every retry.

| Value | Meaning |
|-------|---------|
| `pending` | Run row created; runner has not yet dispatched it. (Used for queued-on-cap-reached.) |
| `running` | Runner is currently executing this attempt. |
| `paused` | Execution is suspended for HitL input. |
| `completed` | This attempt succeeded. |
| `failed` | This attempt failed. `failure_reason` carries either the engine error or `"server_restart"`. |
| `cancelled` | This attempt was cancelled (e.g. `cancel_oldest` cap policy, manual cancellation). |
| `incomplete` | Every node ran without an error, but the node the pipeline declares with `delivery_verdict:` reported `fail` (REQ-PIPELINE-112). `failure_reason` reads `<node>: <reason>` and `failure_kind` is `verdict_failed`. Distinct from `completed` (delivered) and `failed` (a node errored); only a run that never reported a failing verdict ends `completed`. |

`runs.status` reaches terminal status exactly once per attempt; the row is **immutable after
termination** (REQ-SERVER-016 AC-003 — retries create a new row with `parent_run_id` linking
back, never mutate the previous attempt's row).

## The attempt chain

A terminal `runs` row is immutable, so every further attempt is a new row linked to the one before
it by `parent_run_id`. Two kinds of row extend a chain:

- a **run-level retry** row, created by the runner after a transient failure (same pipeline, same
  trigger source), which starts again from the first node;
- a **continuation** row, created by `runs.continue` (REQ-PIPELINE-134) for a run that ended
  `failed`, `cancelled` or `incomplete`, marked as a continuation, which reuses the recorded results of the nodes
  that are still valid and runs the rest.

A run a watch node or an edge started also carries a `parent_run_id` but is a different run, not an
attempt, and is never part of the chain. The chain reads from the newest row back: `runs.get` adds
`attempt_chain`, each earlier attempt's `run_id`, `status` and own `usage_total`. Usage stays per
attempt: a reused node leaves no usage row in the continuation, so the attempts' totals add up to
the ledger of the chain. A request to continue a run whose continuation is still active answers with
that continuation; one whose continuation ended is refused with `superseded`, naming the latest run
of the chain. `pipelines.status` follows the latest attempt, as it does across run-level retries.
See [Continuing a Failed or Cancelled Run](server-websocket-api.md#continuing-a-failed-or-cancelled-run-runscontinue).

### Continuing an incomplete run and starting from an entry plan

A run that ended `incomplete` (a halted ending or a failing delivery verdict) is continued like a
failed one: the continuation is a new row linked by `parent_run_id`, and the nodes the ending left
unrun get the reason `ended_run`. A run started from an entry plan (`runs.enter`, or a
continuation given an `entry_plan`) is an ordinary run whose row records the plan
(`started_from_entry_plan`); its assumed nodes are node runs that ran nothing. A run started
`fresh` over reported work records `fresh_over_existing_work`. See
[Starting From Existing Work](server-websocket-api.md#starting-from-existing-work-runsenter-entry-plans-and-the-state-probe).

## Convergence rule

On terminal transitions, both fields reflect the same outcome **for the triggering attempt**:

- A successful run: `runs.status='completed'` AND `pipelines.status='completed'`.
- A failed-and-retries-exhausted run: the final attempt's `runs.status='failed'` AND
  `pipelines.status='failed'`.
- During retry: `pipelines.status='retrying'` while the previous attempt's
  `runs.status='failed'` is already terminal and the next attempt's row is being created.

The lifecycles are coupled at terminal but distinct at intermediate states. Consumers
reading per-attempt history should use `runs`; consumers reading "is this pipeline healthy"
should use `pipelines`.
