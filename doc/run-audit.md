# Pipeline audit and deep audit

Artalized audits a pipeline in two layers. Both read what past runs already recorded; neither
re-executes a node or edits a pipeline. A finding of the deep audit can then be
[patched and proven better by replay](#patching-a-finding), which is a separate paid step.

| Layer | Question | Cost | Command |
| --- | --- | --- | --- |
| Pipeline audit | Which nodes behave badly, inconsistently or for no benefit across the last runs? | Free: no model is called | `artalized pipeline-audit <pipeline>` |
| Deep audit | Why does a chosen node behave that way, and what would fix it? | Paid: one model session per node, only after a person approves the plan | `artalized deep-audit plan <pipeline>` |

The usual order is to run the pipeline audit, look at its ranked suspects, and plan a deep audit for
the ones worth paying for.

## The free layer: pipeline audit

`artalized pipeline-audit <pipeline>` computes, from the run history on every call, each node's trend,
its inconsistencies, the nodes that do not earn their place, and one ranked list of **suspects**. See
[configuration.md](configuration.md) for its options and
[Pipeline audit](server-websocket-api.md#pipeline-audit-pipeline_auditget) for the reply.

## The paid layer: deep audit

A deep audit judges chosen nodes across several of their recorded executions. It has three steps, and
only the second spends tokens.

| Step | Command | What happens |
| --- | --- | --- |
| Plan | `artalized deep-audit plan <pipeline> --node <identity>` or `--suspects` | The server builds and stores a plan. No model is called |
| Approve | `artalized deep-audit approve <plan-id>` | The auditor run starts, under the approved cap |
| Read | `artalized deep-audit show <plan-id>` | Status, verdicts with their ids, measured tokens and the nodes not covered |

A node identity is `<pack>:<pipeline>/<node>`, with one more segment per sub-run level. A pipeline
that belongs to no pack uses `workspace` as its pack, for example
`workspace:deep-audit-target/check/check`. `artalized pipeline-audit` prints the identities.

### What a plan contains

For each node the plan lists:

- **The evidence sources**: the prompt file or inline prompt, the script, the contract and the
  instruction files the node declares, each with the characters the auditor reads. The node's
  definition comes from the pipeline snapshot stored with the run; the files are read from the
  workspace as they are now. A file that differs from the commit the judged run recorded is marked
  `changed since the judged runs`, where git can tell.
- **The executions to read**, and why each was chosen. Only executions of the node's newest
  definition in the window count, because the verdict is stored under that definition. When the
  pipeline audit found that definition inconsistent, they are the `diverging` pair. Otherwise they
  are the `cheapest`, the `most_expensive` and a `failed` execution, each listed once. An
  execution that reported no token usage is ranked by cost only when none of them reported any. An
  execution that lacks recorded evidence, for example because the history size cap removed its
  detail, is chosen only when no complete one can take its place, and the plan prints
  `missing evidence` with what it lacks. Transcripts and rendered prompts (agent nodes) or logs
  (other nodes) are part of the evidence. A source, transcript, prompt or log longer than 20,000
  characters is cut there, with a marker the auditor sees; the plan counts what is left.
- **The scopes to judge**: every scope without a standing verdict. A scope that cannot be judged yet is
  printed as `not judged` with the reason; see
  [efficiency needs history](#efficiency-needs-history).
- **The sessions and the model tier**: one session per node, at the `sonnet` tier. The session judges
  all listed scopes at once.
- **The estimate and its basis**, described below.

The plan also lists the nodes **already judged** and the requested nodes it could **not cover**. A
node that an approved deep audit is still judging is listed with the already judged ones, as
`being judged by deep audit <id>`. A node is not covered when:

- it has no executed run in the window;
- its executions all lack recorded evidence (`missing recorded evidence: ...`);
- it is a `pipeline` call node, which has no evidence of its own: name the nodes of the called
  pipeline instead;
- its executions recorded no node type or no definition hash, as very old ones may.

The window is the pipeline's newest 20 finished runs unless `--last-runs` says otherwise. When no
node is left, the plan is empty and there is nothing to approve.

### The estimate and the cap

Estimates, caps and costs are in **tokens**: input, output, cache-creation, cache-read and thinking
tokens added up. The plan names the basis of each estimate, the first of these that exists. An
average leaves out the sessions that reported no usage, and the deep-audit sessions that did not
complete, because a cancelled or failed session measured only a part of its cost:

| Basis | Estimate for one node |
| --- | --- |
| `deep_audit_costs` | The average measured cost of earlier deep-audit sessions at the same tier |
| `node_run_audit_costs` | The average measured cost per execution of the former per-run audit, times the chosen executions |
| `evidence_size` | The size of the evidence the auditor reads at four characters per token, plus an allowance for the answer |

The proposed spending cap is the sum of the estimates. An approval can lower it and never raise it.

The engine enforces the cap. Before each auditor session it adds the tokens measured so far, the
estimates of the sessions still running and the estimate of the next session. When the sum exceeds
the cap, the session does not start and the node is reported as not covered. The check happens before
a session starts, so a session that uses more than its estimate can still end above the cap; no
further session starts after that. A session that ends without reporting usage, or that the engine
cut off, counts as at least its estimate, because its real spend is unknown. The same holds when only
one of the calls a session made, such as a retry after an invalid answer, was cut off or reported no
usage.

The auditor run is never retried automatically, and `artalized runs continue` refuses it
(`deep_audit_run`): the deep audit closed when that run ended, so later verdicts would be paid for and
not stored. Plan a new deep audit instead; it leaves out the nodes that were already judged.
In a capped run the engine refuses a session that declares no estimate, and refuses to start a
pipeline with an agent node outside a fan-out, because nothing could bound them.

### The approval gate

`deep_audit.approve` is the only call that starts the paid step. No launch option, schedule or
default reaches it, and planning never does.

- **In a terminal**, `deep-audit plan` prints the plan and asks for confirmation. Anything but `y` or
  `yes` leaves the plan unapproved.
- **Outside a terminal** (a script, a schedule, an agent), and with `--json`, it prints the plan with
  its id and exits 0. The plan waits until someone approves that id.
- **When approving**, `--drop <identity>` leaves a node out (repeatable) and `--cap <tokens>` lowers
  the cap. Without `--cap`, the cap is the estimate of the nodes that remain.

A plan can go stale. The approval starts nothing when, since the plan was built, the pipeline has a new
finished run, a node's definition or one of its evidence sources changed, or another deep audit judged
a planned node. The plan then becomes `superseded`, and a rebuilt plan with a new id is returned for a
fresh approval. An unknown plan, or one that is no longer `proposed`, is
refused.

Any client can use the same gate over the API; see
[Deep audit](server-websocket-api.md#deep-audit-deep_auditplan-deep_auditapprove-deep_auditget-deep_auditlist).

### Plan status

| Status | Meaning |
| --- | --- |
| `proposed` | Waiting for approval; nothing was spent |
| `approved` | Approved; the auditor run is about to start |
| `running` | The first-party `artalized/run-auditor` pipeline is judging the nodes, as a run of its own |
| `completed` | The auditor run ended; the verdicts are stored |
| `failed` | The auditor could not start or did not complete; verdicts and costs recorded so far are kept |
| `superseded` | Replaced by a rebuilt plan |

### Not covered

`deep-audit show` lists every requested node that was not judged, with the reason: it had no executed
run or no recorded evidence, it was dropped at approval, the engine skipped its session (the recorded
reason, such as the spend cap, is shown), its session left no readable result, its verdicts could not
be stored, or the auditor run ended early.

### Cost

The measured tokens of each session are recorded on the deep audit, never on the audited runs. That
includes a session that was cut off, for example because a person cancelled the auditor run: what it
reported is counted, and its verdicts are `unauditable`. A
binding that reports no usage, such as the mock binding, leaves the cost `not measured`. That is a
missing measurement, not a free audit.

## Scopes

| Scope | Question |
| --- | --- |
| `intent` | Did the node serve what it was meant to do? |
| `correctness` | Does the recorded output follow from the recorded inputs? |
| `efficiency` | Was the cost in line with the definition's own history? |
| `fit` | Is the node the right shape for its work: type, model tier, session mode? |
| `robustness` | Did it need retries or a watchdog recovery, or finish near a limit? |

Each scope has a version, which is raised when its prompt changes.

### Efficiency needs history

Efficiency compares executions with the recorded history of the same definition, so it is judged only
once that definition has `[server] analytics_min_sample` recorded executions (default 5, see
[configuration.md](configuration.md#node-history-retention-server)). Below that:

- The plan shows the scope as `not judged`, with `insufficient history: ...`, before anyone approves it.
- The auditor is not asked about it, and an approved audit stores it as `unauditable` with that reason.
- A node that lacks only this scope counts as already judged, so a new plan costs nothing for it.

Once the history suffices, the next plan that names the node asks for the efficiency scope alone. That
is one session; the other verdicts stand.

## Verdicts

| Verdict | Meaning |
| --- | --- |
| `pass` | The evidence satisfies the scope |
| `finding` | It does not. Carries a severity (`info`, `warn`, `fail`) and a reason |
| `unauditable` | The auditor's answer was missing or invalid, its session failed, or the efficiency scope had too little history; the reason says which |

An `efficiency` or `fit` finding also names an **origin** and one rule of the
[pipeline authoring handbook](pipeline-authoring.md), such as `node-type-selection`. A `fit` finding
can carry a **proposal**. It is advice: hand it to the pipeline generator, which is where a pipeline
is changed. A finding of any other scope can be [patched](#patching-a-finding).

| Origin | The cause is in |
| --- | --- |
| `assistant_base` | The assistant's own base prompt and tool set |
| `workspace_or_framework_context` | Instruction files, listings or memory the workspace or framework adds |
| `projection_or_topology` | The pipeline's shape: node types, granularity, fan-out boundaries, session mode |
| `engine` | The engine's own behavior |

### Reuse until the definition changes

A verdict is stored under the node's **definition hash**, with the executions it rests on. The hash
covers the node's fields, its binding, its contract and the files it runs from: its script or prompt
file, the pack helpers that a pack script runs or imports, and its bundle's `context.md` and
`contract.json`. Installing a change to any of them therefore makes a new definition. While the
definition is unchanged and every scope that can be judged has a verdict at its current version, a new
plan lists the node as already judged and does not plan it again. When only some scopes have one, the
plan asks for the others. A scope that a running deep audit is judging counts as judged until that
audit ends, so two approvals never pay for the same verdict. To judge it again anyway, name it with
`--rejudge <identity>`: once approved, the new verdicts replace the earlier ones as the standing
verdicts of that definition, and the earlier audit keeps its own. An `unauditable` verdict does not
count as judged, except that efficiency without enough history does not make a node need judging. When the history size cap removes the detail of a judged execution, the verdict stays.

A client reads the verdicts that hold for a pipeline's nodes now with
[`deep_audit.list`](server-websocket-api.md#deep-audit-deep_auditplan-deep_auditapprove-deep_auditget-deep_auditlist),
together with the pipeline's newest deep audits.

## Patching a finding

An **audit patch** turns a deep-audit finding into patched copies of the node's files and proves them
by replaying the executions the finding rests on, original against patched. The installed pack, the
work tree and the audited runs never change. Only a merge through patch integration changes the source
that owns the node.

| Step | Command | What happens |
| --- | --- | --- |
| Plan | `artalized audit-patch plan <deep-audit-id> --finding <verdict-id>` | The server builds and stores a plan for the chosen findings. No model is called |
| Approve | `artalized audit-patch approve <plan-id>` | The patches are written, replayed, judged and decided, under the approved cap |
| Read | `artalized audit-patch show <plan-id>` | The plan, each patch as the list shows it, and the cost per step |
| List | `artalized audit-patch list --deep-audit <id>` or `--run <id>` | The patches of a deep audit, or of the findings that rest on a run, with their merge and the metrics since |

`deep-audit show` prints the verdict ids. `--finding` is repeatable.

### What a patch may replace

A patch replaces whole installed files of the node: its script, the pack helpers that script runs or
imports, its prompt file, `context.md` and `contract.json`. This is the same list the Agent Watchdog
repair uses.

The plan shows for each finding the patchable files, the executions, the estimate per step (authoring,
replay, judging) and its basis. It also checks, without a model, whether each execution can be
replayed. A finding with the warning `this finding can only end unproven` is worth dropping, because its
patch would cost tokens and prove nothing.

### Approval and cap of a patch plan

`audit_patches.approve` is the only call that starts the paid steps. No deep audit, launch option,
schedule or default reaches it. In a terminal `audit-patch plan` asks for confirmation; outside one, and
with `--json`, it prints the plan and exits 0. `--drop <verdict-id>` leaves a finding out, and `--cap
<tokens>` lowers the cap, which is otherwise the estimate of the findings that remain. The approval
checks every finding again, so one whose node changed since the plan costs nothing.

One cap covers the authoring, the replays and the judging of all patches of the plan:

- No step starts once the tokens spent plus that step's estimate exceed the cap. From then on every
  undecided patch ends with the cap as its reason.
- A step whose usage was not fully reported counts as at least its estimate.
- A replay that has started can exceed its estimate. The excess counts, and so stops the next step.

The author run and the judging runs are never retried, and `artalized runs continue` refuses them
(`audit_patch_run`): the plan no longer reads their results. Plan the finding again instead.

During a server upgrade an approval is refused and the plan stays `proposed`. A replay or a judging run
of an approved plan waits until the upgrade has ended.

After a server restart, a step that had already started is never started again. Its result is used when it
is there; otherwise the patch ends with the interruption as its reason.

### When a patch is proven

Every execution of the finding must have a completed replay of the judged definition, and on none may
the patched side complete less often than the original. The scope adds its own criterion:

| Scope | The patch is proven when |
| --- | --- |
| `efficiency` | The median tokens are lower on at least one execution and higher on none, and the `intent` verdict of both sides is equivalent |
| `robustness` | Fewer samples fail than on the original side, which must have at least one failure |
| `intent`, `correctness` | The auditor gives the original side the finding on at least one execution, and passes the patched side on all |
| `intent`, `correctness` of a script with a regression test | The test fails on the installed files and passes on the patched ones, and the auditor passes the patched output on every execution |

A patch of a script, a helper or a contract gets a **regression test** with one case per execution: its
recorded inputs and the result the author expects of it. A patch that changes only a prompt or
`context.md` has none, nor has a script that declares `side_effects: external`. For the other scopes, a
test that exists must pass on the patched files.

### Patch status

| Status | Meaning | Typical reasons |
| --- | --- | --- |
| `authoring`, `replaying`, `judging` | In progress | |
| `proven` | The replay meets the criterion | |
| `unproven` | A patch was made, but it is not shown to be better | See below |
| `not_patched` | No patch was made | See below |

A finding is **not patched** when:

- it is a `fit` finding, which asks for another node type or topology (see [Verdicts](#verdicts));
- the verdict is no finding, or a later one replaced it;
- the node's definition changed since it was judged, or the node is no longer installed;
- the node has no file a patch may replace, for example because its prompt or script is inline;
- the author returned no usable edit or named a file it may not replace, or its session failed;
- the cap or a server restart stopped the authoring.

A patch is **unproven** when:

- a replay was refused or did not finish, or ran a definition other than the judged one;
- a replay used the mock binding in place of a live recording. An execution that itself ran on the mock
  binding is not affected;
- a metric the criterion needs was not measured, or a sample got no verdict;
- the original side does not show the finding, so there is nothing to improve on;
- the patched side is not better, completes less often, or fails the regression test;
- the cap or a server restart stopped the replay or the judging.

An unproven or not patched finding can be planned again. One with a patch that is proven or in progress
is refused, and the refusal names that patch.

### From a proven patch to a merge

Each proven patch is written as a [repair finding](repair-finding.md). The server then starts patch
integration for it, at most once, when the operator turned on
[`watchdog_integration`](configuration.md#watchdog-integration-watchdog_integration). With the setting
off nothing starts, also not when it is turned on later; the finding stays on disk and can be integrated
by a manual run.

Some proven patches are never started automatically. The patch then lists the reason:

- the node's pipeline names no integration pipeline (`watchdog.integration`);
- it has no regression test that fails before the patch and passes after it;
- it targets a file in the generated pack store, which the next generation overwrites: change the
  generator's input instead;
- it changes an imported module outside the pack's `scripts/` and `scripts/shared/` directories.

`audit-patch list` links a merged patch to its integration run and commit, whether the server or a person
started that run. Once the fix is installed, the node runs under a new definition hash, so a new deep
audit judges it again. The list then compares the metrics before and after. The change is shown once both
definitions have `analytics_min_sample` executions.

### Limits of audit patches

- An inline prompt or script is not patched, because it lives in the pipeline file.
- A node inside a sub-run cannot be replayed, so its patch ends `unproven`.
- A patch of only a prompt or `context.md` is never merged automatically, because it has no regression
  test.
- A patch of a node in the generated pack store is listed with that reason and not integrated.
- A started replay can exceed its estimate, and with it the cap.
- The metrics after a merge include every other change to the node installed in the same period. The list
  shows both definition hashes for that reason.

Any client can use the same calls; see
[Audit patches](server-websocket-api.md#audit-patches-audit_patchesplan-audit_patchesapprove-audit_patchesget-audit_patcheslist).

## The former per-run audit

The deep audit replaces the per-run audit, which judged every node execution of one run after it
ended. The per-run audit is removed: a trigger that carries an `audit` field is refused with a message
naming `artalized deep-audit`, and no run gets a new per-run audit.

A per-run audit that had not finished when it was removed is reported `unavailable`.

Verdicts recorded before the removal stay readable:

- `artalized runs audit <run-id>` lists them (`--all`, `--scope`, `--node`, `--verdict`, `--json`).
- `runs.get` and `node_history.get` return them; see
  [Run audit verdicts](server-websocket-api.md#run-audit-verdicts-req-pipeline-107).

In that history a `cached` verdict was reused from an earlier execution of the same definition, and
`cached_verdict` says whether it reused a `pass` or a `finding`.

## Trying it

[demo.md](demo.md#deep-audit-target) walks through a plan, its approval and its verdicts on the mock
binding. [audit-patch-target](demo.md#audit-patch-target) continues with one proven and one unproven
patch.
