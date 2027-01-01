# Pipeline Improver

The pipeline improver (REQ-PLATFORM-052) iteratively runs, measures, and improves a target
pipeline: it proposes one change at a time, measures it against every named exercise of the
target across N runs of a fresh workspace snapshot, and keeps the change only when every run
still passes and the median cost/quality improves. The target is the only thing a caller names:
the scenarios it is measured against are the pipeline's own exercises. This document covers the
exercises the improver consumes and the `pipeline-improver` pipeline itself; a section on the
findings file schema follows the pipeline section below.

## Exercises

The improver's objective pass/fail signal is the target's sibling `<pipeline>.exercises.json`
(REQ-PLATFORM-060): named scenarios, each with trigger inputs, a workspace snapshot and outcome
checks. Without one "the target pipeline did not crash" would be the only signal, which is not
enough to judge whether a proposed change helped, so `validate` refuses a target that declares no
exercises. The file format, snapshot recipe, check types and the `artalized-engine exercise`
command are documented in [exercises.md](exercises.md); the improver adds nothing to it.

What the improver does with them:

- `validate` lists the target's exercises (`artalized-engine exercise list <target> --format
  json`), records their names and a content hash of the exercises file in the session, and, when
  the target has interactive/HITL nodes, requires every exercise to declare `intent` (the stated
  user intent the simulated-user node answers from).
- The baseline and every hypothesis run **every** exercise `runs_per_variant` times, each run in
  its own scratch workspace through `artalized-engine exercise run`, so branch and check
  evaluation live only in the engine. A variant passes only when every exercise passes in every
  run; medians are taken across all of those runs.
- The scratch pipeline copy carries its own copy of the exercises file (a relative snapshot `path`
  is made absolute on the way), so a variant resolves the same exercises as the live target.
- On the mock binding (the target's declared `binding_profile` is `mock`; the improver passes no
  override) only the exercises whose `binding_profile` is unset or `mock` are measured, the stubbed-CI
  rule in [exercises.md](exercises.md#the-command); the report lists the skipped exercises by name.
  When every exercise is skipped, `validate` refuses. The operator opt-in `measure_non_mock_exercises`
  (default `"false"`) lifts that skip: with `"true"` every declared exercise is measured, each on its
  own declared `binding_profile`, and the report names the exercises measured under the opt-in. The
  target's own declared profile is never changed and the stubbed CI keeps the mock rule. The baseline
  cache key differs between an opted-in and a default session on the same exercises file.
- A touched-nodes-only harness replays the outputs recorded by one baseline exercise run, so
  harnessed measurements run only that exercise, without asserting its checks (a check may name a
  node the harness never ran); a harnessed keep is confirmed by a whole-target measurement of
  every exercise.
- The harness is a generated pipeline file that does not carry the target's sibling files (declared
  config settings, context, sessions) or its shared sessions, and does not rewrite node references
  inside parameters, so the engine can refuse it at startup for a generated pack target (a config key
  no longer declared, a parameter naming a renamed upstream node, `context: shared` with no upstream
  session). When no harness can be measured and nothing has been spent, `measure` falls back for that
  iteration to measuring the variant on the whole target against the baseline, with the exercise
  checks asserted. Three conditions trigger it: `artalized-engine exercise run` refuses the harness
  before any run starts (no report), the baseline run's recorded state database is gone (a baseline
  served from an older findings file), or the generator cannot build the harness (an unknown node, or
  an upstream the recorded exercise run never executed). The fallback is stated, never silent: the
  reason is recorded in the session (`harness_fallbacks`), appended to the hypothesis's verdict reason,
  and written to the findings file's hypothesis record as `harness_fallback` (iteration, touched nodes,
  reason); the refused attempt stays in the ledger as a failed `harness_before` entry with status
  `rejected`, no run id and no spend. A whole-target measurement runs every selected exercise and every
  node, so it costs more than a harness (about 0.6 USD for one variant over two real exercises, against
  the touched nodes of one exercise), and the token budget counts it. The whole-target measurement
  itself is never caught, and a harness that starts and then fails is not caught either: only a
  failure before any run falls back.

`packs/artalized/nodes/pipeline-edit-common/scripts/improver_exercises.py` is the thin adapter that
lists exercises, hashes the file, places the sibling and invokes `exercise run`; it holds no
exercise parsing or check evaluation of its own.

## Findings file

The findings file is the improver's cross-session memory for one target pipeline. It lives next
to the target, named `<pipeline.id>.findings.yaml`, and is produced/consumed by
`packs/artalized/nodes/pipeline-edit-common/scripts/improver_findings.py`. For a pack target it is
`<workspace>/.artalized/improver/findings/<pack>/<pipeline-id>.findings.yaml` (the only part of that
directory git does not ignore; the measured copies are left out), never beside the
installed YAML; a bare target keeps `<dir>/<pipeline.id>.findings.yaml`.

Keyed first by `pipeline.id` (the file name, so a moved pipeline keeps its history), and within
that by a content hash of the target's own YAML bytes (`content_hash`) -- an edited target
starts a fresh section under `targets.<hash>` rather than overwriting the previous one's
history:

```yaml
version: 1
pipeline_id: <target pipeline id>
targets:
  sha256:<hex>:
    baselines:
      - model_tier: default
        exercises_hash: sha256:<hex>
        runs_per_variant: 3
        runs: [<RunMeasurement dict>, ...]
        measured_at: <ISO 8601 timestamp>
    target_measurements:                 # only when the baseline is a separate pipeline
      - exercises_hash: sha256:<hex>     # the unmodified target, which the first change is compared with
        runs_per_variant: 3
        binding_profile: <profile>
        runs: [<RunMeasurement dict>, ...]
        measured_at: <ISO 8601 timestamp>
    inventory:                           # behaviour inventory, see "Behaviour inventory"
      exercise: <exercise name>
      derived_from: node_instructions | <provenance source>
      effects:
        - {id: "<kind>:<node>:<key>", kind: file_written | git_operation | pull_request | declared_output | human_interaction | decision_point, confirmed: true | false, evidence: <pointer>, varies: true | false}
    hypotheses:
      - id: h1
        iteration: 1
        category: offload | cost | determinism | rulebook | fix
        change_summary: <one-line proposal summary>
        signature: sha256:<hex>          # identifies this exact proposal
        reference_hash: sha256:<hex>     # content of the variant it was measured against
        variant_hash: sha256:<hex>       # content of the measured variant itself
        before: [...]
        after: [...]
        verdict: kept | reverted
        reason: <human-readable comparison result>
        rationale: <the propose agent's reason for the change; absent when it gave none>
        session: <run id>
        measured: true | false           # false for a skipped re-proposal of a known revert
        evaluation:                      # absent for a skipped re-proposal
          overall: ok | degraded | not_evaluated
          high_level: achieved | degraded | not_evaluated
          reason: <text naming each offending effect id>
          effects: [{id, status: present | missing | changed | extra, evidence}]
          overlap: {"<node>.<key>": <0..1>, mean: <0..1 | null>}
    sessions:
      - session: <run id>
        stop_reason: <STOP_* string>
        review: pending | approved | rejected
```

A hypothesis's `signature` (`hypothesis_signature`) is a hash of its category, change summary,
and diff text, normalized for whitespace -- a `reverted` signature is never re-measured against
the same content again (`reverted_signatures` / `is_known_reverted`). A verdict is keyed by the
`reference_hash` of the variant it was measured against -- the original target, or the previous
kept variant once one exists -- not by the section's session-start hash, so a revert measured
against an improved variant never blocks the same change on the original content. Within a
session, a re-proposal of an already-kept hypothesis is skipped (`already kept earlier in this
session`, shown as `skipped` in the report) and never written to the findings file. A skipped
re-proposal of a known revert is recorded as `reverted` with `measured: false` and never counts
as a revert of its own. Records written before `reference_hash` existed count only when their
session had not yet kept a change.
A baseline is cached and reused (`cached_baseline`) whenever a later session's `(baseline_hash,
exercises_hash, runs_per_variant, binding_profile)` key matches exactly; otherwise a fresh baseline
is measured and appended. `binding_profile` is the session's `target_binding_profile`, so a baseline
measured on scripted mocks is never reused by a session that measures the target on its real
binding. A record written before the profile was part of the key matches only a blank profile.

## The `pipeline-improver` pipeline

`packs/artalized/pipelines/pipeline-improver.yaml` (pack `artalized/artalized`) is the
first-class, user-invocable pipeline that drives everything above. It has no `binding_profile`
override, so triggering it for real runs its own agent nodes (`propose`, `evaluate`, and the
as-yet-unwired `improver-simulated-user` contract -- see DEV-001) on the caller's real binding
profile; the mock-profile e2e integration test and the demo trigger it with `--binding-profile mock`
instead. That flag selects the improver's own binding only. The target is measured on its own
declared profile unless `target_binding_profile` names another one: a target that declares
`binding_profile: mock` (as generated pipelines do) is measured on scripted mocks,
with no provider tokens, until the session passes `target_binding_profile=default`.

### Inputs

| Input | Default | Meaning |
| --- | --- | --- |
| `target_pipeline` | `""` (rejected) | The pipeline to improve: a bare id, resolved under the caller workspace's `.artalized/pipelines/`, or a pack-qualified `<pack>:<pipeline-id>` resolved through the engine's pack layering (authored, referenced, fetched, platform; `resolve_pipeline_reference`). An unknown pack or pipeline id fails `validate` naming the reference; a file whose declared `pipeline.id` differs from `<pipeline-id>` is refused. |
| `iteration_cap` | `"3"` | Number of optimization runs: the maximum number of measured hypotheses this session will try; parsed as an integer, must be `>= 1` and `<= 50` (the `decide` node's static `retry.max_attempts` bound). |
| `token_budget` | `""` (resolved at `validate`) | Cumulative token budget for the session; parsed as a number, must be `> 0`. An explicit value is honored as given. Blank resolves to `200000` only when every target measurement runs on the mock binding (the target and the baseline pipeline both declare `binding_profile: mock`, or `target_binding_profile=mock`, and no non-mock exercise is opted in; `target_binding_profile=default` is always a real binding); otherwise it is derived from the findings file, or `validate` refuses naming `token_budget`. See [Token budget](#token-budget). |
| `runs_per_variant` | `"3"` | Number of isolated runs per measured variant (baseline and every hypothesis); parsed as an integer, must be `>= 1`. |
| `rulebook` | `""` (shipped default) | Path to a rulebook Markdown file; blank resolves to `packs/artalized/nodes/pipeline-improver/rulebook.md` through the installed pack (`$ARTALIZED_PACK_ROOT`), never a repository-relative path. |
| `baseline_pipeline` | `""` (target itself) | An alternate pipeline to measure as the baseline, when the improver should compare the target against a different reference: a bare id or a `<pack>:<pipeline-id>`, resolved and refused exactly as `target_pipeline` is. With a separate baseline the session also measures the unmodified target once (`target_measurements` in the findings file); the first change is compared with that measurement, so a change that makes the target worse is not kept because the baseline is worse still. A failed measurement never stops the session; the baseline is then the reference. |
| `regression_tolerance` | `"0.10"` | Fractional regression the non-targeted metric (tokens or wall-clock) may show while the targeted one improves; parsed as a number `>= 0`. |
| `measure_non_mock_exercises` | `"false"` | Operator opt-in: `"true"` (case-insensitive; blank means `"false"`, anything else is refused) measures the exercises that declare a non-mock `binding_profile` on a mock-declared target instead of skipping them. Those runs use a real agent and spend real tokens. |
| `fixture_preparation` | `""` (none) | An operator command line that prepares every measured run's fixture repo, for a real run whose fixture needs more than a snapshot (a framework deployed into it, say). It is passed to `artalized-engine exercise run --prepare` after the improver's own built-in step; blank adds nothing. The program must be an executable file (a relative path resolves against the workspace) or a name on `PATH`, checked at `validate`. The engine appends the repo path and exports `ARTALIZED_EXERCISE` and `ARTALIZED_EXERCISE_PIPELINE`; `tools/skill_pipeline_parity.py prepare-fixture` is a command that deploys and installs the pinned framework build using the parity harness's own `prepare_workspace`. |
| `target_binding_profile` | `""` (target's declared) | The binding profile every target measurement (baseline, hypothesis, harness and confirmation runs) runs on: blank keeps the target's own declared profile, `default` or `mock` is passed to `artalized-engine exercise run --binding-profile`. Any other value is refused at `validate`. Part of the baseline cache key. |
| `workspace_root` | `""` (caller workspace) | A directory to run the whole session in instead of the caller's workspace: the target, the findings file and every measured run resolve under it. The template back-port pipeline points this at a disposable copy. |

### Topology

```text
begin -> validate -> baseline -> context -> propose (agent)
      -> apply_proposal -> measure -> evaluate_prepare -> evaluate (agent, fresh)
      -> decide --(retry: from context,
         while nodes.decide.continue_state == 'continue', up to 49
         extra attempts)--> back to context
      -> report -> gate (review) -> apply
```

`decide` carries the bounded `retry:` block (REQ-EXTENSION-026) that makes this loop iterative
without an actual cycle in the DAG. `context` (not `propose` itself) is the re-entry point: it is
what derives the next `propose` call's `mode` (`"fix"` when the previous measurement failed a
named exercise check, else `"improve"`) and history (reverted/kept hypothesis summaries) from the
running session state, so every retry attempt reads fresh state rather than a value captured
once. `retry.max_attempts: 49` (50 measured hypotheses total, including the first) is a static
upper bound; the real ceiling is the `iteration_cap` input, enforced inside `decide` itself
(`improver_decide.next_state`) -- the static bound only needs to stay above the largest
`iteration_cap` the `validate` step will ever accept, which is why `validate` refuses any
`iteration_cap` above 50.

`evaluate_prepare` and `evaluate` sit between `measure` and `decide` (REQ-PLATFORM-061); see
[Blind evaluation](#blind-evaluation).

### Input size ceiling

The engine sets an `ARTALIZED_INPUT_<name>` environment variable only for a resolved script-node
input of at most 16,384 bytes (`_build_input_channel_env`). A larger input is left out of the
environment, named in `ARTALIZED_INPUT_OMITTED`, and still reaches the script whole through
`$ARTALIZED_INPUT_FILE` and stdin (REQ-BUG-032); the node is never refused for its size. The
improver's scripts read their inputs from the input file, so size does not stop them, but the
pipeline keeps its node inputs under the ceiling anyway and a test guards that. A diff
against a generated pipeline is routinely larger than that. `apply_proposal` therefore writes the
unified diff to `proposal.diff` in the session directory and outputs only its path as `diff_path`;
`measure` takes `diff_path` as its input and reads the file, so the hypothesis signature is the
same hash of the same normalized text as before. Nothing about the diff is shortened.

Two inputs are still fed by an agent's own output and are not turned into a path: the `propose`
node's optional `edit` (into `apply_proposal`) and the `evaluate` node's `effects` (into `decide`).
Their agent instructions keep them under the ceiling (`edit` under
16,000 bytes, otherwise edit the file directly; `effects` evidence one short phrase each, the compact
list under 14,000 bytes). The baseline inventory of the integration target has 31 confirmed effects,
well inside that. The approval path has one further input that can grow with a large diff: `apply`
takes the gate's output (the closing report, which embeds the cumulative diff) only to order itself
after the gate. The engine no longer refuses such a report, but the report is kept small anyway. It grows
with the target: its `Offered vs used context` section has one entry per node, and a 60-node target
such as a planning pipeline made it about 21 KB on the live run of REQ-PLATFORM-065. The `report`
step therefore keeps the report under 15,000 bytes: when it is larger, it replaces the `Offered vs
used context` section, then if still needed the `Cumulative diff` section, by one line naming
`report-detail.md` in the session directory, which holds the moved text unchanged. A rejected session
is unaffected, because the revised report the reject loop-back produces is one sentence. Removing the
cap and the path-passing workarounds is a follow-up requirement: the engine no longer needs them.

### Pack-registered targets

A `<pack>:<pipeline-id>` target is a pipeline registered in a pack, so the improver never edits the
installed copy. The scratch variant stays under `.artalized/improver/<run>/scratch/` with its
sibling `.config.json`, `.context.md`, `.sessions.json` and `.exercises.json`. Every baseline,
hypothesis, harness (before and after) and whole-target confirmation run passes `--pack <target
pack>` to `exercise run`, so the variant resolves the pack's binding profiles, contracts and
`$ARTALIZED_PACK_ROOT` as the installed pipeline does. The installed pack copy is never written and
never runs a variant.

Every measured run's fixture is made with `exercise run --unsigned-commits` (see
[exercises](exercises.md)), which sets `commit.gpgsign=false` in the fixture repo, so an operator's
global `commit.gpgsign=true` cannot
fail a mock exercise that commits. For a real run the operator adds the `fixture_preparation`
input; its command runs on each run's fixture, outside the sandbox, and is refused while the sandbox is on. Fixture preparation is
therefore in scope for a pack target; the real-agent login itself rests on the environment variables
described under "Real-binding environment" below.

Approving a session that kept no change records the approval only: the target is unchanged, so
`apply` makes no backport attempt and writes no `backports` or `not_applied` entry (an attempt on an
empty diff would record a failure that reads as a lost change).

### Real-binding environment

A script node's environment is an allowlist, so the exercise runs the `baseline` and `measure`
nodes start do not inherit the server's. Both nodes declare `capabilities.credentials` for exactly
three names: `ARTALIZED_SANDBOX`, `ARTALIZED_SANDBOX_OAUTH_SESSION` and `CLAUDE_CONFIG_DIR`. Each
reaches the node, and so the `artalized-engine exercise run` it spawns, only when it is set in the
server's own environment; an unset name is absent from the node. They are the operator's sandbox
opt-ins for a real-agent run and the directory holding the logged-in `claude` configuration. The
improver never sets or writes them, and no other variable is added to the allowlist
(`NODE_CREDENTIAL_ALLOWLIST` in `node_capabilities.py`). `ARTALIZED_NODE_CAPABILITY_CREDENTIALS`
narrows what is actually passed, as for any script node.

### Test runs with the sandbox on

The improver's steps are confined, and a sandbox cannot be built inside a sandbox. Their
`artalized-engine exercise run` therefore asks the engine outside to start the run
(`capabilities.run_exercises`, see [script nodes](nodes/script.md)). Every step of the measured
pipeline still runs in a sandbox of its own. The measured pipeline may use the host's Claude login
when the pack of the improver run holds the `oauth_session` grant, so no environment variable is
needed. The checks of an exercise are evaluated in the improver's own sandbox. Not possible with the
sandbox on: `fixture_preparation`, and an exercise that starts from a repository outside the project.

### Behavior inventory

Exercise checks only prove what the author thought to assert. `baseline` therefore also derives a
behavior inventory: the effects the target is declared to have, confirmed against what the
baseline runs actually did. Effect kinds are `file_written`, `git_operation`, `pull_request`,
`declared_output`, `human_interaction` and `decision_point`; an effect id is
`<kind>:<node>:<key>` (for example `declared_output:write_report:output`). A hand-authored target
has its effects derived from its node instructions and contracts (declared outputs, review or
human nodes, `when:`/`retry:` gates, git/PR/file-write intent in script text); a generated one
cites its provenance source. Every declared effect is then checked against the trace of each
baseline run: `confirmed` is true only when it was observed in all of them, effects only the
trace revealed are added with source `baseline_trace`, and an effect seen in some runs only is
flagged `varies`. Baseline runs span every named exercise, so an effect only one exercise's
branch produces is flagged `varies` rather than confirmed. The inventory is stored in the findings file at `targets.<hash>.inventory`
and is rebuilt whenever the target's content hash changes.

### Blind evaluation

After every `measure`, `evaluate_prepare` writes an evidence file (inventory, variant trace,
baseline trace, overlap and a deterministic precheck of missing effects) and the `evaluate`
agent node judges it. The node is `context: fresh`, runs on the same tier as `propose` and
takes four inputs only (`precheck`, `evidence_path`, `skill_purpose`, `exercise`): never the
change summary, rationale, category or diff, so it sees outcomes, not intent. It returns a
high-level verdict (`achieved`, `degraded`, `not_evaluated`) on whether the skill's purpose
is still met along the exercise run, and an in-depth `overall` (`ok`, `degraded`,
`not_evaluated`) with a present/missing/changed/extra status per effect.

`decide` reverts a variant judged `degraded` at either level, even when the targeted metric
improved, with the reason `evaluation: <reason> [effects: <ids>]; metrics: <metric verdict>`.
A non-skipped measurement that is not evaluated fails closed (reverted). A harnessed
measurement ran only a node subset, so its evidence is scoped to the touched nodes and the
whole-target confirmation run is re-checked against the inventory before a keep stands.
Evaluation tokens are charged to `token_budget` and recorded as `evaluate` ledger entries;
they never enter the before/after medians.

### Overlap

Outputs that legitimately differ between runs (a declared output whose baseline values differ)
are compared by overlap: each run's output is normalized (JSON list elements, else non-empty
lines with bullet markers stripped, whitespace collapsed, lower-cased), items are unioned across
a variant's runs, and the Jaccard similarity of baseline and variant sets is reported per output
and as a mean. Overlap is informational evidence for the evaluation and a report column; it
never makes a variant degraded on its own.

### Stop conditions

A session stops (and proceeds to `report`) when `improver_decide.next_state` reports any of:

- the iteration cap is reached (`STOP_ITERATION_CAP`),
- the cumulative token budget is exhausted (`STOP_TOKEN_BUDGET`, checked after each iteration),
- the next measured step is projected to exceed the budget (`STOP_TOKEN_BUDGET_PROJECTED`,
  checked before the step starts; see [Token budget](#token-budget)), or
- two consecutive iterations produced no kept change (`STOP_NO_KEEP`).

The stop reason is named verbatim in the closing report and in the findings file's session
record.

### Token budget

The budget protects a session by not starting a step it cannot afford. No run is ever aborted
midway: a step that has started runs to completion.

**Projection.** Every call that starts exercise runs -- the baseline, the unmodified target (only beside a separate `baseline_pipeline`), a hypothesis, the harness
`before` and `after` pair, and the whole-target confirmation -- is a measured step. Its identity is
the ledger kind plus the exercise selection hash, `runs_per_variant` and the session's `target_binding_profile` (a step measured on the mock binding never projects a real-binding step). Before the step starts, it
is projected at the last measured cost of the same step, looked up in this order: the session's own
ledger, then the newest findings session record with the same selection hash and run count, and for
the baseline also the newest matching baseline record. An unmodified target that was never measured
on its own is projected at the newest matching `hypothesis` or `confirmation` cost, which ran the
whole target too; the derived budget uses the same projection. The step is refused when
`spent + projected > token_budget`. A cached baseline starts no run and is never refused.

**No prior measurement.** A step with nothing to project from runs, and the session records it as
unbounded: the closing report names it on an `Unbounded steps:` line and the findings session record
holds it in `unbounded_steps`. It is never presented as capped.

**Refusal.** A refused step short-circuits the iteration and the session stops with
`token budget would be exceeded by the next measured step`. The linear DAG still carries the session
through its remaining nodes: a refused baseline still passes once through `propose` and `evaluate`
(the report names that spend as incurred after the budget stop), `decide` stops the loop, and
`report` and the review gate run. A refused whole-target confirmation leaves the harnessed change
unkept and unrecorded as a revert.

The measurement of the unmodified target is the exception, because the baseline can stand in for it
as the reference. When it is refused, or one of its runs fails (a timeout, say), the session records the reason as
`target_not_measured`, the report prints it on an `Unmodified target not measured:` line, and the
session goes on to its hypotheses, whose own projections still protect the budget. Whatever the
measurement did spend counts against the budget, the runs that completed before the failing one
included. A measurement that changed the caller's workspace
still fails the session.

**Overshoot.** Because a started step is never aborted, a step whose real cost exceeds its
projection can push the session past the budget. The report states the overshoot and the step that
crossed the line, and the next measured step is refused.

**Where the budget comes from.** The report states the budget and its source (`operator`,
`mock default` or `derived`).

1. A non-blank `token_budget` is the operator's and is honored as given, including the literal
   `"200000"`.
2. A blank budget where every target measurement runs on the mock binding (`binding_profile: mock`
   on both the target and the baseline pipeline, or `target_binding_profile=mock`, and no non-mock
   exercise opted in) is `200000` (`mock default`). `target_binding_profile=default` never is.
3. Otherwise the budget is derived from the findings file:
   `baseline cost (0 when cached) + unmodified target cost (only beside a separate baseline_pipeline,
   0 when cached) + iteration_cap * largest per-iteration total of the newest
   matching session record, all charged kinds including propose and evaluate`. When the findings file holds no measured baseline, no figure for a
   needed target measurement or no measured iteration for this selection, `validate` refuses and
   names `token_budget`.

The derivation refines "the last measured hypothesis cost": a harnessed iteration spends across
`harness_before`, `harness_after` and `confirmation`, and the `propose` and `evaluate` agents'
charges count against the budget too, so one hypothesis step alone understates what an iteration
costs.

### Keep/revert rule

A hypothesis is kept only when every one of `runs_per_variant` runs still passes its exercise
checks (branch and outcome checks), the targeted metric improves, and the other metric stays within `regression_tolerance`.
`cost` targets median tokens, `speed` targets median wall-clock seconds, and `determinism`,
`rulebook` and `fix` keep their own primary metric; `offload` has its own rule, below. For `cost` and `speed`, a regression of the
other metric beyond the tolerance reverts the hypothesis even though the target improved; the
verdict reason names both figures. A metric a run never reported (provider usage absent, or a
baseline cached before wall-clock was recorded) is not guarded. Under the
`measure_non_mock_exercises` opt-in a mock exercise runs beside the real ones and reports neither cost nor
tokens, so the `cost` figure is the median over the runs that report one; a run with no figure at all is left out of it,
and so is its wall-clock time (a mock run finishes in a fraction of a second and would pull a mixed median toward zero).
A run that reached no AI step used no tokens and counts as 0, not as unreported.
A `cost` verdict's reason names the figure as `median cost`. Any failing run, or a targeted
metric that does not improve, reverts the hypothesis -- `decide` restores the scratch pipeline
YAML from the last kept snapshot (or the original target, if nothing has been kept yet this
session) before the next retry attempt. A variant the blind evaluation judges degraded is
reverted regardless of its metrics (see [Blind evaluation](#blind-evaluation)).

An `offload` hypothesis is kept only when all of these hold: every behavior inventory effect is
still present, the offloaded agent node's median tool-call count falls strictly, and its median
tokens fall strictly. Wall-clock is guarded within `regression_tolerance` but is not targeted.
Tool calls are counted from the main agent's `node_run_turns` rows of the node's runs
(`per_node[].tool_calls` in the measurements; a dispatched sub-agent's rows are marked and not
counted, REQ-PIPELINE-119); a side with no recorded count cannot be judged, so the hypothesis is
reverted rather than assumed to have improved.

### Rulebook guard R9

The blind evaluation judges the behavior inventory only (files written, git operations, pull
requests, declared outputs, human interaction, decision points). A node that declares no output
and only states rules other nodes are bound by (principles, prohibitions) contributes none of
those, so dropping or emptying it changes no observable effect and the evaluation cannot see the
loss. The metric-based rule cannot either: `rulebook_violations` feeds only the `rulebook`
category, so a `cost` or `offload` variant that removes such a node would otherwise be kept.

R9 closes that gap statically. When the rulebook declares an `R9.` line (the same gating as the
other numbered rules), every measured whole-target variant is compared with the session's
original target by `improver_rule_guard.rule_guard_violations`, and the result is recorded on
each run as `metrics.rule_guard_violations` (a list of `{rule, node, detail}`).

Rule identity is generic and names no target:

- rule-bearing: an `agent` node of the original that declares no output (no `outputs:` map, and a
  contract whose `output` is empty or unresolvable);
- its rule text: the node's inline `prompt` (or the text of its `prompt_file`), `instructions` and
  `additional_context` plus its node bundle's text. The bundle's `context.md` is read through
  the contract name; when its `node.yaml`
  names a `fragment` that resolves to a file in the workspace, that fragment text replaces the
  placeholder spliced at startup, otherwise the `context.md` text alone is the identity (the
  guard is self-contained and does not import the engine);
- carried: the whitespace-collapsed rule text is a substring of the resolved text of at least one
  node of the variant (the node itself included).

A violation reverts the variant whatever its category, before any category metric is consulted,
with the reason `R9 violated: rule text of <node> not carried onto the nodes it binds`. A
harnessed keep is confirmed on a whole-target run and that confirmation applies the same check,
so a harness or offload keep cannot bypass it; the harness measurement itself replaces nodes with
replay scripts and is never compared. The guard is the static half: a rule that is carried but
changes behavior is covered by the exercise checks (for example a conflict exercise that must be
routed to the shared resolver).

### Measurements, provenance and wall-clock

Every measured run records a `provenance` block (engine, pack and framework versions, AI CLI
version, the model each node was served, the pipeline content hash and the exercise name) next to
`metrics.wall_clock_seconds` for the run and per node. Each node's `per_node` entry also carries
`tool_calls` and `turns` (the main agent's recorded turns of the node's runs). Reports show the token and wall-clock
medians side by side, and a Provenance section taken from the baseline's first run, so a result
can be traced to what produced it.

### Attempt ledger and session spend

The session keeps an attempt ledger with one entry per live run: baseline (when not cached),
every hypothesis, harness before/after pair, whole-target confirmation, and the `propose` and
`evaluate` agents' own charges (kind `evaluate`, excluded from every median). Each entry holds run id, status, passed, provider-reported tokens (`null` when not
reported, never estimated), cost, wall-clock and, once known, the verdict -- reverted and
check-failing attempts included. A run that times out is recorded with whatever tokens the
database holds, after the runs of the same measurement that had already completed. The report ends its headline with `Session spend: N tokens across M live runs (K
failed/reverted)`, equal to the ledger sum, and the findings file's session record stores the
ledger and total; the `approved` or `rejected` record that follows the report keeps them.

The report also carries the budget lines described under [Token budget](#token-budget): the
budget and its source with the actual spend, the overshoot and the step that caused it (or
`Overshoot: none`), the unbounded steps (or `Unbounded steps: none`), and, after a refusal, the
`Budget stop:` reason with any spend charged after the stop. The findings session record gains
`exercises_hash`, `runs_per_variant`, `budget`, `unbounded_steps`, `budget_refusal`,
`target_not_measured` (only when that measurement was due and is missing) and `recorded_at`; a later session projects from them, and the `approved` or `rejected` record that
follows the report keeps them too.

The engine hands a script node `ARTALIZED_RUN_ID` but not `ARTALIZED_DB_PATH`: the state database is shared by every
workspace, so a server-run improver cannot read the `propose` and `evaluate` agents' own usage. Those two charges
(and the token budget they would count against) are then absent, and the report says `not charged` for them,
with a `Not charged:` line, instead of printing zero tokens. A run that holds the database (the engine's in-process tests)
charges them as described above. Under a server run that uncharged `propose` and `evaluate` spend
is outside both the budget projection and the derived budget.

### Offered versus used context

The engine records what each agent session was offered in the `node_run_offered_context` table
(one row per node run attempt; mirrored by the server's run-monitor schema). Sources per field:
built-in tools and MCP servers (with their tools) come from the backend's optional offered-context
report (Claude Code stream-json `system`/`init`); instruction files are known to the engine and are
best effort for ambient files (`instruction_files_best_effort`); `prefix_tokens` is the turn-0
measurement, derived as `turn0.input + cache_write + cache_read` (the derivation is stored in
`prefix_derivation`). A `null` column means unknown, never zero: a backend that reports nothing
(the mock binding included) leaves the offered fields null.

The prefix is also split into component columns on the same row: `prefix_assistant_base_tokens`,
`prefix_mcp_tool_schema_tokens`, `prefix_instruction_file_tokens`, `prefix_listing_tokens`,
`prefix_node_prompt_tokens` and `prefix_unattributed_tokens` (the part of the total no known
component accounts for). `prefix_derivation` is a JSON object naming the method of each figure
(`total`, `mcp_tool_schemas`, `instruction_files`, `listings`, `node_prompt`, and the assistant base when
attributed); a legacy row carries a plain string, read as `{"total": <string>}`. Labels:

- `measured:turn0.input+cache_write+cache_read`: taken from the first turn's usage.
- `estimated:chars/4`: characters of the exact text the engine holds, divided by four (no tokenizer
  for Claude models ships with the engine).
- `residual:total_minus_components`: the assistant base, only when every other component is known
  and the session is fresh.
- `reported_empty`: the backend's init event lists no skills or agents, so the listing is empty.
- `exact:none_loaded`: nothing of that kind was loaded.
- `unknown:<reason>`: not obtainable; the figure is `null`, never 0.

On `node_run_usage`, the `usage_*` columns are this invocation's own figures. For a resumed session
the tool's session-cumulative figures are kept in the `session_*` columns, and
`reported_cost_scope` (`own` or `session_cumulative`, null on legacy rows meaning own) states what
`reported_cost` holds; aggregates sum `reported_cost` only where the scope is `own` or null.

For each variant the improver aggregates its measurement runs per agent node into two lists:

- **Remove list**: the union of tools offered across the variant's runs minus every tool called in
  any of those runs. It is `unknown` when no run reported an offered set.
- **Administration list**: tool calls classified by the ordered rule table in `improver_admin.py`
  (first match wins): input reading, CLI discovery (tool search), worktree/branch handling, `gh`
  PR creation, other `gh`, `git`, progress files, feedback state, then CLI discovery in Bash.
  Everything else is task work. Each category keeps a count and a capped set of evidence calls.

Both lists flow through the `context` step's `usage_analysis` output into `propose`'s input and
into the closing report's "Offered vs used context" section (offered totals, remove list,
administration counts with one evidence call each). In `improve` mode a remove-list item may be
proposed as a `cost` change whose edit narrows the node's `tools:`; it is kept only by the normal
measure, evaluate and decide path, with no bypass. A non-empty administration list feeds the
`offload` category below, not only `cost`.

### Offload: moving administration work out of agent nodes

When an agent node's administration list is non-empty, `propose` considers `offload` first: the
administration an agent performs through tool calls (reading inputs, git state, progress files)
is deterministic work a `script` node does in one step. The proposal is a structured `offload`
edit rather than a free-form file change, applied to the scratch pipeline by
`improver_offload.apply_offload_edit`:

- `position: before` adds a script node ahead of the agent whose declared outputs feed new
  declared inputs of the agent (`agent_input`), and may rewrite the agent's prompt field so it
  uses those inputs instead of gathering them.
- `position: after` adds a script node that consumes a declared output of the agent.
- `rewire` updates the declared inputs of other nodes so the new node sits on the edge.
- `script_files` writes the script the new node runs next to the scratch pipeline.

The edit is validated before it is applied: the agent must exist, the script node id must be new,
and every reference must name a declared output. The proposal's `target_nodes` output lists the
agent and script node ids; `decide` uses the agent ids to find the node whose tool calls and
tokens must fall (see the keep rule above).

### Shared measurement module

`packs/artalized/nodes/pipeline-improver/scripts/run_measurement.py` (stdlib only) holds the
`run --run-id` worker command and run-row creation (the engine's internal `create-test-run`), `node_runs`/ledger usage reading with per-node wall-clock and
served model, and provenance collection. The improver and the token reduction benchmark both
import it, so the two never measure differently. It lives in the pack so the improver stays
self-contained once installed into a workspace.

### Review gate and apply-on-approval

`report` starts with a short summary for the person who decides: test runs passed, tokens, cost and
time of the baseline, the pipeline now and the pipeline with the proposed changes, and what an
approval does. It then renders the closing Markdown (hypothesis history, before/after medians, cumulative
diff) and records the session in the findings file *before* `gate` ever runs, so a findings
entry exists whatever the human reviewer decides -- even if the run is cancelled at the gate.

`gate` is a `review` node (see [`doc/nodes/review.md`](nodes/review.md)) over `report`'s output.
Approving forwards the report downstream unchanged, to `apply`. Rejecting re-runs `report`
directly with the human's feedback in `$ARTALIZED_ADDITIONAL_CONTEXT`; `report` detects that
environment variable, records `review: rejected` in both the session state and the findings
file, and outputs `"Rejected: the target is unchanged. Approve to close the session."` -- so the
*next* approval, on that revised output, closes the run through `apply` without the target ever
being touched. `apply` copies the scratch pipeline over the live target -- and re-validates the
result with `artalized-engine review` -- only when the session's own recorded decision is
`approved`; a `rejected` session leaves the target untouched on `apply` either way. Findings are
saved on both the `approved` and `rejected` paths.

For a pack target `apply` never overwrites the target file. A target with a `provenance:` block is
routed to its backport handler (see below), with the installed text to the approved scratch text as
the diff. A pack target without `provenance:` records the approved diff in the findings file, and the
report says so before the gate: `not applied: no generator or backport route`, with `apply` output
`applied: "false"`.

## Improving a generated pipeline: provenance and backport

A pipeline produced by a generator is regenerated from its sources, so an improvement the
improver applies to the generated YAML is overwritten on the next regeneration. A target declares
where it came from in a top-level `provenance:` block, and `apply` then hands every approved change
to the backport handler the block names. The improver stays generator-agnostic: it only reads the
block, runs the handler pipeline and, when one is declared, the `regenerate` command. It never
embeds generator-specific logic (`pipeline/tests/test_pipeline_improver_genericity.py` guards it).

### The `provenance:` block

```yaml
pipeline:
  id: my-generated-pipeline
  pack: artalized/my-pack          # UI pack badge; unrelated to provenance
  provenance:
    generator: my-generator         # free text; never interpreted
    sources:                        # at least one source reference
      - sources/workflow.manifest.json
    backport_handler: my-pack:my-backport   # bare or <pack>:<id>
    regenerate: python regenerate.py        # optional; stdout is the regenerated pipeline
    config:                                 # optional; setting values the pipeline was generated against
      implement.review_enabled: "false"     # dotted setting key to flattened string value
```

The optional `config:` mapping records the workspace setting values the generator resolved at build
time (dotted setting key to its flattened string value; an empty string is a valid value). It is
independent of `manifest` and `build_identity`. It records what the pack was generated against; the
generator refuses a workspace whose config differs from the one recorded at the last deploy
before it generates anything.

The `pack:` field keeps its meaning unchanged: it is the namespaced UI badge, not generator
provenance. The block is optional; a pipeline without one is applied directly as before.

At startup the engine resolves `backport_handler` through the same pack-layer resolver a
`pipeline` node uses and refuses to start the pipeline -- naming every layer searched -- when the
handler does not exist, or does not declare the backport contract below. A handler whose pack is not present in the workspace at all
only produces a startup warning: the handler is metadata a backport reads when it runs, so a pipeline
whose handler lives in a pack developed in its own repository (a generated pack's handler in a companion pack) still starts in a workspace that never checked that pack out, and
the backport itself fails loudly when it cannot resolve the handler. The pipeline schema and its
deployed `.artalized/schemas/` copy declare the block identically.

### The backport contract

| Direction | Name | Meaning |
| --- | --- | --- |
| input | `diff` | The approved change as a unified diff of the generated pipeline (12 lines of context, so a handler can attribute a change to its node). |
| input | `findings_entry` | JSON: `pipeline_id`, the target's `provenance` block and its findings entry. |
| output | `source_changes` | JSON describing what goes upstream. Optional keys: `patch_file` and `feedback_item` (workspace-relative paths of the patch and the item tracking it), `changes`, `fragment_format_gap`. |
| output | `overlay` | The local overlay that keeps the improvement until the upstream change lands (empty when none). |
| output | `status` | `backported`, `overlay-only` or `inexpressible`. |

A handler may also declare an optional `regenerated_pipeline` output holding the regenerated YAML.

### What `apply` does with a provenance-bearing target

1. The reviewer-approved pipeline is written to the target and re-validated, exactly as for a
   target without provenance. For a pack target nothing is written to the installed file: the
   handler receives the installed text to approved scratch text as its diff.
2. The handler pipeline runs as a hermetic test run in an isolated database (the engine's internal
   `create-test-run`, then the `run --run-id` worker -- the same capability grant `apply`
   already holds) and its declared outputs are read back.
3. The target is regenerated through its declared provenance: the `regenerate` command when given,
   else the handler's `regenerated_pipeline` output. When the handler emitted a patch, its absolute
   path reaches the command as `ARTALIZED_BACKPORT_SOURCE_PATCH`, so the command can verify the
   unpatched sources plus that patch -- the sources alone can never reproduce a content
   improvement. The result is compared with the improved pipeline after canonical YAML
   normalization.
4. The outcome is appended to `targets.<hash>.backports` in the findings file.

A backport record carries `status` (`backported`, `overlay-only`, `inexpressible` or `failed`),
`regeneration` (`matched`, `mismatch`, `unverified` when provenance offers no way to regenerate,
or `not-applicable`), the `overlay`, the `source_changes`, the `upstream_reference` that will
replace the overlay, `fragment_format_gap` and a `reason`.

Only a `matched` regeneration is recorded as `backported` or `overlay-only`. A regeneration mismatch, an
`unverified` regeneration (no regenerated pipeline to compare, so nothing shows the carried change is read
back), a handler that cannot run, or an unknown status is recorded as `failed`.
The improved pipeline stays written either way -- it is what the reviewer approved -- so the loss
on the next regeneration is visible instead of silent. An `inexpressible` result is recorded with
`fragment_format_gap: true` and the handler's reasons as its `reason`: the fragment format cannot carry that change.

## Skill baselines

`skill-to-pipeline` (`packs/artalized/pipelines/skill-to-pipeline.yaml`) is the caller that supplies a
`baseline_pipeline` made from a skill. It generates the target with the pipeline generator, places the
caller's exercises file beside it, synthesizes a baseline of shape start -> agent whose single agent node
runs the skill's `SKILL.md` (same model tier as the generated pipeline's agent nodes, or the highest of
them; no tool restriction; the generated pipeline's declared inputs; the skill's content hash in the YAML,
so the baseline cache key above reuses a cached baseline only while skill, tier and exercises are
unchanged), and runs this improver with both. The baseline node is told the directory its skill was staged
in, so relative paths in `SKILL.md` resolve. The baseline's cost is this pipeline's baseline record; its
report reads the findings file once and never re-runs the improver. The vetted pipeline's figures are the
measurement of exactly the file on disk: the unmodified target's, or an applied hypothesis's. A reverted or
rejected variant never supplies them, and a side that was not measured (a budget refusal, say) is reported
as not measured, with the reason the session recorded, the stop reason and no cost verdict. An interactive
node of any type counts as supervision, so an interactive script backs both supervision and determinism. A model that cannot be ranked against the
tiers (a project alias, or a node declaring none) is named in the report. The exercises file may hold only
pipeline-agnostic checks (run status, files, git state, `gh` calls): a check naming a node, or an exercise
declaring a `branch`, is refused at startup, because the node-less baseline could never pass it. An `iteration_cap`,
`runs_per_variant` or `token_budget` this improver would refuse is refused there too, by the same parser
(`pipeline-edit-common/scripts/improver_inputs.py`). A blank
`token_budget` is refused there too, before the generator dialogue, unless an earlier vetting of the same
skill and exercises lets this improver derive one; that includes a mock run, because a script node is not
told its binding. This pipeline declares a top-level
`applied` output so a calling pipeline can wait for it.
