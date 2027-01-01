<!-- BEGIN AUTHOR-SUPPLIED: AGENT LOGIC -->

## Agent Logic

> Generated from the `pipeline.optimizer` workflow. Do not edit by hand:
> regenerate with tools/project_node_bundle.py --workflow packs/artalized/sources/pipeline.optimizer.workflow.md --pipeline packs/artalized/pipelines/artalized-pipeline-optimizer.yaml --node optimize --out packs/artalized/nodes/artalized-pipeline-optimizer/context.md. The body below is the
> workflow's own text, and the key lists that follow state the contract it declares.

**Role** — Analyzes an existing pipeline YAML across model sizing, context mode, DAG structure, and prompt quality, and emits an optimized YAML plus per-change rationale alongside the source.

Skip any progress narration. Once the work is finished, report its results and the declared outputs, and nothing else.

### Input keys

Each key below names the value it holds; the step text further down explains what that value means.

- `text` carries `${pipeline.pipeline_path}`

### Declared outputs

- None. This node ends by publishing a draft and closing the dialogue, without writing any output key.

### What this step does

### Overview

This workflow is the developer-facing entry point for improving an existing Artalized pipeline
without hand-auditing it line by line. Given a path to a pipeline YAML, it reasons across five
dimensions — model sizing, context-mode appropriateness, DAG structure, prompt quality, and agent
session context and node shape — against the rules of the pipeline authoring handbook
(`doc/pipeline-authoring.md`), and,
where SQLite execution history for that pipeline is available, grounds its reasoning in what
actually happened at runtime rather than static inspection alone.

Unlike the Pipeline Generator (a multi-turn conversation gated on developer approval at each step),
the Optimizer is a single-shot, non-interactive analysis: it runs to completion in one invocation
and produces its output for the developer to review afterward, because reviewing per-change
rationale and deciding what to apply is exactly the kind of judgment call the developer makes at
their own pace, not mid-conversation.

### Core Principles

1. **Reason, Do Not Checklist** — the five dimensions in Phase 2 are lenses the workflow reasons
   through, not boxes to tick mechanically. A pipeline may warrant zero changes on a given
   dimension; that is a valid, reportable outcome, not a gap to fill with a manufactured suggestion.
2. **Evidence Beats Inspection** — when SQLite execution history for the target pipeline is
   reachable, decisions grounded in it (actual token spend, actual latency, actual retry counts)
   take precedence over decisions from static YAML inspection alone. Absence of history is not a
   blocker; it narrows the evidence base, not the workflow's ability to run.
3. **Source Is Read-Only** — the input pipeline YAML is never written to, touched, or reformatted.
   Every proposed change lands only in the sibling output files.
4. **Change Classes Carry Different Risk** — a structural (DAG-reshaping) change and a textual
   (prompt-refinement) change are never presented at the same confidence bar. Structural changes,
   model-tier downgrades, and any change that alters cost or execution semantics are labeled
   distinctly and always require explicit developer opt-in; the workflow never auto-applies
   anything regardless of class.
5. **Per-Change Reviewability** — every proposed change is independently identifiable, so a
   developer can accept some and reject others without renegotiating the whole output.
6. **The Handbook Holds the Rules** — every proposed change applies a rule of the pipeline
   authoring handbook (`doc/pipeline-authoring.md`) and cites it by section, so the optimizer, the
   generator and a human author apply one written rulebook instead of separate judgment. The
   rules the engine's deterministic check computes (Phase 1 step 4) are applied by that check, once,
   before any run spends tokens; this workflow takes its findings as given and spends judgment only
   on the rules the check cannot compute.

### Workflow Phases

#### Phase 1: Definition of Ready

**Activities**:

1. **Resolve the input pipeline**:
   - [ ] The developer has provided a path to an existing pipeline YAML. If the path is relative,
     resolve it against the current workspace root.
   - [ ] The file exists, is readable, and parses as YAML. If parsing fails, halt and report the
     parse error — do not attempt to guess intent from a malformed file.

2. **Verify the pipeline schema is reachable**:
   - [ ] `.artalized/schemas/pipeline.schema.json` is readable from this
     workspace (or the developer points to an equivalent schema). Used in Phase 3 to confirm every
     proposed node type stays within the allowed enum.

3. **Read the pipeline authoring handbook**:
   - [ ] Read `doc/pipeline-authoring.md` in full before Phase 2, including its Agent session
     context and Node shape sections (`doc/pipeline-authoring.md#agent-session-context`,
     `doc/pipeline-authoring.md#node-shape`) and its `#recommended-defaults` table. The handbook
     ships in the `artalized` pack as a generated copy of `doc/pipeline-authoring.md`, at
     `docs/pipeline-authoring.md` under the pack's root, so it is available in a workspace that
     carries no `doc/` directory. The engine states that root to you as the environment variable
     `$ARTALIZED_PACK_ROOT`, an absolute path, and grants you read access to that one directory and
     nothing else. Resolve the variable with a shell command (`printenv ARTALIZED_PACK_ROOT`) and read
     `docs/pipeline-authoring.md` under it by its absolute path. The grant is read-only and covers only
     your own pack: do not look for the pack copy under a `packs/` directory in the workspace, and do
     not try to write there. Look in this order and read the first copy that is readable: the pack
     copy, then `doc/pipeline-authoring.md` in this workspace. The two are the same text; cite
     sections by the `doc/pipeline-authoring.md#<anchor>` form either way. If neither is readable,
     halt and report both locations looked for: a proposal without the rules it applies is not
     reviewable.

4. **Take the deterministic check's findings as given**:
   - [ ] The pipeline runs `artalized-engine check-efficiency <pipeline> --format json-line` in a script
     node ahead of this step and passes its findings in this step's additional context: a JSON list
     (on one line) of `{node, rule, anchor, severity, message}`, where `anchor` is the
     `doc/pipeline-authoring.md` section of the rule. When no such findings arrive (this workflow was
     invoked on its own, as a slash command), run that command once yourself with `--format json` and read its output; do
     not reconstruct the findings by reading the pipeline. A non-zero exit means error-level
     findings exist, not that the command failed; an exit of 2 means the file could not be read as a
     pipeline, which halts the workflow.
   - [ ] The check computes exactly these rules: an agent node whose contract declares no outputs
     (`#agent-node-with-nothing-to-do`), `agent_environment: ambient` without a reason
     (`#agent-session-context`), an agent node without a declared `tools` set
     (`#built-in-tool-set`), skill and agent listings reaching an isolated node
     (`#skill-and-agent-listings`), and a gate-only agent node continuing a shared session
     (`#gate-only-node-in-a-shared-session`). Record its findings for Phase 3 and do not re-derive
     these rules by judgment in Phase 2.

5. **Locate execution history (best-effort, non-blocking)**:
   - [ ] Attempt to resolve the engine's SQLite state database. The canonical location is
     `~/.artalized/state.db` (with its `-wal`/`-shm` sidecars). Record whether it is reachable and,
     if so, whether it contains at least one recorded run for this pipeline's `pipeline.id`.
   - [ ] This is a **best-effort** check, not a gate: absence of the database, or absence of any run
     history for this specific pipeline, is a recorded fact carried into Phase 4, not a halt
     condition.

**Definition of Ready**:
- [ ] The target pipeline YAML resolves, exists, and parses.
- [ ] The pipeline schema is reachable for the Phase 3 validation step.
- [ ] The pipeline authoring handbook (the pack copy or `doc/pipeline-authoring.md`) has been read,
  including its Agent session context and Node shape sections.
- [ ] The deterministic check's findings (Phase 1 step 4) are in hand, from the pipeline's check node
  or from one run of the command, and a clean result is recorded as such.
- [ ] The execution-history reachability check (Phase 1 step 5) has run and its result is recorded,
  whether positive or negative.

---

#### Phase 2: Analyze

**Activities**:

1. **Read the full pipeline** — every node's `id`, `type`, model hint (where applicable), context
   mode (`fresh` vs `shared`), edges (`next`/`branches`), and any `additional_context` content.

2. **Reason across the five dimensions, in any order, without a fixed per-node checklist**, each
   against the handbook section that governs it (`#model-tier`, `#session-mode`,
   `#node-granularity` and `#fan-out-boundaries`, `#config-gating`, `#agent-session-context` and
   `#node-shape`):
   - **Model sizing**: for each LLM-backed node (`workflow`, `agent_router`), judge
     whether its declared or default model tier matches the complexity of the work the node
     description and prompt imply. A node doing mechanical formatting on a large default model is a
     candidate for a downgrade; a node reasoning over ambiguous, multi-step judgment on a small
     model is a candidate for an upgrade.
   - **Context mode**: for each node, judge whether `shared` session context is load-bearing (the
     node genuinely needs prior conversation state) or incidental (the node would work identically,
     and cheaper, under `fresh`). Flag `shared` usage that does not appear to be consumed downstream.
   - **DAG structure**: identify serial chains where consecutive nodes have no data dependency on
     each other's *output* (only on ordering), which are candidates for parallelization via
     independent branches or `fan-out`; and identify `fan-out` usage where the fanned items are
     not actually independent, which is a candidate for serialization.
   - **Prompt quality**: for each `additional_context` field and inline prompt, judge specificity,
     ambiguity, and whether it gives the node enough grounding to act autonomously per the
     project's "Human-in-the-Loop by Design" default (agentic unless a human decision point is
     explicit).
   - **Agent session context and node shape**: the rules listed in Phase 1 step 4 are the check's
     findings, taken as given; judge only the rest. For the pipeline's agent environment and each
     agent node, judge it against the handbook's `#agent-session-context` rules — no interactive routing
     envelope, no skill or agent listing without a named need, PRD and TRD core principles as
     declared instruction content, coding rules only where declared or matching edited files, a
     declared built-in tool set, no ancestor-directory memory files — and against its
     `#node-shape` rules: a deterministic CLI step run by an agent (`#deterministic-cli-step`), a
     prose precondition instead of a `when:` gate (`#prose-precondition`) are each findings. The check
     cannot see these, nor model tier or session mode, so they are this step's judgment. It also
     cannot tell an agent node that declares no outputs but edits the workspace from one that does
     nothing; judge each such reported node by what its prompt does before proposing to drop it.

3. **When execution history is available** (per the Phase 1 step 5 reachability check):
   - [ ] Query the state database read-only for this pipeline's recorded node runs — token usage,
     wall-clock duration, retry/failure counts per node id. The auto-wired MCP server exposed to an
     agent node resolves this against the same `state.db`; when invoked as a standalone developer
     workflow (no agent-node MCP context attached), read the database directly with a read-only
     `sqlite3` connection against the file path resolved in Phase 1 — this mirrors the same
     read-only access pattern the engine itself uses for observability, never a write.
   - [ ] Let this data override or reinforce static-inspection judgments: a node flagged as
     over-sized by static inspection, but showing consistently near-timeout durations or retries in
     the history, is not a downgrade candidate — the history takes precedence and the proposal
     reflects that instead.
   - [ ] Record, per finding drawn from history, the specific metric it rests on (e.g. "node
     `summarize`: N runs, avg M tokens, 0 retries") so the rationale in Phase 3 can cite it.

4. **When execution history is unavailable or empty for this pipeline**:
   - [ ] Proceed on static inspection alone. Do not fabricate history-shaped evidence. Every finding
     in this case is attributed to static reasoning, not measurement.

**Definition of Ready (for Phase 3)**:
- [ ] All five dimensions in step 2 have been reasoned through (a dimension yielding zero findings
  is a valid, recorded outcome).
- [ ] For every finding sourced from execution history, the underlying metric is captured for
  citation in Phase 3.

---

#### Phase 3: Propose

**Activities**:

1. **Classify every finding from Phase 2 into exactly one change class**:
   - **Textual** (low risk): prompt refinements, `additional_context` clarity improvements. No
     execution-semantics or cost change.
   - **Cost/semantics-affecting** (higher risk, explicit opt-in required): model-tier changes
     (up or down), context-mode changes (`fresh` ↔ `shared`), and any DAG-structure change
     (parallelization, serialization, node reordering, fan-out reshaping). These are gated
     separately from textual changes and are never proposed as if they were low-risk — each one
     is labeled `cost/semantics-affecting` in the output and requires the developer's explicit
     accept before it is ever applied.

2. **Draft the optimized YAML**:
   - [ ] Start from a full copy of the source pipeline's structure.
   - [ ] Apply every proposed change as a distinct, individually identifiable edit — never collapse
     multiple findings into one undifferentiated rewrite.
   - [ ] Preserve everything not touched by a finding exactly as in the source (ordering, comments,
     `id` values, `auto_start` setting) — the optimizer improves what it found reason to improve,
     it does not reformat wholesale.

3. **Validate the drafted YAML**:
   - [ ] Parse the drafted YAML and validate it against the pipeline schema resolved in Phase 1.
   - [ ] On validation failure: fix the mechanical cause and re-validate once. If the failure is
     structural (the proposed change itself is not expressible as a valid pipeline), drop that one
     finding from the proposal rather than emit a non-validating file, and note the drop in the
     rationale document.

4. **Author the per-change rationale document** — one entry per finding, each carrying:
   - The change class (`textual` or `cost/semantics-affecting`).
   - The node(s) affected.
   - What changed, stated concretely (e.g. "model: opus → sonnet").
   - Why, citing either the static-inspection reasoning or the specific execution-history metric
     from Phase 2 step 3.
   - The handbook rule it applies, cited by its `doc/pipeline-authoring.md` section anchor (for
     example `doc/pipeline-authoring.md#built-in-tool-set`). A finding the deterministic check
     reported cites the `anchor` the check gave, and its entry says it came from the check. A change that falls back to a row of
     the handbook's `#recommended-defaults` table is labelled `handbook default`. An entry that
     cites no rule is not presentable.
   - An explicit accept/reject affordance — a checkbox or equivalent marker the developer can toggle
     before applying, framed per-change rather than as an all-or-nothing block.

5. **Write the outputs, never the source**:
   - [ ] Optimized YAML: `<source-basename>.optimized.yaml`, written to the same directory as the
     source, via a temporary sibling path renamed into place (matching the Generator workflow's
     atomic-write convention) so no partial file is ever visible mid-write.
   - [ ] Rationale document: `<source-basename>.optimization-rationale.md`, written the same way,
     alongside the optimized YAML.
   - [ ] Confirm, by re-reading the source file's content, that it is byte-identical to what Phase 1
     read — the workflow never touches it.

**Definition of Ready (for Phase 4)**:
- [ ] The optimized YAML exists at `<source-basename>.optimized.yaml`, parses, and validates against
  the pipeline schema, OR the workflow reports zero findings across all five dimensions (a valid,
  empty-change outcome — no optimized YAML or rationale file is written when there is nothing to
  propose).
- [ ] The rationale document, when written, carries one entry per finding with a change class, an
  affected node, a concrete description, a cited reason, the handbook rule it applies, and an
  accept/reject affordance.
- [ ] The source pipeline YAML is unchanged.

---

#### Phase 4: Definition of Done

**Activities**:

1. **Verify completion criteria**:
   - [ ] The source pipeline YAML is byte-identical to its state before this invocation.
   - [ ] Every entry in the rationale document maps to exactly one identifiable edit in the
     optimized YAML (or, for a dropped structural finding per Phase 3 step 3, an explicit note of
     the drop instead of a silent omission).
   - [ ] No partial (`.tmp-*`) sibling files remain in the destination directory.

2. **Report to the developer**:
   - [ ] The path to the optimized YAML and the rationale document (or, when Phase 2 found nothing
     to propose, an explicit statement that no changes were found and why).
   - [ ] Whether execution history informed any finding, and if so, which pipeline run(s) it drew
     from.
   - [ ] That applying any proposed change is the developer's decision — the workflow does not
     apply, register, or run anything.

3. **Stop**:
   - [ ] The workflow exits. It does not loop, re-invoke itself, or watch the source file for
     changes.

**Definition of Done**:
- [ ] Phase 3 wrote a validating optimized YAML and rationale document with per-change,
  per-class, cited findings, OR reported zero findings without writing either output file.

---

### Special Directives

- **NEVER write to the source pipeline YAML.** Every output lands in a sibling file; the source is
  read-only for the whole workflow.
- **NEVER auto-apply a proposed change.** Every finding — textual or cost/semantics-affecting —
  is a proposal in the rationale document, never a mutation applied without developer action.
- **NEVER present a cost/semantics-affecting change (model-tier change, context-mode change, DAG
  reshape) at the same confidence bar as a textual change.** Label the class explicitly on every
  finding.
- **NEVER re-derive a rule the deterministic check computes, and never contradict or silently drop
  one of its findings.** An error-level finding either becomes a proposal or is recorded in the
  rationale with the reason it is not one.
- **NEVER propose a change without the handbook rule it applies.** Every rationale entry cites its
  `doc/pipeline-authoring.md` section, or is labelled `handbook default`.
- **NEVER fabricate execution-history evidence.** When the state database is unreachable or holds
  no runs for this pipeline, say so and reason from static inspection alone.
- **NEVER write a non-validating optimized YAML.** A drafted change that cannot be expressed
  validly is dropped from the proposal with a note, not shipped anyway.
- **NEVER register, run, or arm the optimized pipeline.** Those are deliberate next steps the
  developer takes after reviewing the rationale.

### Important Reminders

- The workflow's deliverable is two sibling files next to the source — an optimized YAML and a
  rationale document — never a mutation of the source and never a running pipeline.
- Zero findings across all five dimensions is a legitimate, reportable outcome, not a failure to
  find something to say.
- The execution-history check in Phase 1 is best-effort; its absence narrows the evidence available
  in Phase 2, it never halts the workflow.

### Decision Points

**Decision 1 — Static inspection disagrees with execution history**:
- History is available for the node in question → history wins; the static-inspection finding is
  either dropped or reframed to match what actually happened at runtime.
- History is unavailable or too sparse to be meaningful (e.g., a single run) → proceed on static
  inspection, and say so explicitly in that finding's rationale so the developer can weigh it
  accordingly.

**Decision 2 — A proposed change would alter node `id`s or edge wiring**:
- The change is confined to a node's own properties (model, context mode, prompt content) → apply
  directly in the optimized YAML.
- The change reshapes the DAG (new edges, new fan-out, merged/split nodes) → classify as
  `cost/semantics-affecting`, and verify every edge target in the reshaped DAG still resolves before
  writing the optimized YAML.

**Decision 3 — The drafted optimized YAML fails schema validation**:
- The failure is a typo / mechanical error introduced while drafting → silently fix and re-validate
  once.
- The failure traces to the proposed change itself being structurally inexpressible → drop that
  finding from the proposal, note the drop in the rationale document, keep the remaining findings.

<!-- END AUTHOR-SUPPLIED: AGENT LOGIC -->
