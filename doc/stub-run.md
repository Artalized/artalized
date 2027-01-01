# Stubbed Runs and the Coverage Artifact

A stubbed run drives the pipeline engine's real node dispatch — routing, fan-out, merge,
activation, all untouched — while every `script`, `agent`, and `agent_router`
node body is replaced by its declared outputs, once per statically-enumerated declared branch
point. It answers a question neither static validation nor a real end-to-end run answers on
its own: **does the whole graph execute to the right terminal on every declared branch, and do
the mock workflows it ships actually run?**

This is REQ-PIPELINE-071. It supersedes REQ-PIPELINE-054 ("Headless pipeline contract
simulation"), which was never implemented — see [Distinct from three other
layers](#distinct-from-three-other-layers) below for exactly how.

---

## What it proves, and what it does not

A green stubbed run certifies **graph behavior only, never node behavior**. It proves:

- Every declared branch point (an `agent_router` node's branch keys, a routing `script`
  node's `outputs:` channels, a deterministic edge condition's two
  outcomes, a `retry:`-declaring node's two outcomes — see below) is reachable and, when forced,
  drives the run to its expected terminal node.
- A shipped mock workflow (the scenario a pack's `mock` binding profile points an `agent` node
  at) actually runs — a mock workflow calling an MCP tool incorrectly is a stub-run failure,
  not a silent pass.
- A dynamic `fan-out` node's declared `stub_arity` (see below) actually drives that many
  branch instances.

It does **not** prove a node's real body works: no LLM call, no script subprocess, and no
filesystem or network side effect happens for a node with no shipped mock (its output is a
typed placeholder, synthesized from its declared schema). That is
REQ-PIPELINE-052's job — the headless
engine-runtime end-to-end, which runs real bodies with real side effects along one path.

---

## Running it

**CLI:**

```bash
# Drive a full stubbed run of one pipeline.
artalized-engine stub-run <pipeline.yaml> --workspace <workspace> [--format human|json]

# Generate/reconcile the pipeline's coverage artifact (static, no execution).
artalized-engine stub-coverage-generate <pipeline.yaml> --workspace <workspace> [--format human|json] [--output <path>]
```

Exit code reflects the result: `stub-run` exits non-zero when any enumerated path fails its
terminal-node assertion, so it doubles as a CI gate; `stub-coverage-generate` exits 0 whenever
the pipeline itself is valid (a stale artifact is a reported finding, never a failure).

**Server API:** the `stub_run_pipeline` WebSocket verb reaches the same mode over the network,
on the same terms as `review_pipeline` — a `{workspace, pipeline_config}` request, a canonical
JSON report in response. See [`doc/public-addon-api.md`](public-addon-api.md).

**Implicit triggers**, all best-effort and never blocking the action they attach to:

| Trigger | What runs | Writes the artifact? |
| --- | --- | --- |
| Opening a pipeline (`pipeline.read`) | A stubbed run; failures/warnings ride along in the response's `stub_run_warning` field | No — read-only |
| Saving a pipeline (`pipeline.write`) | A stubbed run, plus artifact reconcile | Yes |
| Installing/importing a pack | Artifact reconcile for every pipeline the pack ships | Yes |

**CI enumeration:** `pipeline/tests/test_stub_run_shipped_pipelines.py` discovers every shipped
pipeline (packs + `demo/pipelines/*.yaml`) by globbing the tree — never a hand-maintained list
— and asserts each one stub-runs clean within a per-pipeline speed budget.

**Where its state lives:** each enumerated path writes to its own single-use SQLite file, deleted
when the path ends. The file is placed in `/dev/shm` when that directory exists and is writable, so
a busy disk does not slow a stubbed run down; elsewhere it goes to the platform's temp directory.

---

## The coverage artifact

`<pipeline>.stub-coverage.json` is a pure test input, not pack or demo content, so its committed
copy lives under `pipeline/tests/stub_coverage_artifacts/` — `packs/<pack>/<stem>.stub-coverage.json`
for a shipped pack pipeline, `demo/<relative path>.stub-coverage.json` for a demo scenario
pipeline — resolved by `pipeline/tests/_stub_coverage_artifacts.py`, never inside an installable
pack directory or `demo/pipelines/` itself (a `.yaml`/`.yml` sidecar there would in any case be
swept up by pack deployment as if it were its own standalone pipeline; `.json` avoids that, but
the artifact does not belong there regardless). Regenerating it in place uses
`stub-coverage-generate`'s `--output` flag to write straight to the relocated path; the default
write location (beside the pipeline YAML) is unchanged. It records, for every enumerated path,
the node/value the path forces and the terminal node it is expected to reach:

This is the actual committed
`pipeline/tests/stub_coverage_artifacts/packs/reference/example-agent-router.stub-coverage.json`:

```json
{
  "fanout_overrides": {},
  "non_derivable_fanouts": [],
  "paths": {
    "gate=approved": {
      "expected_terminals": ["approved"],
      "forced_node": "gate",
      "forced_value": "approved"
    },
    "gate=rejected": {
      "expected_terminals": ["rejected"],
      "forced_node": "gate",
      "forced_value": "rejected"
    }
  },
  "pipeline": "example-agent-router"
}
```

It is generated by a **deterministic Python script** (`stub_coverage.py`), never an agent or a
workflow: every branch point in the shipped corpus declares its selecting value literally (a
`map:` entry, an agent_router branch key), so there is nothing to infer, and inference would add
non-determinism this artifact cannot afford. Generation is entirely static — no pipeline
execution — and the path set is **always derived from the pipeline itself**, never read back
from the artifact: a stale artifact cannot make a broken pipeline look covered, because nothing
ever trusts the artifact's own content as truth.

**Reconcile is diff-and-report, not merge.** Re-running the generator against an existing
artifact always overwrites it with the fresh derivation (the pipeline is the one authoritative
source), while reporting what changed:

- **added** — a path the pipeline now reaches that the old artifact did not record.
- **removed** — a path the old artifact recorded whose forced node/value still exist, but
  nothing currently reaches it.
- **stale-override** — a path whose forced node or branch value no longer exists in the
  pipeline at all (a rename or deletion), called out distinctly from a plain "removed" rather
  than silently disappearing.

`pipeline/tests/test_stub_coverage_artifacts_up_to_date.py` keeps every committed artifact
honest over time: it reconciles each one against a fresh generation on every CI run and fails
on any diff, so a pipeline edited without regenerating its artifact is caught immediately
rather than shipping a quietly stale record.

---

## Deterministic edge conditions and bounded retry as branch points

Both REQ-EXTENSION-026 constructs are declared branch points path enumeration knows about
(`pipeline/artalized_pipeline/stub_paths.py::_decision_points`), on the same terms as an `agent_router`
node's branch keys or a routing `script` node's `outputs:` channels:

- **A deterministic edge condition's producer** contributes its two outcomes, `true` and `false`
  — forcing `false` exercises the branch-suppression path (the condition's consumer sees no live
  producer through that edge), forcing `true` exercises the ordinary pass-through.
- **A node declaring a `retry:` block** contributes `retry-taken` and `retry-exhausted` —
  additive, not exclusive, with the checks above: a routing node can also declare a `retry:`
  block, contributing both sets of outcomes for the same node. `simulate_terminals` never reads
  a `retry:` node's forced value as a routing decision (a retry loops back to an ancestor; it
  never selects among this node's own downstream edges), so forcing either retry outcome
  deliberately predicts the *same* terminal — this is decision coverage over the retry's own two
  outcomes, not a walk of every attempt up to the bound.

Forcing either outcome steers the node's synthesized stub output to satisfy or violate the
`retry.when`/edge-condition comparison (`retry_when_steering.apply_forced_retry_when_value`, and its
`engine.py` counterpart for a `pipeline`-type retry node's nested output), the same
schema-steering mechanism a routing `script` node's forced exit code already uses — no pipeline
execution actually retries or re-enters a region during path enumeration or coverage generation.

---

## Dynamic fan-out: `stub_arity`

A dynamic `fan-out` node resolves its real branch count entirely from its upstream node's
output at runtime — a stubbed run has no real output to read. Declare the branch count a stub
run should exercise:

```yaml
regions:
  type: fan-out
  dynamic: true
  stub_arity: 3     # stub-run-only; has no effect on a real run
  input:
    upstream_output: "${nodes.producer.output}"
```

`stub_arity` is consulted only by path enumeration and the coverage generator; a real run still
resolves N from the upstream output exactly as before. A dynamic fan-out with no `stub_arity`
still runs correctly in production — the stub-run tooling simply reports it as
**non-derivable** rather than defaulting to an invented number, both in the CLI/API report and
in the coverage artifact's `non_derivable_fanouts` list. See [`doc/nodes/fan-out.md`](nodes/fan-out.md).

---

## Distinct from three other layers

| Layer | What it checks | Executes anything? |
| --- | --- | --- |
| Startup validation (`validate_pipeline_startup`) | Static wiring: every reference resolves, every type matches, the graph is a DAG | No |
| REQ-PIPELINE-054 (superseded, never implemented) | Value-flow simulation along one deterministic path | No |
| **REQ-PIPELINE-071 (this)** | Every declared branch reaches its expected terminal; shipped mocks actually run | Yes — stubbed bodies, real dispatch |
| REQ-PIPELINE-052 | One path, real node bodies, real side effects | Yes — fully real |

Startup validation catches a reference that can never resolve. REQ-PIPELINE-054's static
simulation (never implemented, superseded by this requirement) would have caught the same
class of thing one level up — value-flow consistency — without needing a broken second branch
or a broken mock to ever run. This requirement is the only one of the four that walks *every*
declared branch and actually *executes* the substitutes, which is what catches a broken mock
workflow or a broken second branch that both of the static layers structurally cannot see.
REQ-PIPELINE-052 is the only one that ever runs a real body — a green stubbed run says nothing
about whether a node's real implementation is correct, only that the graph around it is wired
right and reachable everywhere it claims to be.

## Relation to exercises

A pipeline's [named exercises](exercises.md) use this document's path ids (`<decision_node>=<value>`)
to say which branch a run must take, and the engine checks that the declared branch is one this
enumeration produces. The difference is what runs: the stub run substitutes node bodies to prove
every branch is wired and reachable, while an exercise runs the real nodes (or the mock binding's
scripted agents) against a git workspace and checks what they produced.
