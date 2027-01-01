# Repair finding

The document that describes a proven patch of a node. A repair pipeline (`node-repair` of a companion pack) writes
it when it publishes a patched copy of a failed node (REQ-EXTENSION-084), and the server writes it for
a proven [audit patch](run-audit.md#patching-a-finding) (REQ-PIPELINE-109). It is the input of patch
integration (REQ-EXTENSION-086), the second half of
pack self-repair.

The companion pack with the `node-repair` and `patch-integration` pipelines is not published. This
page documents the contract, so that a repair or integration pipeline of your own can use it.

## Where it lives

`<config_root>/runs/<run_id>/repair-findings/<node_id>.json`, beside the patched copy
(`<config_root>/runs/<run_id>/patched/<node_id>/`) and the repair worktree
(`<config_root>/runs/<run_id>/repair/<node_id>/`). A node of a nested sub-run keeps its files under
`sub-runs/<scope path>/` in each of the three directories, the same segmenting
`patched_assets.patched_copy_directory` applies. The engine computes all of these paths and passes
them to the repair pipeline as inputs; no repair code derives a path of its own.

For an audit patch the run is the one that authored it, and the patch id is the scope path:
`<config_root>/runs/<author run>/repair-findings/sub-runs/<patch id>/<node_id>.json`. It is never
written under the audited run, and two patches of one node never share a path.

A `node-repair` finding exists only for a patch node repair proved: a script, helper or contract patch whose
regression test failed on the installed file and passed on the patch, or a brief-only patch (see
below). A
failed or withheld attempt leaves no copy and no finding; a re-run that failed afterward leaves
both on disk and the incident names them.

## Schema, versions 1 to 3

| Field | Meaning |
| --- | --- |
| `schema_version` | From `node-repair`: `1`, or `2` exactly when `compiled_node_diff` holds a `helper` entry (each helper then records its `pack_path`). `3` for an audit patch, with or without a `helper` entry; see [Version 3](#version-3-a-patch-proven-by-replay). A consumer refuses any other value, and refuses a `helper` entry in a version 1 finding. |
| `created_at` | UTC ISO 8601 time the finding was written. |
| `node` | `pipeline_id`, `node_id`, `node_type`, `run_id` and `pack` (the pack of the failed node's pipeline, or `null`). |
| `failure.reason` | The failure reason the engine recorded. |
| `failing_inputs` | `resolved_inputs`, `stdin`, the recorded `output` and `output_detail` of the failed attempt. |
| `compiled_node_diff` | One entry per replaced file: `file`, `kind` (`script`, `helper`, `brief` or `contract`), `installed_path` and `diff`, a unified diff of the installed file against the patched one. A `helper` entry carries the installed path of the helper script under the pack's `scripts/` or `scripts/shared/` directory and, in version 2, its `pack_path`: `scripts/<file>` or `scripts/shared/<file>`, relative to the pack root. The patched copy is flat, so `file` alone cannot tell the two apart. |
| `helper_replay` | Optional. Present exactly when `compiled_node_diff` holds a `helper` entry: `wrapper` (`file`, `installed_path` and `content` of the node's installed script, the file the regression test replays) and `helpers` (one `name`, `pack_path`, `installed_path` and `content` per helper the wrapper runs, changed or not, as installed before the repair). It makes the finding self-contained: patch integration stages the wrapper and the helpers from it, so it never reads an installed file that may no longer exist. |
| `regression_test` | `path` (relative to `repair_worktree`), `absolute_path` and `content` of the test, or `null` for a brief-only patch. |
| `regression_test_absent_reason` | Why `regression_test` is `null`, otherwise `null`. |
| `rerun_proof.regression_test_results` | The test's `installed` and `patched` results (`exit_code`, `passed`, `output_tail`): the first must be a failure and the second a pass. `null` with no test. |
| `rerun_proof.engine_patched_rerun` | A reference to the engine's patched re-run: `run_id`, `node_id`, `node_run_id` and `authoritative_record`. |
| `pinned_revisions` | `pack_revision` (the installed pack's content revision, as the node attempt records it) and, under the name of the pack that `watchdog.integration` names, the `commit` of its checkout and the `pinned_ref` from `.artalized/dependencies.json` (only when the failed node belongs to that pack, otherwise `null`). |
| `patched_copy` | `path` and `replaced_files` of the published copy. |
| `repair_worktree` | The repair worktree, a git repository whose baseline commit holds the installed files. |
| `attempt` | The recovery `number` that produced it and the watchdog's `max`. |

### Version 3: a patch proven by replay

An audit patch fixes a finding of a deep audit. No node failed and no watchdog recovered one, so the
finding names the stored replay comparisons as its proof and never claims a recovery. Versions 1 and 2
are unchanged. Version 3 differs in these fields:

| Field | In version 3 |
| --- | --- |
| `rerun_proof.replay` | Required, and refused in versions 1 and 2: `patch_id`, `comparison_ids`, `definition_hash_a` (the judged definition), `definition_hash_b` (the patched one) and `scope` (the audit scope of the finding). |
| `rerun_proof.engine_patched_rerun` | Names a completed sample of the patched side; `run_id` is the replay run and `authoritative_record` the comparison. |
| `failure.reason` | The reason the auditor gave for the finding. |
| `failing_inputs` | From an execution that shows the finding, with secret inputs redacted. |
| `compiled_node_diff` | The `pack_path` of a helper may be any path in the pack, because an imported module can lie outside `scripts/`. |
| `regression_test` | Also `null` when the test passes on the installed files too; `regression_test_absent_reason` says so. |
| `repair_worktree` | The patch's own directory with the regression test. It is not a git repository. |
| `attempt` | Always 1 of 1. |

The consumer does not trust the finding. For version 3 its intake reads the state database and refuses
the finding unless all of these hold:

- the `audit_patches` row of `patch_id` is `proven`;
- its `finding_digest` is the SHA-256 of the finding file, so an edited file is refused;
- every named comparison belongs to that patch, is `completed` and has the two named definition hashes;
- the named node run is a completed patched sample of one of those comparisons.

Every later step, from owner resolution to the merge, is the same for all versions.

## What a consumer must know

- **The engine's re-run is the authoritative proof** in versions 1 and 2. The patched re-run runs after node repair
  returns, so the finding cannot hold its result; `rerun_proof.engine_patched_rerun` names it. Read
  that node run's `output_detail` (`recovered_by_watchdog` and `patched_copy`, REQ-PIPELINE-097)
  before treating a finding as proven. The regression test results are node repair's own proof from
  its worktree.
- **A brief-only patch has no regression test.** A change to `context.md` has no deterministic
  failing input to assert against, so `regression_test` is `null` and
  `regression_test_absent_reason` says so. Patch integration's regression-test guard (guard 4)
  refuses to merge such a finding and records an incident instead.
- **The test is standalone.** It needs only the Python standard library and runs in another
  repository with `NODE_REPAIR_SCRIPT=<file> python3 <test file>` for a script patch, or
  `NODE_REPAIR_CONTRACT=<file>` for a contract patch. A script is replayed with the recorded resolved
  inputs and stdin in a scratch directory (`NODE_REPAIR_CWD` replays elsewhere); a contract is checked
  by validating the recorded output against the contract's `output` block.
- **A helper patch replays the wrapper.** A helper is a file the node's script runs through
  `$ARTALIZED_PACK_ROOT/scripts/<file>` or `$ARTALIZED_PACK_ROOT/scripts/shared/<file>`, so the test of a
  helper patch replays the node's script (`NODE_REPAIR_SCRIPT`, the installed or patched wrapper) with
  `NODE_REPAIR_HELPERS` set to a JSON object of the helper's pack-relative path (`scripts/<file>` or
  `scripts/shared/<file>`) to the file under test. The test builds a scratch pack root holding each of
  those files at that path and exports it as `ARTALIZED_PACK_ROOT`; a key that is a bare file name is read as
  `scripts/<file>`. This is a reduced form of the engine's shadow pack root: the test root holds
  only the node's helper files, not the pack's other scripts, so a helper that imports a sibling module
  fails its replay with both the installed and the patched file and its patch is withheld, although the
  engine's re-run, whose shadow root links the whole `scripts/` directory, would pass it. The rule is
  the script patch's rule: the test fails with the installed helper and passes with the patched one.
- **The diff is against the installed files.** The installed files are the compiled node, so owner
  resolution (which repository a line belongs to) is a patch integration concern, not a field here.

## The evidence file the repair pipeline reads

The repair pipeline's inputs carry bounded copies of the failure text, because a script input is
kept under the engine's per-variable environment ceiling, which leaves a larger value out of the
environment (`ARTALIZED_INPUT_OMITTED`). The engine writes the whole of it to
`<config_root>/runs/<run_id>/repair-evidence/<node_id>.json` before it starts the pipeline, names that
file in the `evidence_file` input, and stages a copy of each installed file under
`<config_root>/runs/<run_id>/repair-evidence/<node_id>/installed/<kind>/` so a repair script never
needs read access to a pack directory outside the workspace. The producer is
`watchdog_repair.write_failure_evidence`; the consumer is `scripts/node_repair.py` of the companion pack, and
both check `version` (currently `1`).

| Key | Meaning |
| --- | --- |
| `version` | Always `1`. |
| `pipeline_id`, `node_id`, `node_type`, `run_id`, `failed_node_run_id` | The failed node's identity. |
| `failure_reason`, `failure_evidence` | The failure text and the declared-contract evidence rendered for the recovery prompt. |
| `resolved_inputs`, `stdin` | The node's resolved inputs and the text piped to its stdin. |
| `output`, `output_detail` | What the failed attempt recorded. |
| `declared_output_keys`, `required_output_keys`, `stdout_output_keys`, `routing_script` | The node's declared output interface, which a script replay is checked against. `required_output_keys` leaves out a key sourced from stdout (`output: stdout`): the engine accepts an empty value for it, so a wrapper that reports through `$ARTALIZED_OUTPUT_FILE` and prints nothing is not failed by its own regression test. |
| `exit_code` | The failed script node's process exit code as an integer, or `null` for a failure with no process exit code (a timeout, an agent node). The same value is the `exit_code` repair input, empty when `null`. |
| `source_paths`, `staged_paths` | For `script`, `context` and `contract`: the installed file and its staged copy, or `null`. `script` also holds an agent node's `prompt_file`, unless that file is named `context.md` or `contract.json` on a node with a contract. These three keys never change: a reader that predates helpers raises on an unknown key, so a helper never appears here. |
| `helper_files` | The helper files the node's script runs or imports (see below): a list of `name`, `pack_path`, `installed_path` and `staged_path`, sorted by `pack_path`, empty when the node has none. `pack_path` is `scripts/<file>`, `scripts/shared/<file>` or, for an imported module, any pack-relative path. `helper_imports_not_followed` lists the dynamic imports the scan did not follow (`pack_path`, `line`). A reader that predates helpers ignores the key, and one that predates `pack_path` ignores that field (it replays every helper as a top-level one). |

## The final verdict that ends a recovery cycle

A repair pipeline may declare an optional top-level output `repair_verdict`. The value `final` ends the
node's recovery after that attempt: no other attempt starts, the node fails terminally, and the incident
records the verdict and the attempts actually made. Any other value, an empty value or an undeclared
output keeps every attempt up to the watchdog's `max_attempts`. The verdict never marks a node recovered,
and a skill-bound watchdog does not read it.

A repair pipeline may also declare an optional top-level output `repair_reason`: one paragraph saying why
it published no patch (for example that the node is not repairable and why). The engine writes it, with
whitespace collapsed and cut to 1200 characters, into the incident's `suggested_fix` beside the note that
no patched copy was published, whatever the verdict. An undeclared or empty output adds nothing.

## What the watchdog does not repair

A pipeline-bound watchdog needs the failed node and a way to re-run it from a patched copy, which only
agent and script nodes supply. A `pipeline` (call) node that fails because a node inside its sub-pipeline
failed starts no recovery of its own: that inner node already went through its own watchdog and recorded
its own incident, and the call node's incident notes `failure inside sub-pipeline node '<inner>'; watchdog
recovery was handled there (incident <id>)` with its `attempts` left `null`. Any other node the watchdog
cannot re-run gets one diagnostic cycle, never `max_attempts` of them, and its incident says
`node type '<type>' is not repairable by the watchdog`.

## Helper scripts

A generated wrapper node runs its logic in a helper script it reaches through the pack root:
`"$ARTALIZED_PACK_ROOT"/scripts/<helper>.py`.
REQ-PIPELINE-099 makes those helpers part of the node's installed sources, so a repair can patch the
helper that is actually broken.

- **What counts as a helper.** A file directly under the `scripts/` directory, or directly under its
  `scripts/shared/` directory (REQ-PIPELINE-100), of the pack the node's `script:` address names, referenced
  in the installed script's text as `$ARTALIZED_PACK_ROOT/scripts/<file>` or
  `$ARTALIZED_PACK_ROOT/scripts/shared/<file>` (also spelled `"$ARTALIZED_PACK_ROOT"/scripts/<file>`,
  `"${ARTALIZED_PACK_ROOT}/scripts/<file>` and `${ARTALIZED_PACK_ROOT}/scripts/<file>`). Three of the
  generated wrappers use the second form: `bootstrap_local.sh` and `bootstrap_local_slot.sh` run
  `shared/bootstrap.py`, and `commit_feedback_files.sh` runs `shared/feedback.py`. A reference into any
  other sub-directory (`scripts/<other>/<file>`, `scripts/shared/<sub>/<file>`) or outside the pack is not
  a helper by that reference. The scan reads the installed script, never a patched copy, so a patched wrapper
  cannot widen what a copy may carry. A `command:` node has no script file and has no helpers.
- **Imported modules (REQ-PIPELINE-148).** A helper is also a pack-local Python module the node's script
  imports, wherever it lies in the pack, so its `pack_path` may be outside `scripts/` and `scripts/shared/`
  (for example `projection/scripts/<file>`). The scan is static, deterministic and offline: it parses the
  installed script (and every Python helper it names through the pack root) with `ast`, follows `import` and
  `from ... import` statements and `importlib.import_module("literal")` transitively, and resolves them from the
  script's own directory and from every pack-local directory a script or imported module adds to `sys.path`
  through a literal path expression (`sys.path.append(str(Path(__file__).resolve().parents[1] / "x"))`, an
  `os.path` equivalent, or `os.environ["ARTALIZED_PACK_ROOT"]`). Each module is followed once and an import
  cycle terminates. A directory or module outside the pack root, a link, a standard-library and a third-party
  module are never listed. A dynamic import (`importlib` or `__import__` with a computed name) is not followed:
  its target stays unpatchable, and the evidence key `helper_imports_not_followed` lists it as rows of
  `pack_path` (the file holding the call) and `line`. The earlier limits that no module a helper imports and no
  path outside `scripts/` and `scripts/shared/` can be patched (REQ-PIPELINE-099 open question 3,
  REQ-PIPELINE-100 AC-004) no longer apply to a module this scan finds; every other path stays unpatchable.
- **Collisions.** The repair worktree and the patched copy are flat, so a helper that shares a file
  name with the script (a helper in another directory), `context.md`, `contract.json` or another helper
  (`scripts/<file>` and `scripts/shared/<file>`) is reported as not repairable by a flat copy: the engine
  still lists every such helper in `helper_files` (two rows with one `name`), a patched copy carrying
  that name is refused, and node repair declines. A script is never its own helper.
- **The patched re-run.** A patched copy may carry a helper the node runs and still refuses any other
  path. While the node runs, the engine exports `ARTALIZED_PACK_ROOT` as a shadow pack root at
  `<config_root>/runs/<run_id>/patched-root/<node_id>/`, segmented like the patched copy for a nested
  sub-run: its `scripts/` directory holds the patched `scripts/<file>` helpers and links to every other entry
  of the pack's `scripts/` directory, and every other top-level entry of the pack is linked. A patched
  `scripts/shared/<file>` helper makes `scripts/shared/` a real directory of the shadow root too: it holds the
  patched file and links to every other entry of the pack's `scripts/shared/` directory. The wrapper's own
  path expression is unchanged and the installed helper file is never written. The shadow root is outside
  the patched copy, which is validated as flat and link-free.
  For a node whose script imports pack-local modules (REQ-PIPELINE-148) the shadow tree mirrors the pack at
  every depth: the node script and every imported module are regular-file copies at their pack-relative path
  (the patched content where a copy replaces them), every directory holding one is a real directory, and
  every other entry is linked. The engine runs the script from that location, so its imports resolve to the
  shadow tree, and a `sys.path` entry a module derives from `Path(__file__).resolve()` lands there too
  rather than in the installed pack. This holds for every patched re-run of such a node, a patched script
  alone included.
- **Vendored shared helpers.** `scripts/shared/feedback.py` is a copy of an upstream framework's
  file (a drift check compares the two), not a file this project owns. The run recovers through the patched re-run like any other helper, but patch
  integration refuses to integrate it: the refusal names the upstream source, because a patch to the
  projection copy would pass the round trip and then fail the drift check. The permanent fix is an upstream
  change. Every other `scripts/shared/` helper is pack-owned (`projection/scripts/pack-owned-scripts.json`)
  and integrates as a top-level helper does, mapped to `projection/scripts/shared/<file>`.
- **Versioning.** The evidence `version` stays `1`: the `helper_files` key and its `pack_path` field are
  additive, and every reader that predates them keeps working on a node without helpers. The finding is
  `schema_version` `2` when it carries a `helper` entry, because the entry's `pack_path` and the helper rows'
  `pack_path` are required there; a finding without a helper stays `1`. A consumer that reads only version 1
  refuses a helper finding, which is the intended refusal: it cannot tell `scripts/<file>` from
  `scripts/shared/<file>`.

## What produces and consumes it

The producer of versions 1 and 2 is `node-repair`, bound to a pipeline through
`watchdog: {pipeline: <pack>:node-repair}`; the reference-pack demo `example-watchdog-repair`
shows the binding with a minimal repair pipeline (see [demo.md](demo.md)). The engine side is
`pipeline/artalized_pipeline/watchdog_repair.py`, which composes the typed inputs and the run-scoped
evidence file the repair pipeline reads. The producer of version 3 is the server,
`server/artalized_server/audit_patch_finding.py`.

The consumer is `patch-integration` of the same pack (REQ-EXTENSION-086). Its only required input is the path of a finding.
It validates `schema_version`, reads the proof from the state database instead of trusting the finding
(the engine's patched re-run record that `rerun_proof.engine_patched_rerun` names, or for version 3 the
[records of the replay](#version-3-a-patch-proven-by-replay)), resolves the owning
repository of each file of `compiled_node_diff`, applies the guards, and merges one commit into
the owner without a pull request. A finding it refuses ends the run in a terminal failure whose
incident message starts with `patch-integration refused:` and names the guard, the reason, the
finding path and the proving run, so that an incident consumer can recognize the refusal.

The server starts the pipeline, at most once per finding, when the operator turned on
[`watchdog_integration`](configuration.md#watchdog-integration-watchdog_integration), which is off by
default. For a repair it starts the pipeline that `watchdog.integration` names. For an audit patch it
starts that pipeline too; when the node's pipeline names none, nothing starts. An
audit patch that is not started lists why; see
[From a proven patch to a merge](run-audit.md#from-a-proven-patch-to-a-merge). Any finding can also be
integrated by a manual run. The demo shows the trigger with a stand-in for the production pipeline (see
[demo.md](demo.md#agent-watchdog-integration)).

Outside its workspace the pipeline writes into the referenced companion checkout and pushes to
the owners' remotes, which the extension sandbox forbids, so it runs only with
`ARTALIZED_SANDBOX=disabled`, the documented trusted-development setting. Under the enforced
sandbox the first node that writes outside the workspace fails.

## Branch protection for patch integration

The pipeline merges without a pull request, so a protected default branch rejects its push and the
run ends in a `merge` refusal. Code cannot grant a protection exception; the operator does, once,
before the first integration:

- **Identity**: the integration commit's author and committer, the pipeline's `commit_author_email`
  input (default `development@artalized.com`, name `patch-integration`), and the credential in
  `GH_TOKEN` that pushes it. The credential must be scoped to the three repositories below and
  nothing else.
- **Repositories and branches**:

  | Repository | Branch | Input that names it |
  | --- | --- | --- |
  | artalized | `master` | `owner_branch_artalized` |
  | the companion pack's repository | its default branch | `owner_branch_<pack>` |
  | the framework's repository | its development branch | `owner_branch_<framework>` |

- **What to allow**: a direct push, with no required pull request or status check, by that identity
  alone, to each branch above. Every other contributor keeps the pull-request route, because
  this exception is for guarded repairs only.
