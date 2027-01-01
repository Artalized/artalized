# Editor Fix Helper

The editor fix helper (REQ-UI-104) takes one error the pipeline editor surfaced, plus the file it
concerns, and proposes a fix as a reviewable diff. It writes nothing until a human approves the
proposal at a `review` gate. It is the first-party pack pipeline
[`editor-fix-helper.yaml`](../packs/artalized/pipelines/editor-fix-helper.yaml)
(`pipeline.id: editor-fix-helper`, `pack: artalized/artalized`), driven entirely through the
server's public API, so an add-on client gets exactly what the Flutter editor gets: there is no
client-local fix path. This document is the contract an add-on author needs; the walkthrough is in
[doc/demo.md](demo.md#editor-fix-helper) and the verbs it uses are classified in
[doc/public-addon-api.md](public-addon-api.md#driving-the-editor-fix-helper).

## Topology

```text
[begin:start] --> [stage] --> [propose (agent)] --> [render] --> [gate (review)] --> [apply]
```

| Node | Writes? | Role |
| --- | --- | --- |
| `stage` | no | Validates the request and reads the target file from disk, recording its sha256. |
| `propose` | no | The only LLM step. Reports an edit list, or the full file text, plus a summary, field and rationale. |
| `render` | no | Applies the edit to the document, builds the diffs and emits one JSON `proposal`. |
| `gate` | no | A `type: review` node. Approve continues to `apply`; the client implements reject and abandon as `runs.cancel`. |
| `apply` | yes | Re-checks the sha256 guard, writes the approved content atomically, reports a re-validation. |

Because only `apply` writes and only after `gate` approves, a rejected or abandoned run leaves the
workspace byte-identical.

## Inputs

All five are `source: external` text inputs, passed as the `inputs` map of `trigger_pipeline`.
`error_class` and `target_path` are required: they declare no default, so the server refuses a
trigger that omits either with `invalid_input` before a run is created. The other three default to
empty.

| Input | Meaning |
| --- | --- |
| `error_class` | One of `schema_validation`, `malformed_mapping_json`, `invalid_edge_target`, `read_only_pack`. Anything else is refused at `stage`. |
| `error_message` | The error text the editor showed, verbatim. |
| `target_path` | The workspace-relative file the fix writes to. |
| `document` | The content to fix. Blank means "read `target_path` from disk"; the editor passes its unsaved text here, so the diff shown is against what the user sees. |
| `field_hint` | Optional node id or finding path from a review finding. |

`target_path` is refused when it is empty, absolute, contains `..`, is a pack address
(`<pack>:<path>`), resolves outside the workspace through a symlink, is a directory, or lies under
`.artalized/packs/` or `.artalized/packs-fetched/`. A `read_only_pack` fix must target the editable
copy under `.artalized/pipelines/`: the client performs the one-click copy of the pack pipeline
into the workspace first (REQ-UI-079) and then hands over the copy's path, so a pack file is never
a write target.

## The proposal

The gate's `review` content block carries the `render` node's whole stored output as
`in_band_output`, so on the wire the proposal arrives wrapped:

```json
{ "proposal": "<the proposal object, as a JSON string>" }
```

A client reads the string at `proposal` and parses it. The proposal object:

| Key | Meaning |
| --- | --- |
| `error_class`, `error_message` | Echo of the inputs. |
| `file` | The workspace-relative file the approved fix writes. |
| `field` | The affected field, for display. |
| `summary`, `rationale` | The agent's one-line description and reasoning. |
| `diff` | Unified diff from `document` to the proposed content: the fix itself. Empty when nothing changes. |
| `write_diff` | Unified diff from the file on disk to the proposed content: what will actually land. It differs from `diff` only when `document` carried unsaved edits. |
| `proposed_content` | The full text `apply` will write. |
| `base_sha256` | sha256 of the file when it was staged, or `absent` when it did not exist. |
| `edited` | `true` when `proposed_content` is a reviewer's own edit rather than the agent's. |

## Edit-op grammar

The agent's `edit` output is a list of operation objects, applied in order to the document. The
`fix-helper-propose` contract types it `list` with `object` items, so the agent writes a native
list and node-exit validation refuses anything else, including a list JSON-encoded into a string.
`render` reads the value as the JSON text `$ARTALIZED_INPUT_FILE` carries for a list output and
decodes it exactly once. A value that does not decode to a list counts as "not provided": an
unwritten optional output resolves to the agent's stdout. `render` then falls back to
`proposed_content`, or fails with `edit must be a list of operations` when there is none.

| Operation | Shape | Rule |
| --- | --- | --- |
| `replace_text` | `{"op": "replace_text", "old": "...", "new": "..."}` | `old` must be non-empty and occur exactly once in the document. |
| `set` | `{"op": "set", "path": ["a", 0, "b"], "value": ...}` | Parses the document as YAML (JSON for `.json` files), sets the value at the path, and re-serializes. |
| `delete` | `{"op": "delete", "path": ["a", "b"]}` | Same parsing; the path must exist. |

Any malformed operation, missing path or unparsable document fails `render`, and the run fails
with the reason; nothing is written.

## The edit loop-back

To submit an edited fix, call `hitl.review.decide` with `decision: "rejected"` and a `feedback`
string that is JSON:

```json
{ "edited_content": "<the complete replacement file text>" }
```

The review loop-back re-runs `render`, which adopts that text verbatim as `proposed_content` and
emits a new proposal with `edited: true`. The gate re-opens as a new turn on the same node run
(a higher `turn_index`); the client fetches it with `hitl.get` and decides again. Feedback that is
not this JSON shape is appended to the rationale instead and the agent's own proposal stands.

## Apply and the sha256 guard

On approval `apply` re-reads the target. If its sha256 no longer equals `base_sha256` the step
fails with `target changed since the proposal was made` and writes nothing, so a fix is never laid
over an edit the reviewer did not see. Otherwise it writes the approved content atomically
(a temporary file in the same directory, then `os.replace`, keeping the file's mode) and, for
`.yaml`/`.yml` targets, runs `artalized-engine review` on the result. The outputs are `applied`,
`file` and `revalidation`; `revalidation` is a JSON `{ok, report}` string or empty, and is
informational. `runs.get` exposes a script node's stdout rather than its declared outputs, so a
client cannot rely on it: **the originating check is authoritative**, and the client re-runs it:

| Error class | Check to re-run after the run completes |
| --- | --- |
| `schema_validation` | `pipeline.validate` on the file as it is now on disk. |
| `invalid_edge_target` | `review_pipeline`; the error is cleared only when the same fatal finding is gone. |
| `malformed_mapping_json` | `review_pipeline` where the reviewer reports the file; otherwise parse the file. |
| `read_only_pack` | The workspace copy exists and is the document the editor now has open. |

Report "resolved" only when that check passes. A fix that applies but leaves the error in place is
"still reported", never resolved.

## Client call sequence

1. `list_pipelines`: find the entry whose `pipeline_config` ends in `editor-fix-helper.yaml` and
   whose `pack` starts with `artalized/`. If absent, the helper is unavailable: offer nothing.
2. `trigger_pipeline` with the five inputs; keep the returned `run_id`.
3. `runs.subscribe` (`scope: run`); the server replays the open gate as `hitl.pending`. The item is
   re-broadcast about once a second, so fetch once per `(node_run_id, turn_index)`.
4. `hitl.get` for that node run; the final `hitl.get_chunk` carries the `review` block.
5. Decide: `hitl.review.decide` `approved`, or `rejected` with the edit feedback (back to step 3),
   or `runs.cancel` to reject or abandon.
6. On `run_state_changed` `completed`, re-run the originating check (table above).

## Sandbox posture

Every node runs under the platform sandbox, confined to the project workspace, with no ambient
network or secret access. The `propose` agent node is granted no tools beyond reading its declared
inputs and writing its declared outputs. `apply` is the only node with a capability grant: the
`artalized-engine` executable, which post-apply re-validation shells out to, and nothing else.
`stage` and `render` are read-only, which is what makes cancel safe.

## Known limit: `llm_model_mapping.json`

The engine refuses to start any run while `.artalized/llm_model_mapping.json` is malformed, so the
helper cannot repair that one file itself. The `malformed_mapping_json` class works for any other
JSON mapping file (the demo uses `.artalized/pipelines/demo.mapping.json`).
