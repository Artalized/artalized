# HITL Draft Artifact

A HITL node's "draft" is the agent's pending output that the user reviews before accepting
the turn (REQ-SERVER-021 finalizing accept). The draft is **not** a chat message — it is a
structured artifact captured through the Artalized MCP `write_draft` tool, persisted scoped
to `node_run_id`, and exposed to UI clients through the `node_run.draft.get` WebSocket
message.

## Shape

Drafts use a discriminated union. The `type` field selects the variant; the variant payload
sits at the top level alongside `type`:

```json
// Variant 1: variables snapshot
{ "type": "variables", "variables": { "<key>": "<value>", ... } }

// Variant 2: file reference (path interpreted relative to the workspace root)
{ "type": "file", "path": "<relative-or-absolute-path>", "mime_type": "<rfc-2046>" }

// Variant 3: opaque JSON blob
{ "type": "json_blob", "blob": <arbitrary-json> }
```

Validation rules:

- `type` must be one of `"variables"`, `"file"`, `"json_blob"` — any other value is rejected.
- `variables` variant requires `variables` to be a JSON object (string-keyed).
- `file` variant requires `path` (non-empty string); `mime_type` is optional.
- `json_blob` variant requires `blob` (any JSON value, including `null`).

## Storage path

Drafts are persisted in the SQLite `node_run_drafts` table keyed by `node_run_id`. The table
holds at most one row per node run; subsequent `write_draft` calls update the row in place
(MCP write semantics are "publish or update", not append). Per the TRD "Single Source of
Truth per Concern" principle, drafts live only in `node_run_drafts` and are **not**
written to the run-scoped `run_variables` table that `write_output` UPSERTs into.

## Empty / absent state

`node_run.draft.get` for a `node_run_id` with no row returns:

```json
{ "type": "node_run.draft", "node_run_id": "<id>", "draft": null }
```

UI consumers (REQ-UI-046) treat `draft: null` as "awaiting draft" and render a placeholder.

## Push notifications

`write_draft` writes are visible to subscribed clients through a `draft_updated` event on
the existing `runs.subscribe` infrastructure (Open Question OQ-002 resolution). The event
mirrors `node_run_state_changed` shape minus the status field:

```json
{
  "type": "draft_updated",
  "run_id": "<uuid>",
  "node_run_id": "<uuid>",
  "node_id": "<storage-key>"
}
```

The event signals "draft changed; re-read via `node_run.draft.get`" — the payload itself is
not bundled, keeping the broadcast envelope small and the read path single-source.

## Accept commits the draft (no copy)

When a paused HITL node receives a REQ-SERVER-021 finalizing accept, the node's committed
output is the existing `node_run_drafts` row — there is no copy into a separate "output"
store. Downstream consumers of the HITL node read its output through the same draft row.
This preserves "Single Source of Truth per Concern": one persisted record per draft, never
two.

## Ownership and authorization

- **Write (`write_draft`)**: the MCP server is spawned per node invocation identified by the
  `ARTALIZED_RUN_ID`/`ARTALIZED_NODE_ID` env vars (REQ-PIPELINE-033 AC-001/AC-002); no CLI
  argument carries `node_run_id` directly. The server resolves it on demand by querying
  `node_runs` for the row matching `(run_id, node_id)`. Calls are rejected when no such row
  exists yet (no active node-run context).
- **Read (`node_run.draft.get`)**: the WebSocket handler resolves
  `node_run_id → run → pipeline → project → owner_id` and rejects the request unless the caller
  is the workspace owner or the session user's `user_sub` matches the project's `owner_id`.
