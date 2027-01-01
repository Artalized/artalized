# Copyright 2026 Dennis Logghe
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Run monitoring + trigger-time writes for the pipeline lifecycle.

Originally introduced as the read-side query layer for the Pipeline Run
Monitoring API (REQ-SERVER-002); now also owns the trigger-time writes that
materialise `runs` / `node_runs` / `branches` rows when a user triggers a
pipeline through the WebSocket API (REQ-SERVER-016).

Both the server (via this module) and the pipeline engine (via
`pipeline/artalized_pipeline/identity.py`) write into the same SQLite DB file
(`~/.artalized/state.db`). The schema is declared idempotently here so any
component can initialise the DB; both writers must agree on the schema text.
The two packages are independent Python projects that integrate only through the
CLI/subprocess contract (REQ-SERVER-016), so cross-package imports are avoided —
the writers are intentionally maintained in parallel and kept in sync by convention.
"""

import hashlib
import json
import logging
import re
import sqlite3
import threading
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import uuid6

from artalized_pipeline.concurrency_key import (
    CONCURRENCY_KEY_HELD_CODE,
    ConcurrencyKeyHeld,
    resolve_concurrency_key,
)
from artalized_pipeline.engine import _extract_node_refs
from artalized_pipeline.generated_pack_runs import recorded_generated_pack_keys
from artalized_pipeline.generated_packs import collect_unused_generated_packs
from artalized_pipeline.history_blobs import (
    blob_root_for,
    ensure_blob_refs_table,
    resolve_blob_fields,
)
from artalized_pipeline.history_config import load_history_settings_or_defaults
from artalized_pipeline.identity import (
    encode_entry_plan_record,
    encode_executable_entry_plan,
)
from artalized_pipeline.ids import parse_watchdog_recovery_segment, scope_segment_invocation_key
from artalized_pipeline.node_turns import sub_agent_marker
from artalized_pipeline.pack_resolution import GENERATED_PACK_NAMESPACE_SEGMENTS
from artalized_pipeline.run_chain import continues_chain, earlier_attempts
from artalized_pipeline.run_continuation import CONTINUABLE_RUN_STATUSES
from artalized_pipeline.usage_rollup import query_call_node_usage

from .audit_verdicts import (
    PER_RUN_AUDIT_REMOVED_REASON,
    DeepVerdict,
    compact_verdicts_by_node_run,
    execution_audit_costs_for_run,
    list_run_audit_states,
    run_audit_block,
)
from .binding_profile import DEFAULT_BINDING_PROFILE, resolve_binding_profile
from .dag_edge_kinds import EDGE_KIND_CONDITIONAL, EDGE_KIND_DATA, EDGE_KIND_RETRY
from .failure_reason import FAILED_NODE_ORDER_BY, select_failed_node
from .history_retention import prune_to_cap, storage_report
from .node_analytics import compare_definitions
from .node_analytics import node_analytics as compute_node_analytics
from .node_analytics import pipeline_rollup as compute_pipeline_rollup
from .node_history import get_node_execution, list_node_executions
from .node_type_names import current_node_type, with_current_node_type_names
from .overlay_markers import run_node_overlays
from .pack_resolution import pipeline_yaml_path
from .pipeline_audit import build_pipeline_audit
from .replay import (
    PreparedReplay,
    comparisons_for_pair,
    prepare_replay,
    record_pending_comparison,
    replay_worker_command,
)
from .replay_store import ensure_replay_tables, get_comparison, list_comparisons
from .run_start_gate import RunStartGate
from .run_summary import summarize_run

_DEFAULT_PAGE_SIZE = 20
_MAX_PAGE_SIZE = 100

# Replay runs (REQ-PIPELINE-108) live on their own lane so activating one never
# applies a production lane's concurrency cap (a `cancel_oldest` policy would
# otherwise cancel a real run to make room for an experiment).
REPLAY_TRIGGER_SOURCE = "replay"
REPLAY_BRANCH_NAME = "replay"
_REPLAY_MAX_CONCURRENT_RUNS = 20

#: The trigger source of an integration run the server starts for a proven watchdog repair
#: (REQ-PIPELINE-123). Like `replay` it is a server-side value outside the engine's API enum.
WATCHDOG_INTEGRATION_TRIGGER_SOURCE = "watchdog_integration"

# Joins a run `r` to the recorded execution it replays `replay_src`, so a run
# summary can name the replay source without a follow-up read per run.
_REPLAY_SOURCE_COLUMNS = (
    "src.run_id AS replay_source_run_id, src.node_identity AS replay_source_identity"
)
_REPLAY_SOURCE_JOIN = "LEFT JOIN node_runs src ON src.id = r.replay_of_node_run_id"


def replay_link_fields(entry: Any) -> dict:
    """Return the `replay_of` and `replay_comparison_id` fields of a run, or `{}` when not a replay.

    `entry` is a `sqlite3.Row` or a dict that carries `replay_of_node_run_id`,
    `replay_comparison_id`, `replay_source_run_id` and `replay_source_identity`.
    Only a replay run carries the fields, so every other run summary and push
    frame keeps its existing shape.
    """
    keys = entry.keys()
    node_run_id = entry["replay_of_node_run_id"] if "replay_of_node_run_id" in keys else None
    fields: dict = {}
    if node_run_id:
        fields["replay_of"] = {
            "node_run_id": node_run_id,
            "node_identity": entry["replay_source_identity"]
            if "replay_source_identity" in keys
            else None,
            "run_id": entry["replay_source_run_id"] if "replay_source_run_id" in keys else None,
        }
        comparison_id = entry["replay_comparison_id"] if "replay_comparison_id" in keys else None
        if comparison_id:
            fields["replay_comparison_id"] = comparison_id
    return fields


# REQ-UI-058 bug-002: some snapshot / editor writers auto-populate a node's
# `name:` field with a generic positional placeholder derived from its kind
# (e.g. "Script #2", "Workflow #5", "Agent router #7"). These are NOT the author's
# configured `label:` — a node carrying both `name: "Script #2"` and
# `label: "Check Preconditions"` must render the label. This regex recognises
# those placeholders so `label:` can supersede them. "Workflow" and "Logic" are
# former kind names that stored snapshots and older YAML still carry.
_PLACEHOLDER_NODE_NAME_RE = re.compile(
    r"^(?:Start|Watch|Workflow|Agent|Agent[ _-]?[Rr]outer|Script|Logic|Hitl|HITL|Fan-out|Merge|Pipeline)"
    r"\s*#\d+$"
)


def is_placeholder_node_name(name: str | None) -> bool:
    """Return True when `name` is a generic kind-derived positional placeholder.

    A placeholder is a node-kind label with a `#<n>` positional suffix
    (e.g. "Script #2"). Callers prefer a configured `label:` over such a value.
    An empty / missing name is treated as a placeholder (nothing to prefer).
    """
    if not name:
        return True
    return bool(_PLACEHOLDER_NODE_NAME_RE.match(name.strip()))


def resolve_node_display_name(node_data: dict, node_id: str) -> str:
    """Resolve the display name for a pipeline node (REQ-UI-058 bug-002).

    Prefers the configured `label:` whenever `name:` is absent or a generic
    positional placeholder; otherwise honours a meaningful `name:`. Falls back
    to the node id when neither yields a usable value.
    """
    name = node_data.get("name")
    label = node_data.get("label")
    if label and is_placeholder_node_name(name):
        return str(label)
    if name:
        return str(name)
    if label:
        return str(label)
    return node_id


# REQ-PIPELINE-131: the condition (on a `runs` row aliased `r`) that a waiting run's Message
# Batches jobs have all ended: at least one ended, none still in progress.
_READY_WAITING_JOBS = (
    "(EXISTS (SELECT 1 FROM batch_jobs j WHERE j.run_id = r.id AND j.status = 'ended') "
    "AND NOT EXISTS (SELECT 1 FROM batch_jobs j WHERE j.run_id = r.id "
    "AND j.status = 'in_progress'))"
)

# REQ-PIPELINE-131: the submission time of a node run's Message Batches job, read through
# `node_runs.batch_job_id` so the wire can show how long the node has been waiting.
_BATCH_SUBMITTED_AT_COLUMN = (
    "(SELECT submitted_at FROM batch_jobs WHERE batch_jobs.id = node_runs.batch_job_id) "
    "AS batch_submitted_at"
)

# Run statuses considered non-terminal for the AC-008 startup recovery sweep.
# Matches the run state machine in pipeline/artalized_pipeline/identity.py.
_NON_TERMINAL_RUN_STATUSES = ("pending", "running", "paused")
# REQ-PIPELINE-112: `incomplete` ends a run whose declared deciding node
# reported a failing verdict -- every node ran, but the work did not meet its
# bar. `_VERDICT_FAILED_KIND` is the `failure_kind` the engine records on the
# still-running row; mirrors `RunFailureKind.VERDICT_FAILED`.
_TERMINAL_RUN_STATUSES = ("completed", "failed", "cancelled", "incomplete")
_VERDICT_FAILED_KIND = "verdict_failed"
# REQ-PIPELINE-126 AC-004: a node ended the run `halted`; the engine records this
# `failure_kind` on the still-running row and the run settles `incomplete`.
# Mirrors `RunFailureKind.HALTED`.
_HALTED_KIND = "halted"
# REQ-UI-114: `recovering` is non-terminal too -- an Agent Watchdog recovery
# cut short by a crash leaves the row there, and the sweep must fail it.
_NON_TERMINAL_NODE_RUN_STATUSES = ("running", "recovering")

# Node-run statuses whose persisted output_chunks are safe to fold into the
# `runs.get` transcript: the node has stopped streaming, so the folded chunks
# are the complete, immutable transcript. A node NOT in this set is still
# streaming (or has not started); its partial chunks must never be folded (see
# get_run_with_node_runs) so the UI attaches mid-stream to the live channel.
# `skipped` (REQ-PIPELINE-021) is terminal: a pruned node never streamed, so it
# has no chunks to fold, but it must count as terminal so a run whose tail
# branch was skipped is not read as still-running.
_TERMINAL_NODE_RUN_STATUSES = ("completed", "failed", "cancelled", "skipped")

# bug-013: `get_run_with_node_runs` used to load the *entire* persisted
# output transcript of every terminal node in the run into one response --
# the largest single payload on the monitor's first-paint critical path for
# a long agent run. `runs.get` renders the overview for every node at once,
# so it folds only the most recent chunks per node (still enough for the
# transcript pane's default view); a node the user actually opens for
# inspection reads its full transcript separately via
# `list_output_chunks_for_node_run`, which is unbounded on purpose.
_MAX_OUTPUT_CHUNKS_PER_NODE_IN_RUN_OVERVIEW = 500

# Cap-policy values recognised when activating a start node.
_VALID_ON_CAP_REACHED = ("queue", "drop", "cancel_oldest")

# Recovery marker written to failure_reason when a row is transitioned to
# `failed` by the startup recovery sweep (AC-008).
_logger = logging.getLogger(__name__)

RECOVERY_FAILURE_REASON = "server_restart"

# Schema for the dag_snapshots table (owned by this module) and the identity
# model tables (owned by pipeline/artalized_pipeline/identity.py, re-declared idempotently).
_SCHEMA_DDL = """
PRAGMA journal_mode = WAL;

CREATE TABLE IF NOT EXISTS dag_snapshots (
    id          TEXT PRIMARY KEY,
    pipeline_id TEXT NOT NULL,
    nodes       TEXT NOT NULL,
    edges       TEXT NOT NULL,
    created_at  TEXT NOT NULL,
    sub_dags    TEXT NOT NULL DEFAULT '{}',
    node_groups TEXT NOT NULL DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS idx_dag_snapshots_pipeline
    ON dag_snapshots (pipeline_id);

-- Server-side tables (owned by SQLiteStateStore / server/artalized_server/store.py).
-- Re-declared idempotently here so project-scope JOIN queries succeed even
-- when only RunMonitorStore has initialised the DB (e.g. in tests).
CREATE TABLE IF NOT EXISTS pipelines (
    id             TEXT PRIMARY KEY,
    workspace_path TEXT NOT NULL,
    pipeline_config TEXT NOT NULL,
    status         TEXT NOT NULL DEFAULT 'registered',
    retry_count    INTEGER NOT NULL DEFAULT 0,
    max_retries    INTEGER NOT NULL DEFAULT 3,
    last_error     TEXT,
    pid            INTEGER,
    scheduled_at   TEXT,
    created_at     TEXT NOT NULL,
    updated_at     TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS projects (
    id             TEXT PRIMARY KEY,
    name           TEXT NOT NULL UNIQUE,
    workspace_path TEXT NOT NULL UNIQUE,
    created_at     TEXT NOT NULL,
    updated_at     TEXT NOT NULL
);

-- Identity model tables (owned by pipeline/artalized_pipeline/identity.py).
-- Re-declared idempotently here so queries succeed even before the
-- pipeline engine has written any runs.
CREATE TABLE IF NOT EXISTS branches (
    id                  TEXT PRIMARY KEY,
    pipeline_id         TEXT NOT NULL,
    branch_name         TEXT NOT NULL,
    max_concurrent_runs INTEGER NOT NULL CHECK (max_concurrent_runs > 0),
    on_cap_reached      TEXT NOT NULL,
    created_at          TEXT NOT NULL,
    UNIQUE (pipeline_id, branch_name)
);

CREATE INDEX IF NOT EXISTS idx_branches_pipeline ON branches (pipeline_id);

CREATE TABLE IF NOT EXISTS runs (
    id               TEXT PRIMARY KEY,
    pipeline_id      TEXT NOT NULL,
    branch_id        TEXT NOT NULL REFERENCES branches (id),
    run_number       INTEGER NOT NULL,
    trigger_source   TEXT NOT NULL,
    trigger_metadata TEXT,
    dag_snapshot_id  TEXT NOT NULL,
    parent_run_id    TEXT REFERENCES runs (id),
    status           TEXT NOT NULL,
    start_timestamp  TEXT NOT NULL,
    end_timestamp    TEXT,
    failure_reason   TEXT,
    validation_errors TEXT,
    invocation_context TEXT,
    result           TEXT,
    binding_profile  TEXT,
    max_retries      INTEGER,
    timeout_seconds  INTEGER,
    audit_option     TEXT,
    spend_cap_tokens INTEGER,
    applied_overlays TEXT,
    agent_context_sources TEXT,
    resolved_config  TEXT,
    non_interactive  INTEGER,
    end_status       TEXT,
    end_message      TEXT,
    watchdog_state   TEXT,
    UNIQUE (pipeline_id, run_number)
);

CREATE INDEX IF NOT EXISTS idx_runs_branch     ON runs (branch_id);
CREATE INDEX IF NOT EXISTS idx_runs_pipeline   ON runs (pipeline_id);
CREATE INDEX IF NOT EXISTS idx_runs_status     ON runs (status);
CREATE INDEX IF NOT EXISTS idx_runs_start_ts   ON runs (start_timestamp);

CREATE TABLE IF NOT EXISTS node_runs (
    id              TEXT PRIMARY KEY,
    run_id          TEXT NOT NULL REFERENCES runs (id),
    node_id         TEXT NOT NULL,
    short_id        TEXT,
    status          TEXT NOT NULL,
    start_timestamp TEXT NOT NULL,
    end_timestamp   TEXT,
    failure_reason  TEXT,
    output          TEXT,
    output_detail   TEXT,
    variable_scope  TEXT,
    failure_diagnostic TEXT,
    pack_revision   TEXT,
    pid             INTEGER,
    usage_input_tokens          INTEGER,
    usage_output_tokens         INTEGER,
    usage_cache_creation_tokens INTEGER,
    usage_cache_read_tokens     INTEGER,
    usage_thinking_tokens       INTEGER,
    reported_cost               REAL,
    served_model                TEXT,
    recovery_attempt            INTEGER,
    recovery_max_attempts       INTEGER,
    recovery_binding            TEXT,
    item_key                    TEXT,
    recovery_outputs            TEXT,
    reused_from_node_run_id     TEXT,
    served_by                   TEXT,
    batch_job_id                TEXT,
    prompt_resolution           TEXT
);

-- REQ-PIPELINE-131: one Message Batches job per batch node of a run, mirrored
-- from `pipeline/artalized_pipeline/identity.py` per the two-writer convention.
-- The engine writes the row at submission; the server's poller records the end.
CREATE TABLE IF NOT EXISTS batch_jobs (
    id             TEXT PRIMARY KEY,
    run_id         TEXT NOT NULL REFERENCES runs (id),
    node_id        TEXT NOT NULL,
    batch_id       TEXT NOT NULL,
    request_count  INTEGER NOT NULL,
    submitted_at   TEXT NOT NULL,
    status         TEXT NOT NULL CHECK (status IN ('in_progress', 'ended', 'cancelled')),
    ended_at       TEXT,
    UNIQUE (run_id, node_id)
);

CREATE INDEX IF NOT EXISTS idx_batch_jobs_status ON batch_jobs (status);

CREATE INDEX IF NOT EXISTS idx_node_runs_run    ON node_runs (run_id);
CREATE INDEX IF NOT EXISTS idx_node_runs_status ON node_runs (status);

-- REQ-PIPELINE-082: append-only invocation ledger, mirrored from
-- `pipeline/artalized_pipeline/identity.py` per the two-writer convention.
-- The engine is the sole writer (via `IdentityStore.append_invocation_usage`);
-- the server only ever reads it back for run summaries, per-node aggregates,
-- and the per-attempt API.
CREATE TABLE IF NOT EXISTS node_run_usage (
    id                          TEXT PRIMARY KEY,
    run_id                      TEXT NOT NULL REFERENCES runs (id),
    node_run_id                 TEXT NOT NULL REFERENCES node_runs (id),
    node_id                     TEXT NOT NULL,
    attempt_number              INTEGER NOT NULL,
    invocation_kind             TEXT NOT NULL,
    outcome_status              TEXT NOT NULL,
    usage_reported               INTEGER NOT NULL,
    usage_input_tokens          INTEGER,
    usage_output_tokens         INTEGER,
    usage_cache_creation_tokens INTEGER,
    usage_cache_read_tokens     INTEGER,
    usage_thinking_tokens       INTEGER,
    reported_cost               REAL,
    served_model                TEXT,
    toplevel_input_tokens       INTEGER,
    toplevel_output_tokens      INTEGER,
    toplevel_cost               REAL,
    cache_lapse_predecessor     TEXT,
    cache_lapse_elapsed_seconds REAL,
    cache_lapse_ttl_seconds     INTEGER,
    session_id                  TEXT,
    resumed_session_id          TEXT,
    session_input_tokens        INTEGER,
    session_output_tokens       INTEGER,
    session_cache_creation_tokens INTEGER,
    session_cache_read_tokens   INTEGER,
    session_thinking_tokens     INTEGER,
    session_cost                REAL,
    reported_cost_scope         TEXT,
    usage_partial               INTEGER NOT NULL DEFAULT 0,
    partial_cause               TEXT,
    created_at                  TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_node_run_usage_run ON node_run_usage (run_id);
CREATE INDEX IF NOT EXISTS idx_node_run_usage_node_run ON node_run_usage (node_run_id);

CREATE TRIGGER IF NOT EXISTS trg_node_run_usage_append_only
BEFORE UPDATE ON node_run_usage
BEGIN
    SELECT RAISE(ABORT, 'node_run_usage is append-only; updates are not permitted');
END;

-- REQ-PIPELINE-090: per-turn interaction ledger, mirrored from the engine's
-- `identity.py`; the engine writes it, the server only reads it.
CREATE TABLE IF NOT EXISTS node_run_turns (
    id                 TEXT PRIMARY KEY,
    run_id             TEXT NOT NULL REFERENCES runs (id),
    node_run_id        TEXT NOT NULL REFERENCES node_runs (id),
    node_id            TEXT NOT NULL,
    attempt_number     INTEGER NOT NULL,
    turn_index         INTEGER NOT NULL,
    turn_kind          TEXT NOT NULL CHECK (turn_kind IN ('human_prompt', 'tool_round_trip')),
    prompt_source      TEXT CHECK (prompt_source IS NULL OR prompt_source IN ('node_prompt', 'hitl_reply')),
    tool_name          TEXT,
    cache_read_tokens  INTEGER NOT NULL DEFAULT 0,
    cache_write_tokens INTEGER NOT NULL DEFAULT 0,
    input_tokens       INTEGER NOT NULL DEFAULT 0,
    output_tokens      INTEGER NOT NULL DEFAULT 0,
    sub_agent_tool_use_id       TEXT,
    sub_agent_type              TEXT,
    sub_agent_parent_turn_index INTEGER,
    created_at         TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_node_run_turns_run ON node_run_turns (run_id, node_id, attempt_number);

-- REQ-PLATFORM-062: offered-context report per invocation attempt, mirrored from
-- the engine's `identity.py`; the engine writes it, the server only reads it.
CREATE TABLE IF NOT EXISTS node_run_offered_context (
    id                 TEXT PRIMARY KEY,
    run_id             TEXT NOT NULL REFERENCES runs (id),
    node_run_id        TEXT NOT NULL REFERENCES node_runs (id),
    node_id            TEXT NOT NULL,
    attempt_number     INTEGER NOT NULL,
    source             TEXT NOT NULL,
    builtin_tools      TEXT,
    mcp_servers        TEXT,
    instruction_files  TEXT,
    instruction_files_best_effort INTEGER NOT NULL DEFAULT 0,
    prefix_tokens      INTEGER,
    prefix_derivation  TEXT,
    prefix_assistant_base_tokens   INTEGER,
    prefix_mcp_tool_schema_tokens  INTEGER,
    prefix_instruction_file_tokens INTEGER,
    prefix_instruction_sources     TEXT,
    prefix_listing_tokens          INTEGER,
    prefix_node_prompt_tokens      INTEGER,
    prefix_unattributed_tokens     INTEGER,
    created_at         TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_node_run_offered_context_run ON node_run_offered_context (run_id, node_id, attempt_number);

-- REQ-PIPELINE-111: redacted invocation transcript per ledger row, mirrored from
-- the engine's `identity.py`; the engine writes it, the server only deletes it on retention.
CREATE TABLE IF NOT EXISTS node_run_transcripts (
    id             TEXT PRIMARY KEY,
    usage_id       TEXT NOT NULL REFERENCES node_run_usage (id),
    run_id         TEXT NOT NULL REFERENCES runs (id),
    node_run_id    TEXT NOT NULL REFERENCES node_runs (id),
    node_id        TEXT NOT NULL,
    attempt_number INTEGER NOT NULL,
    command        TEXT NOT NULL,
    transcript     TEXT,
    stderr         TEXT,
    created_at     TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_node_run_transcripts_node_run ON node_run_transcripts (node_run_id, attempt_number);

CREATE TABLE IF NOT EXISTS node_run_output_chunks (
    id           TEXT PRIMARY KEY,
    node_run_id  TEXT NOT NULL REFERENCES node_runs (id),
    run_id       TEXT NOT NULL REFERENCES runs (id),
    seq          INTEGER NOT NULL,
    stream       TEXT NOT NULL,
    content      TEXT NOT NULL,
    created_at   TEXT NOT NULL,
    UNIQUE (node_run_id, seq)
);

CREATE INDEX IF NOT EXISTS idx_output_chunks_node_run
    ON node_run_output_chunks (node_run_id, seq);
CREATE INDEX IF NOT EXISTS idx_output_chunks_run
    ON node_run_output_chunks (run_id, seq);

-- Incident store (REQ-SERVER-028). Owned by the pipeline engine
-- (`pipeline/artalized_pipeline/state.py`), which writes incidents at the
-- moment of terminal failure; declared idempotently here per the two-writer
-- convention so the server can list/resolve incidents (and the MCP
-- write_feedback_item tool can append them) before any engine run has
-- initialised the table. The DDL text must stay identical in both writers.
CREATE TABLE IF NOT EXISTS engine_incidents (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id            TEXT NOT NULL,
    pipeline_id       TEXT NOT NULL,
    node_id           TEXT,
    node_type         TEXT,
    failure_signature TEXT NOT NULL,
    failure_reason    TEXT NOT NULL,
    output_detail     TEXT,
    severity          TEXT NOT NULL DEFAULT 'error',
    resolved          INTEGER NOT NULL DEFAULT 0,
    suggested_fix     TEXT,
    attempts          INTEGER,
    budget_consumed   INTEGER,
    occurrence_count  INTEGER NOT NULL DEFAULT 1,
    created_at        TEXT NOT NULL,
    last_occurred_at  TEXT NOT NULL,
    UNIQUE (run_id, node_id, failure_signature)
);

-- REQ-PLATFORM-030: Autonomous Pipeline Monitor pending-patch queue for a
-- not-yet-started TARGET node (autonomous mode). Owned by this module (the
-- server's `propose_or_apply_node_amendment` MCP tool handler is the sole
-- writer); mirrored idempotently in
-- `pipeline/artalized_pipeline/identity.py` per the two-writer convention so
-- an engine-first DB already has the table before the server ever writes a
-- row. The DDL text must stay identical in both writers. Unlike
-- `paused_nodes`, the pipeline engine DOES read (and delete) rows from this
-- table -- see `identity.py::IdentityStore.get_pending_node_patch`.
CREATE TABLE IF NOT EXISTS pending_node_patches (
    run_id         TEXT NOT NULL REFERENCES runs (id),
    node_id        TEXT NOT NULL,
    patch          TEXT NOT NULL,
    monitor_run_id TEXT,
    confidence     REAL,
    rationale      TEXT,
    created_at     TEXT NOT NULL,
    PRIMARY KEY (run_id, node_id)
);

-- REQ-PLATFORM-030: Autonomous Pipeline Monitor supervised-mode amendment
-- queue -- a human-review surface only. Server-only: the pipeline engine
-- never reads this table (no mirrored declaration in the pipeline package),
-- because a queued amendment never changes what the engine executes on its
-- own; a human (or a future add-on client) resolves it out of band.
CREATE TABLE IF NOT EXISTS monitor_amendments (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    target_run_id  TEXT NOT NULL,
    target_node_id TEXT NOT NULL,
    monitor_run_id TEXT,
    patch          TEXT NOT NULL,
    confidence     REAL NOT NULL,
    rationale      TEXT,
    status         TEXT NOT NULL DEFAULT 'pending',
    created_at     TEXT NOT NULL,
    resolved_at    TEXT
);

CREATE INDEX IF NOT EXISTS idx_monitor_amendments_target_run
    ON monitor_amendments (target_run_id);
"""


# Canonical stored representation for every timestamp this module persists
# (runs.start_timestamp / end_timestamp, node_runs.*_timestamp, ...): UTC,
# `Z`-suffixed, with a fixed 6-digit microseconds field.
#
# Fixed width is a correctness requirement, not cosmetics. `list_runs` (and the
# `ORDER BY start_timestamp` queries) compare these values as lexicographic
# TEXT, which equals chronological order ONLY when every rendered value has the
# same width. The default `datetime.isoformat()` OMITS the fractional-seconds
# field at a whole-second instant, so a run started at an exact second renders
# `...T05:00:00Z` while a run a microsecond later renders `...T05:00:00.000001Z`;
# because `Z` (0x5A) sorts after `.` (0x2E), the whole-second value would sort
# AFTER the sub-second one and silently invert temporal order at the boundary.
# Pinning `timespec` closes that gap. This canonicalizer owns the comparison
# contract that consumes the stored text (e.g. the `since`/`until` bound filter,
# via `canonicalize_timestamp_text`). It is NOT the sole writer of these columns,
# though: the pipeline engine writes the same `runs` / `node_runs` rows during
# real execution via `pipeline/artalized_pipeline/timestamps.py:now_iso8601`
# (see the two-writer sync convention at the top of this module). That writer
# MUST render the identical fixed-width form; both are pinned to
# `timespec="microseconds"` so the two renderings can never desync.
_CANONICAL_TIMESPEC = "microseconds"


_WHITESPACE_RUN_RE = re.compile(r"\s+")


def _normalize_failure_signature(failure_reason: str) -> str:
    """Return the incident dedupe signature for a ``failure_reason`` string.

    Mirrors `pipeline/artalized_pipeline/state.py:normalize_failure_signature` per the
    two-writer convention — both writers must derive byte-identical
    signatures or the per-run dedupe key silently splits.
    """
    normalized = _WHITESPACE_RUN_RE.sub(" ", failure_reason).strip()
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def incident_key(run_id: str, node_id: str | None, failure_signature: str) -> str:
    """Return the stable, content-derived identity of one incident.

    Mirrors `pipeline/artalized_pipeline/state.py:incident_key` per the
    two-writer convention — both writers must derive byte-identical keys or a
    consumer's idempotency key splits between the engine-written and
    server-written record of the same failure.

    sha256 over the store's own dedupe triple
    ``(run_id, node_id, failure_signature)``, unit-separator joined, with a
    run-level incident hashing ``node_id`` as the empty string.
    """
    parts = (run_id, node_id if node_id is not None else "", failure_signature)
    return hashlib.sha256("\x1f".join(parts).encode("utf-8")).hexdigest()


def _incident_row_to_dict(row: sqlite3.Row) -> dict:
    """Render an ``engine_incidents`` row, restoring the ``None`` node id.

    Mirrors `pipeline/artalized_pipeline/state.py:_incident_row_to_dict` per the two-writer
    convention (bug-003): run-level incidents store ``node_id`` as ``''`` so
    the UNIQUE dedupe constraint covers them; readers see ``None`` again, and
    both renderers attach the same content-derived ``incident_key`` so the
    identity a consumer keys on does not depend on which reader produced the
    record.
    """
    record = dict(row)
    if record.get("node_id") == "":
        record["node_id"] = None
    record["node_type"] = current_node_type(record.get("node_type"))
    record["incident_key"] = incident_key(
        record["run_id"], record["node_id"], record["failure_signature"]
    )
    return record


def _attach_node_short_ids(conn: sqlite3.Connection, records: list[dict]) -> None:
    """Translate each incident's stored ``node_id`` to its DAG short id, in place.

    REQ-UI-078 bug-001: ``engine_incidents.node_id`` is the engine's storage
    key -- the UUID declared via a node's ``uuid:`` sibling when present, else
    already the short id. Every DAG-node-keyed UI signal (badges, node
    selection, ``incidentsForNode``) is keyed by the short id from
    ``dag_snapshot.nodes[].id``, which :meth:`RunMonitorStore.get_dag_with_states`
    resolves via the same ``short_id`` / ``node_id`` coalesce this mirrors. Left
    untranslated, an incident on a ``uuid:``-sibling node never matches its DAG
    node and the Incidents block silently never renders. ``incident_key`` is
    computed from the raw storage key before this runs (see
    ``_incident_row_to_dict``), matching the engine's own dedup contract, so
    only the display-facing ``node_id`` changes here.

    A node without a ``uuid:`` sibling has no ``short_id`` row (NULL), so the
    lookup misses and the original ``node_id`` -- already the short id --
    passes through unchanged; a run-level incident (``node_id is None``) is
    skipped outright.
    """
    short_ids_by_run: dict[str, dict[str, str]] = {}
    for record in records:
        node_id = record.get("node_id")
        if node_id is None:
            continue
        run_id = record["run_id"]
        if run_id not in short_ids_by_run:
            rows = conn.execute(
                "SELECT node_id, short_id FROM node_runs "
                "WHERE run_id = ? AND short_id IS NOT NULL AND short_id != ''",
                (run_id,),
            ).fetchall()
            short_ids_by_run[run_id] = {r["node_id"]: r["short_id"] for r in rows}
        record["node_id"] = short_ids_by_run[run_id].get(node_id, node_id)


# A sub-pipeline incident carries the composite ``<run id>/<invocation node>``
# scope as its ``run_id``; the owning run row is keyed by the segment before the
# first ``/``. Applied to ``engine_incidents.run_id`` (aliased ``incident``).
_INCIDENT_ROOT_RUN_ID_SQL = (
    "CASE WHEN instr(incident.run_id, '/') > 0 "
    "THEN substr(incident.run_id, 1, instr(incident.run_id, '/') - 1) "
    "ELSE incident.run_id END"
)

# The project-scope predicate of ``list_runs`` / ``get_run_with_node_runs``,
# applied to the run an incident belongs to: the run's pipeline lives in the
# workspace the project registered.
_INCIDENT_PROJECT_SCOPE_SQL = (
    "EXISTS (SELECT 1 FROM runs r"
    " JOIN pipelines p ON p.id = r.pipeline_id"
    " JOIN projects pr ON rtrim(p.workspace_path, '/') = rtrim(pr.workspace_path, '/')"
    f" WHERE r.id = {_INCIDENT_ROOT_RUN_ID_SQL} AND pr.id = ?)"
)


def _root_run_id(run_id: str) -> str:
    """Return the run row id behind an incident's (possibly composite) run id."""
    return run_id.split("/", 1)[0]


def _attach_run_pipeline_ids(conn: sqlite3.Connection, records: list[dict]) -> None:
    """Attach ``run_pipeline_id`` -- the owning run's registry pipeline id -- in place.

    An incident's stored ``pipeline_id`` is the engine-config id, which never
    matches a registry pipeline id, so a client cannot open the run's pipeline
    from it. The value is ``None`` when the run row no longer exists.
    """
    pipeline_ids_by_run: dict[str, str | None] = {}
    for record in records:
        root_run_id = _root_run_id(record["run_id"])
        if root_run_id not in pipeline_ids_by_run:
            row = conn.execute(
                "SELECT pipeline_id FROM runs WHERE id = ?", (root_run_id,)
            ).fetchone()
            pipeline_ids_by_run[root_run_id] = row["pipeline_id"] if row else None
        record["run_pipeline_id"] = pipeline_ids_by_run[root_run_id]


def canonicalize_timestamp(value: datetime) -> str:
    """Render a datetime in the canonical stored timestamp form.

    Single source of truth for the stored timestamp representation used by every
    timestamp column this module writes. Converts to UTC and emits a
    `Z`-suffixed, fixed 6-digit-microsecond ISO-8601 string so lexicographic
    text order equals chronological order. A tz-naive input is assumed UTC.
    """
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    else:
        value = value.astimezone(timezone.utc)
    return value.isoformat(timespec=_CANONICAL_TIMESPEC).replace("+00:00", "Z")


def canonicalize_timestamp_text(value: str) -> str | None:
    """Normalize an ISO-8601 string to the canonical stored timestamp form.

    Returns ``None`` when ``value`` is not a valid ISO-8601 timestamp. This is
    the comparison contract for `since`/`until` range bounds: a caller filtering
    `runs.start_timestamp` normalizes its bound through this function so the
    lexicographic SQL comparison is chronologically correct regardless of the
    bound's incoming form (a numeric `+00:00`/`+02:00` offset, or no
    microseconds). Colocating it with `canonicalize_timestamp` guarantees the
    rendering the store writes and the rendering the filter compares against can
    never desync -- the leak that previously lived as a hard-coded assumption in
    the API layer (arch-002).
    """
    try:
        parsed = datetime.fromisoformat(value)
    except (ValueError, TypeError):
        return None
    return canonicalize_timestamp(parsed)


def _now_iso8601() -> str:
    return canonicalize_timestamp(datetime.now(timezone.utc))


def _migrate_failure_reason_columns(conn: sqlite3.Connection) -> None:
    """Add the `failure_reason` column to `runs` / `node_runs` when missing.

    REQ-SERVER-016 added the column to both tables. `CREATE TABLE IF NOT
    EXISTS` is a no-op against pre-existing databases, so DBs created by
    earlier artalized versions never receive the new column and the
    startup recovery sweep (`recover_orphaned_runs`) raises
    `OperationalError: no such column: failure_reason`. This brings the
    schema forward without data loss.
    """
    for table in ("runs", "node_runs"):
        columns = {row["name"] for row in conn.execute(f"PRAGMA table_info({table})")}
        if "failure_reason" not in columns:
            conn.execute(f"ALTER TABLE {table} ADD COLUMN failure_reason TEXT")


def _migrate_runs_failure_kind(conn: sqlite3.Connection) -> None:
    """Add the `failure_kind` column to `runs` when missing.

    Mirror of `pipeline/artalized_pipeline/identity.py:_migrate_runs_failure_kind`
    per the two-writer convention. REQ-PIPELINE-056 records a machine-readable
    classification alongside the failure message; DBs created by earlier
    artalized versions never receive the column via `CREATE TABLE IF NOT
    EXISTS`, and an absent column reads as "unclassified".
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    if "failure_kind" not in columns:
        conn.execute("ALTER TABLE runs ADD COLUMN failure_kind TEXT")


def _migrate_runs_validation_errors(conn: sqlite3.Connection) -> None:
    """Add the `validation_errors` column to `runs` when missing.

    Mirror of `pipeline/artalized_pipeline/identity.py:_migrate_runs_validation_errors`
    per the two-writer convention. REQ-PLATFORM-075 stores a startup refusal's
    structured issues (JSON array of `{"reason", "remedy"}`) there; an absent
    column reads as "no structured issues".
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    if "validation_errors" not in columns:
        conn.execute("ALTER TABLE runs ADD COLUMN validation_errors TEXT")


def _migrate_runs_invocation_context(conn: sqlite3.Connection) -> None:
    """Add the `invocation_context` column to `runs` when missing.

    Mirror of `pipeline/artalized_pipeline/identity.py:_migrate_runs_invocation_context` per
    the two-writer convention. REQ-CLI-018 attaches a versioned
    invocation-context contract to terminal-triggered runs; DBs created by
    earlier artalized versions never receive the column via `CREATE TABLE IF
    NOT EXISTS`, and an absent column reads as "no context".
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    if "invocation_context" not in columns:
        conn.execute("ALTER TABLE runs ADD COLUMN invocation_context TEXT")


def _migrate_runs_result(conn: sqlite3.Connection) -> None:
    """Add the `result` column to `runs` when missing.

    Mirror of `pipeline/artalized_pipeline/identity.py:_migrate_runs_result`
    per the two-writer convention. The engine resolves and persists the run
    result at successful completion; an absent column/value reads as "no
    result recorded".
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    if "result" not in columns:
        conn.execute("ALTER TABLE runs ADD COLUMN result TEXT")


def _migrate_runs_run_control(conn: sqlite3.Connection) -> None:
    """Add the run-level control columns to `runs` when missing (REQ-PIPELINE-126).

    Mirror of `pipeline/artalized_pipeline/identity.py:_migrate_runs_run_control`
    per the two-writer convention: `non_interactive` (the run has no human) and
    `end_status` / `end_message` (the ending a node declared for the run).
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    for column, declared_type in (
        ("non_interactive", "INTEGER"),
        ("end_status", "TEXT"),
        ("end_message", "TEXT"),
    ):
        if column not in columns:
            conn.execute(f"ALTER TABLE runs ADD COLUMN {column} {declared_type}")


def _migrate_runs_spend_cap(conn: sqlite3.Connection) -> None:
    """Add the `spend_cap_tokens` column to `runs` when missing (REQ-PIPELINE-152).

    The run-level cap on measured tokens the engine enforces before each agent
    session of a fan-out branch; NULL means no cap. Mirror of
    `pipeline/artalized_pipeline/identity.py:_migrate_runs_spend_cap` per the
    two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    if "spend_cap_tokens" not in columns:
        conn.execute("ALTER TABLE runs ADD COLUMN spend_cap_tokens INTEGER")


def _migrate_runs_binding_profile(conn: sqlite3.Connection) -> None:
    """Add the `binding_profile` column to `runs` when missing.

    REQ-UI-064 AC-004: persists the binding profile a run was actually
    triggered with (`mock` / `default` / a further named profile) so the
    monitor renders it from server truth instead of inferring it from the
    pipeline's declared default. Mirror of
    `pipeline/artalized_pipeline/identity.py:_migrate_runs_binding_profile`
    per the two-writer convention. `CREATE TABLE IF NOT EXISTS` is a no-op
    against pre-existing databases, so DBs created by earlier artalized
    versions never receive the new column; a NULL value renders as
    unknown/absent rather than a wrong value.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    if "binding_profile" not in columns:
        conn.execute("ALTER TABLE runs ADD COLUMN binding_profile TEXT")


def _migrate_runs_replay_columns(conn: sqlite3.Connection) -> None:
    """Add the replay link columns to `runs` when missing (REQ-PIPELINE-108).

    `replay_of_node_run_id` marks a run as a replay of that recorded node
    execution, which keeps it out of node history and analytics by default;
    `replay_comparison_id` points at the stored comparison the run produced.
    Mirrors the same migration in `pipeline/artalized_pipeline/identity.py` per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    for name in ("replay_of_node_run_id", "replay_comparison_id"):
        if name not in columns:
            conn.execute(f"ALTER TABLE runs ADD COLUMN {name} TEXT")


def _migrate_runs_run_level_controls(conn: sqlite3.Connection) -> None:
    """Add the `max_retries` and `timeout_seconds` columns to `runs` when missing.

    REQ-CLI-028 AC-002: a trigger may choose a run-level retry limit and a
    run-level compute timeout; the run row records both so every client sees
    what governed the run. NULL means the pipeline-level retry limit applied and
    the run had no compute limit of its own. Mirror of
    `pipeline/artalized_pipeline/identity.py:_migrate_runs_run_level_controls`
    per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    if "max_retries" not in columns:
        conn.execute("ALTER TABLE runs ADD COLUMN max_retries INTEGER")
    if "timeout_seconds" not in columns:
        conn.execute("ALTER TABLE runs ADD COLUMN timeout_seconds INTEGER")


def _migrate_runs_audit_option(conn: sqlite3.Connection) -> None:
    """Add the `audit_option` column to `runs` when missing (REQ-PIPELINE-107 AC-001).

    JSON of the option (scopes and agent sample) a run of the removed per-run
    audit was started with; NULL means it had none. No new run gets one
    (REQ-PIPELINE-152); the column stays so recorded audits remain readable.
    Mirror of
    `pipeline/artalized_pipeline/identity.py:_migrate_runs_audit_option` per the
    two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    if "audit_option" not in columns:
        conn.execute("ALTER TABLE runs ADD COLUMN audit_option TEXT")


def _migrate_runs_applied_overlays(conn: sqlite3.Connection) -> None:
    """Add the `applied_overlays` column to `runs` when missing (REQ-PIPELINE-120).

    JSON list of the project overlays a run applied; NULL means none. Mirror of
    `pipeline/artalized_pipeline/identity.py:_migrate_runs_applied_overlays` per
    the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    if "applied_overlays" not in columns:
        conn.execute("ALTER TABLE runs ADD COLUMN applied_overlays TEXT")


def _migrate_runs_agent_context_sources(conn: sqlite3.Connection) -> None:
    """Add the `agent_context_sources` column to `runs` when missing (REQ-PIPELINE-124).

    JSON object of each node's effective context sources and their level; NULL
    means none recorded. Mirror of
    `pipeline/artalized_pipeline/identity.py:_migrate_runs_agent_context_sources`
    per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    if "agent_context_sources" not in columns:
        conn.execute("ALTER TABLE runs ADD COLUMN agent_context_sources TEXT")


def _migrate_runs_resolved_config(conn: sqlite3.Connection) -> None:
    """Add the `resolved_config` column to `runs` when missing (REQ-PIPELINE-141).

    JSON object `{"sources": {pack: {setting id: workspace value}}, "source_files":
    {pack: [{file, status, reason}]}, "pipelines":
    {pipeline id: {setting id: {value, origin}}}}`; NULL means none recorded. Mirrors
    `pipeline/artalized_pipeline/identity.py:_migrate_runs_resolved_config` per the
    two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    if "resolved_config" not in columns:
        conn.execute("ALTER TABLE runs ADD COLUMN resolved_config TEXT")


def _migrate_runs_watchdog_state(conn: sqlite3.Connection) -> None:
    """Add the `watchdog_state` column to `runs` when missing (REQ-CLI-035).

    JSON object `{"enabled", "active", "inactive_reason"}` the engine records
    once per run; NULL means no watchdog declared or a run recorded before the
    column existed. Mirror of
    `pipeline/artalized_pipeline/identity.py:_migrate_runs_watchdog_state` per
    the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    if "watchdog_state" not in columns:
        conn.execute("ALTER TABLE runs ADD COLUMN watchdog_state TEXT")


def _migrate_runs_continuation_columns(conn: sqlite3.Connection) -> None:
    """Add the continuation columns to `runs` when missing (REQ-PIPELINE-134).

    Mirror of `pipeline/artalized_pipeline/identity.py:_migrate_runs_continuation_columns`
    per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    for name, ddl in (
        ("is_continuation", "INTEGER NOT NULL DEFAULT 0"),
        ("continuation_rerun", "TEXT"),
        ("workspace_state", "TEXT"),
        ("workspace_acceptance", "TEXT"),
    ):
        if name not in columns:
            conn.execute(f"ALTER TABLE runs ADD COLUMN {name} {ddl}")


def _migrate_runs_entry_plan_columns(conn: sqlite3.Connection) -> None:
    """Add the entry-plan columns to `runs` when missing (REQ-PIPELINE-136).

    Mirror of `pipeline/artalized_pipeline/identity.py:_migrate_runs_entry_plan_columns`
    per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    for name, ddl in (
        ("entry_plan", "TEXT"),
        ("entry_plan_executable", "TEXT"),
        ("started_from_entry_plan", "INTEGER NOT NULL DEFAULT 0"),
        ("fresh_over_existing_work", "INTEGER NOT NULL DEFAULT 0"),
    ):
        if name not in columns:
            conn.execute(f"ALTER TABLE runs ADD COLUMN {name} {ddl}")


def _migrate_node_runs_assumed_column(conn: sqlite3.Connection) -> None:
    """Add the `assumed` column to `node_runs` when missing (REQ-PIPELINE-136).

    Mirror of `pipeline/artalized_pipeline/identity.py:_migrate_node_runs_assumed`
    per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    if "assumed" not in columns:
        conn.execute("ALTER TABLE node_runs ADD COLUMN assumed INTEGER NOT NULL DEFAULT 0")


def _migrate_node_runs_reused_from_column(conn: sqlite3.Connection) -> None:
    """Add the `reused_from_node_run_id` column to `node_runs` when missing (REQ-PIPELINE-134).

    Mirror of `pipeline/artalized_pipeline/identity.py:_migrate_node_runs_reused_from`
    per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    if "reused_from_node_run_id" not in columns:
        conn.execute("ALTER TABLE node_runs ADD COLUMN reused_from_node_run_id TEXT")


def _migrate_runs_origin_url(conn: sqlite3.Connection) -> None:
    """Add the `origin_url` column to `runs` when missing (REQ-SECURITY-012).

    The workspace origin URL the engine captured when the run started. Mirror of
    `pipeline/artalized_pipeline/identity.py:_migrate_runs_origin_url` per the
    two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    if "origin_url" not in columns:
        conn.execute("ALTER TABLE runs ADD COLUMN origin_url TEXT")


def _migrate_runs_concurrency_key(conn: sqlite3.Connection) -> None:
    """Add the `concurrency_key` column to `runs` when missing (REQ-PIPELINE-140).

    Mirror of `pipeline/artalized_pipeline/identity.py:_migrate_runs_concurrency_key`
    per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    if "concurrency_key" not in columns:
        conn.execute("ALTER TABLE runs ADD COLUMN concurrency_key TEXT")


_AUDIT_VERDICT_TABLE_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
    id                  TEXT PRIMARY KEY,
    audited_run_id      TEXT NOT NULL REFERENCES runs (id),
    node_run_id         TEXT NOT NULL REFERENCES node_runs (id),
    scope               TEXT NOT NULL CHECK (
        scope IN ('intent', 'correctness', 'efficiency', 'fit', 'robustness')
    ),
    scope_version       INTEGER NOT NULL,
    verdict             TEXT NOT NULL CHECK (
        verdict IN ('pass', 'finding', 'unauditable', 'cached')
    ),
    severity            TEXT CHECK (severity IS NULL OR severity IN ('info', 'warn', 'fail')),
    reason              TEXT,
    origin              TEXT CHECK (
        origin IS NULL OR origin IN (
            'assistant_base', 'workspace_or_framework_context',
            'projection_or_topology', 'engine'
        )
    ),
    handbook_rule       TEXT,
    proposal            TEXT,
    evidence            TEXT,
    cached_from_node_run_id TEXT,
    cached_verdict      TEXT CHECK (cached_verdict IS NULL OR cached_verdict IN ('pass', 'finding')),
    inputs_digest       TEXT,
    audit_node_run_id   TEXT,
    deep_audit_id       TEXT,
    created_at          TEXT NOT NULL
);
"""


# One verdict per execution and scope within each audit: the historic per-run audit is one,
# and every deep audit is its own, so a node can be judged again on the same executions.
_AUDIT_VERDICT_INDEXES_DDL = """
CREATE INDEX IF NOT EXISTS idx_audit_verdicts_run ON node_run_audit_verdicts (audited_run_id);
CREATE UNIQUE INDEX IF NOT EXISTS idx_audit_verdicts_per_run_scope
    ON node_run_audit_verdicts (node_run_id, scope) WHERE deep_audit_id IS NULL;
CREATE UNIQUE INDEX IF NOT EXISTS idx_audit_verdicts_deep_scope
    ON node_run_audit_verdicts (deep_audit_id, node_run_id, scope)
    WHERE deep_audit_id IS NOT NULL;
"""


_AUDIT_SCHEMA_DDL = """
CREATE TABLE IF NOT EXISTS run_audits (
    audited_run_id TEXT PRIMARY KEY REFERENCES runs (id),
    audit_run_id   TEXT REFERENCES runs (id),
    status         TEXT NOT NULL CHECK (
        status IN ('pending', 'running', 'completed', 'failed', 'unavailable')
    ),
    status_reason  TEXT,
    scopes         TEXT,
    agent_sample   INTEGER,
    items_total    INTEGER,
    items_done     INTEGER,
    created_at     TEXT NOT NULL,
    updated_at     TEXT NOT NULL
);

-- The audit's measured token cost of one execution: one auditor session judges every
-- scope of an execution, so the cost belongs to the execution, never to a scope.
CREATE TABLE IF NOT EXISTS node_run_audit_costs (
    node_run_id         TEXT PRIMARY KEY REFERENCES node_runs (id),
    audited_run_id      TEXT NOT NULL REFERENCES runs (id),
    audit_node_run_id   TEXT,
    audit_input_tokens          INTEGER,
    audit_output_tokens         INTEGER,
    audit_cache_creation_tokens INTEGER,
    audit_cache_read_tokens     INTEGER,
    audit_thinking_tokens       INTEGER,
    created_at          TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS node_audit_cache (
    definition_hash TEXT NOT NULL,
    inputs_digest   TEXT NOT NULL DEFAULT '',
    scope           TEXT NOT NULL,
    scope_version   INTEGER NOT NULL,
    verdict_id      TEXT NOT NULL REFERENCES node_run_audit_verdicts (id),
    sample_count    INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (definition_hash, inputs_digest, scope, scope_version)
);
"""


_DEEP_AUDIT_SCHEMA_DDL = """
CREATE TABLE IF NOT EXISTS deep_audit_plans (
    id                  TEXT PRIMARY KEY,
    project_id          TEXT NOT NULL,
    pipeline_id         TEXT NOT NULL,
    status              TEXT NOT NULL CHECK (
        status IN ('proposed', 'approved', 'running', 'completed', 'failed', 'superseded')
    ),
    plan                TEXT NOT NULL,
    cap_tokens          INTEGER,
    approved_cap_tokens INTEGER,
    dropped_nodes       TEXT,
    evidence_fingerprint TEXT,
    audit_run_id        TEXT,
    superseded_by       TEXT,
    not_covered         TEXT,
    status_reason       TEXT,
    created_at          TEXT NOT NULL,
    updated_at          TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_deep_audit_plans_pipeline ON deep_audit_plans (pipeline_id);

-- The measured token cost of one auditor session of a deep audit: it belongs to the deep
-- audit and the node it judged, never to an audited run.
CREATE TABLE IF NOT EXISTS deep_audit_costs (
    deep_audit_id       TEXT NOT NULL REFERENCES deep_audit_plans (id),
    audit_node_run_id   TEXT,
    node_identity       TEXT NOT NULL,
    definition_hash     TEXT,
    model_tier          TEXT,
    input_tokens          INTEGER,
    output_tokens         INTEGER,
    cache_creation_tokens INTEGER,
    cache_read_tokens     INTEGER,
    thinking_tokens       INTEGER,
    created_at          TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_deep_audit_costs_audit ON deep_audit_costs (deep_audit_id);

-- A deep verdict judges a node across several executions; `node_run_audit_verdicts.node_run_id`
-- holds the first and this table the full set. No foreign key on `node_run_id`: retention
-- prunes the rows itself.
CREATE TABLE IF NOT EXISTS deep_verdict_executions (
    verdict_id  TEXT NOT NULL REFERENCES node_run_audit_verdicts (id),
    node_run_id TEXT NOT NULL,
    position    INTEGER NOT NULL,
    PRIMARY KEY (verdict_id, node_run_id)
);

CREATE INDEX IF NOT EXISTS idx_deep_verdict_executions_node_run
    ON deep_verdict_executions (node_run_id);
"""


_REPAIR_INTEGRATION_SCHEMA_DDL = """
CREATE TABLE IF NOT EXISTS repair_integrations (
    id                    TEXT PRIMARY KEY,
    finding_path          TEXT NOT NULL UNIQUE,
    source_run_id         TEXT NOT NULL REFERENCES runs (id),
    source_node_run_id    TEXT NOT NULL REFERENCES node_runs (id),
    integration_pipeline  TEXT NOT NULL,
    status                TEXT NOT NULL CHECK (status IN ('starting', 'started', 'not_started')),
    reason                TEXT,
    integration_run_id    TEXT REFERENCES runs (id),
    created_at            TEXT NOT NULL,
    updated_at            TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_repair_integrations_node_run
    ON repair_integrations (source_node_run_id);
"""


def _migrate_repair_integration_table(conn: sqlite3.Connection) -> None:
    """Create the server-owned repair-integration table (REQ-PIPELINE-123), idempotently.

    One row per repair finding, claimed before the integration run is started: the UNIQUE
    finding path is what keeps a re-delivered terminal notification, a restart and a retried
    attempt chain from starting a second integration run for the same finding. The engine
    only writes the `repair_finding` marker into a node run's `output_detail` and never reads
    or writes this table, so it is exempt from the two-writer convention and has no mirror in
    `pipeline/artalized_pipeline/identity.py`.
    """
    conn.executescript(_REPAIR_INTEGRATION_SCHEMA_DDL)


_AUDIT_PATCH_SCHEMA_DDL = """
CREATE TABLE IF NOT EXISTS audit_patch_plans (
    id                  TEXT PRIMARY KEY,
    project_id          TEXT NOT NULL,
    deep_audit_id       TEXT NOT NULL REFERENCES deep_audit_plans (id),
    status              TEXT NOT NULL CHECK (
        status IN ('proposed', 'approved', 'running', 'completed', 'failed')
    ),
    plan                TEXT NOT NULL,
    cap_tokens          INTEGER,
    approved_cap_tokens INTEGER,
    dropped             TEXT,
    author_run_id       TEXT,
    status_reason       TEXT,
    created_at          TEXT NOT NULL,
    updated_at          TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_audit_patch_plans_deep_audit
    ON audit_patch_plans (deep_audit_id);

CREATE TABLE IF NOT EXISTS audit_patches (
    id                     TEXT PRIMARY KEY,
    plan_id                TEXT NOT NULL REFERENCES audit_patch_plans (id),
    project_id             TEXT NOT NULL,
    deep_audit_id          TEXT NOT NULL REFERENCES deep_audit_plans (id),
    verdict_id             TEXT NOT NULL REFERENCES node_run_audit_verdicts (id),
    node_identity          TEXT NOT NULL,
    scope                  TEXT NOT NULL,
    judged_definition_hash TEXT,
    status                 TEXT NOT NULL CHECK (
        status IN ('authoring', 'replaying', 'judging', 'proven', 'unproven', 'not_patched')
    ),
    reason                 TEXT,
    author_run_id          TEXT,
    patch                  TEXT,
    comparison_ids         TEXT,
    judge_run_ids          TEXT,
    steps                  TEXT,
    decision               TEXT,
    finding_path           TEXT,
    finding_digest         TEXT,
    integration_reason     TEXT,
    created_at             TEXT NOT NULL,
    updated_at             TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_audit_patches_plan ON audit_patches (plan_id);
CREATE INDEX IF NOT EXISTS idx_audit_patches_deep_audit ON audit_patches (deep_audit_id);
CREATE INDEX IF NOT EXISTS idx_audit_patches_verdict ON audit_patches (verdict_id);
CREATE UNIQUE INDEX IF NOT EXISTS idx_audit_patches_proven_verdict
    ON audit_patches (verdict_id) WHERE status = 'proven';
"""


def _migrate_audit_patch_tables(conn: sqlite3.Connection) -> None:
    """Create the server-owned audit-patch tables (REQ-PIPELINE-109), idempotently.

    `audit_patch_plans` holds one row per request to patch deep-audit findings,
    `audit_patches` one row per finding. The partial unique index allows one `proven` patch
    per verdict, which is what bounds a finding to one integration: the integration claim is
    unique per finding path only, and each patch has a path of its own. The engine never
    reads or writes these tables, so they are exempt from the two-writer convention and have
    no mirror in `pipeline/artalized_pipeline/identity.py`.
    """
    conn.executescript(_AUDIT_PATCH_SCHEMA_DDL)


def _migrate_audit_tables(conn: sqlite3.Connection) -> None:
    """Create the server-owned run-audit tables (REQ-PIPELINE-107), idempotently.

    The engine never reads or writes them, so unlike the run and node-run columns they have no mirror in
    `pipeline/artalized_pipeline/identity.py`.

    A database created before the inputs digest joined the cache key carries a
    `node_audit_cache` with the three-column primary key; it is rebuilt with the
    digest column, its rows keeping the empty digest (the key agent nodes use).
    A deterministic entry under the empty digest is never hit, so such a row
    simply goes unused.

    A per-run audit the removal (REQ-PIPELINE-152) left unfinished is settled `unavailable`:
    nothing resumes it.
    """
    cache_columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_audit_cache)")}
    legacy_cache = bool(cache_columns) and "inputs_digest" not in cache_columns
    if legacy_cache:
        conn.execute("ALTER TABLE node_audit_cache RENAME TO node_audit_cache_legacy")
    conn.executescript(_AUDIT_VERDICT_TABLE_DDL.format(table="node_run_audit_verdicts"))
    conn.executescript(_AUDIT_SCHEMA_DDL)
    conn.execute(
        "UPDATE run_audits SET status = 'unavailable', status_reason = ?, updated_at = ? "
        "WHERE status IN ('pending', 'running')",
        (PER_RUN_AUDIT_REMOVED_REASON, _now_iso8601()),
    )
    if legacy_cache:
        conn.execute(
            "INSERT INTO node_audit_cache "
            "(definition_hash, inputs_digest, scope, scope_version, verdict_id, sample_count) "
            "SELECT definition_hash, '', scope, scope_version, verdict_id, sample_count "
            "FROM node_audit_cache_legacy"
        )
        conn.execute("DROP TABLE node_audit_cache_legacy")
    verdict_columns = {
        row["name"] for row in conn.execute("PRAGMA table_info(node_run_audit_verdicts)")
    }
    if "inputs_digest" not in verdict_columns:
        conn.execute("ALTER TABLE node_run_audit_verdicts ADD COLUMN inputs_digest TEXT")
    if "deep_audit_id" not in verdict_columns:
        conn.execute("ALTER TABLE node_run_audit_verdicts ADD COLUMN deep_audit_id TEXT")
    conn.executescript(_DEEP_AUDIT_SCHEMA_DDL)
    if "audit_input_tokens" in verdict_columns:
        _move_audit_tokens_to_executions(conn)
    if "cached_verdict" not in verdict_columns:
        # A `cached` verdict recorded before the column existed takes the verdict of the
        # execution it reused, which is still recorded beside it under the same scope.
        conn.execute("ALTER TABLE node_run_audit_verdicts ADD COLUMN cached_verdict TEXT")
        conn.execute(
            "UPDATE node_run_audit_verdicts SET cached_verdict = ("
            "SELECT source.verdict FROM node_run_audit_verdicts source "
            "WHERE source.node_run_id = node_run_audit_verdicts.cached_from_node_run_id "
            "AND source.scope = node_run_audit_verdicts.scope "
            "AND source.verdict IN ('pass', 'finding')) "
            "WHERE verdict = 'cached'"
        )
    _rebuild_verdicts_without_execution_scope_constraint(conn)
    conn.executescript(_AUDIT_VERDICT_INDEXES_DDL)


def _rebuild_verdicts_without_execution_scope_constraint(conn: sqlite3.Connection) -> None:
    """Drop the table-level `UNIQUE (node_run_id, scope)` of an older verdict table.

    It refused the verdicts of a second audit of the same execution. SQLite cannot drop a
    table constraint, so the table is rebuilt; the partial unique indexes replace it.
    Foreign keys are off during the swap because other tables reference this one, and the
    pragma is ignored inside a transaction, so an open one is committed first.
    """
    constrained = any(
        row["origin"] == "u" for row in conn.execute("PRAGMA index_list(node_run_audit_verdicts)")
    )
    if not constrained:
        return
    conn.commit()
    conn.execute("PRAGMA foreign_keys = OFF")
    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(_AUDIT_VERDICT_TABLE_DDL.format(table="node_run_audit_verdicts_new"))
        columns = ", ".join(
            row["name"] for row in conn.execute("PRAGMA table_info(node_run_audit_verdicts_new)")
        )
        conn.execute(
            f"INSERT INTO node_run_audit_verdicts_new ({columns}) "
            f"SELECT {columns} FROM node_run_audit_verdicts ORDER BY rowid"
        )
        conn.execute("DROP TABLE node_run_audit_verdicts")
        conn.execute("ALTER TABLE node_run_audit_verdicts_new RENAME TO node_run_audit_verdicts")
        conn.commit()
    except sqlite3.Error:
        conn.rollback()
        raise
    finally:
        conn.execute("PRAGMA foreign_keys = ON")


_LEGACY_VERDICT_TOKEN_COLUMNS = (
    "audit_input_tokens",
    "audit_output_tokens",
    "audit_cache_creation_tokens",
    "audit_cache_read_tokens",
    "audit_thinking_tokens",
)


def _move_audit_tokens_to_executions(conn: sqlite3.Connection) -> None:
    """Fold the per-verdict audit tokens of an older database into per-execution costs.

    An older auditor ran one session per execution and scope, each measured, so an
    execution's cost is the sum of what its sessions measured: a measured total,
    not an apportioned one. A kind none of them reported stays NULL.
    """
    sums = ", ".join(
        f"CASE WHEN COUNT({column}) = 0 THEN NULL ELSE SUM({column}) END"
        for column in _LEGACY_VERDICT_TOKEN_COLUMNS
    )
    conn.execute(
        "INSERT OR IGNORE INTO node_run_audit_costs (node_run_id, audited_run_id, "
        f"{', '.join(_LEGACY_VERDICT_TOKEN_COLUMNS)}, created_at) "
        f"SELECT node_run_id, MIN(audited_run_id), {sums}, MIN(created_at) "
        "FROM node_run_audit_verdicts WHERE verdict IN ('pass', 'finding', 'unauditable') "
        "AND audit_node_run_id IS NOT NULL GROUP BY node_run_id"
    )
    for column in _LEGACY_VERDICT_TOKEN_COLUMNS:
        conn.execute(f"ALTER TABLE node_run_audit_verdicts DROP COLUMN {column}")


def _migrate_dag_snapshots_sub_dags(conn: sqlite3.Connection) -> None:
    """Add the `sub_dags` column to `dag_snapshots` when missing (REQ-UI-113).

    The column holds the callee DAGs of the snapshot's `pipeline` nodes, keyed by
    node id, so they never mix into the user-declared node config.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(dag_snapshots)")}
    if "sub_dags" not in columns:
        conn.execute("ALTER TABLE dag_snapshots ADD COLUMN sub_dags TEXT NOT NULL DEFAULT '{}'")


def _migrate_dag_snapshots_node_groups(conn: sqlite3.Connection) -> None:
    """Add the `node_groups` column to `dag_snapshots` when missing.

    The column holds the group parents of the snapshot's own pipeline; each
    embedded DAG in `sub_dags` carries its own under `groups`.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(dag_snapshots)")}
    if "node_groups" not in columns:
        conn.execute("ALTER TABLE dag_snapshots ADD COLUMN node_groups TEXT NOT NULL DEFAULT '{}'")


def _migrate_node_runs_short_id_column(conn: sqlite3.Connection) -> None:
    """Add the `short_id` column to `node_runs` when missing (REQ-PIPELINE-029).

    Mirror of `pipeline/artalized_pipeline/identity.py:_migrate_node_runs_short_id_column`
    per the two-writer convention. See that function's docstring for the
    motivation; in short, the engine's storage key flipped to UUID when a
    node declares a `uuid:` sibling, and the server needs the short ID
    alongside to map node_run rows back to the DAG snapshot's short-ID
    keys without re-parsing YAML. Legacy rows leave the column NULL and
    readers fall back to `node_id` (which IS the short ID for pre-PIPELINE-029
    data).
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    if "short_id" not in columns:
        conn.execute("ALTER TABLE node_runs ADD COLUMN short_id TEXT")


def _migrate_node_runs_output_columns(conn: sqlite3.Connection) -> None:
    """Add the `output` / `output_detail` columns to `node_runs` when missing.

    Mirror of `pipeline/artalized_pipeline/identity.py:_migrate_node_runs_output_columns`
    per the two-writer convention (REQ-PIPELINE-057). The engine writes per-
    node execution output and a type-specific detail blob on completion; the
    server reads them out via `runs.get` so the monitor renders real output
    for completed nodes. `CREATE TABLE IF NOT EXISTS` is a no-op on
    pre-existing DBs, so this PRAGMA-guarded migration brings the schema
    forward without data loss.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    if "output" not in columns:
        conn.execute("ALTER TABLE node_runs ADD COLUMN output TEXT")
    if "output_detail" not in columns:
        conn.execute("ALTER TABLE node_runs ADD COLUMN output_detail TEXT")


def _migrate_node_runs_variable_scope(conn: sqlite3.Connection) -> None:
    """Add the `variable_scope` column to `node_runs` when missing and backfill it.

    Mirror of `pipeline/artalized_pipeline/identity.py:_migrate_node_runs_variable_scope`
    per the two-writer convention (REQ-PIPELINE-030). The engine records the
    run-scoped variable namespace each node's inputs and outputs were written
    under -- the bare run id for a node of the triggered pipeline, a namespace
    qualified by the invoking node for a node inside a subpipeline. The server
    reads it as the addressing key for those variables, so `runs.get` can attach
    resolved inputs for a node on either side of a subpipeline boundary. `CREATE
    TABLE IF NOT EXISTS` is a no-op on pre-existing DBs, so this PRAGMA-guarded
    migration brings the schema forward without data loss.

    The column is also the boundary-membership discriminator (AC-010), and a
    NULL carries no side information: a subpipeline node run written before the
    column existed would read as a node of the invoking pipeline's own DAG and
    reproduce bug-010 verbatim on a migrated database. Adding the column
    therefore backfills every existing row with its bare `run_id`, which is
    exactly right: the column was introduced together with subpipeline variable
    scoping, so no row predating it can be sub-scoped. The backfill runs only on
    the ALTER branch, so it can never overwrite a scope a later engine wrote.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    if "variable_scope" not in columns:
        conn.execute("ALTER TABLE node_runs ADD COLUMN variable_scope TEXT")
        conn.execute("UPDATE node_runs SET variable_scope = run_id WHERE variable_scope IS NULL")


def _migrate_node_runs_failure_diagnostic(conn: sqlite3.Connection) -> None:
    """Add the `failure_diagnostic` column to `node_runs` when missing.

    Mirror of
    `pipeline/artalized_pipeline/identity.py:_migrate_node_runs_failure_diagnostic`
    per the two-writer convention (REQ-PIPELINE-072). The engine composes a
    terminally failed node's diagnostic payload (declared input/output
    contract beside observed values, granted capabilities) exactly once and
    persists it as a JSON blob in this column; the server reads it straight
    through as part of a `node_runs` row so `runs.get` -- and any add-on
    client reading the same public API -- surfaces the identical payload the
    UI's failed-node view renders. `NULL` on every row predating this column
    and on any successful node run, which never composes one.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    if "failure_diagnostic" not in columns:
        conn.execute("ALTER TABLE node_runs ADD COLUMN failure_diagnostic TEXT")


def _migrate_node_runs_pack_revision(conn: sqlite3.Connection) -> None:
    """Add the `pack_revision` column to `node_runs` when missing.

    Mirror of
    `pipeline/artalized_pipeline/identity.py:_migrate_node_runs_pack_revision`
    per the two-writer convention (REQ-PLATFORM-037 AC-005). The engine
    resolves and writes this column once, at the moment it creates the row
    for one node *attempt*; the server only ever reads it back as part of a
    `node_runs` row, the same way `runs.get` -- and any add-on client reading
    the same public API -- surfaces every other node-run field. `NULL` on
    every row predating this column and on any row for a node that belongs to
    no pack.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    if "pack_revision" not in columns:
        conn.execute("ALTER TABLE node_runs ADD COLUMN pack_revision TEXT")


def _migrate_node_runs_history_columns(conn: sqlite3.Connection) -> None:
    """Add the node-history columns and index to `node_runs` when missing (REQ-SERVER-039).

    Mirror of
    `pipeline/artalized_pipeline/identity.py:_migrate_node_runs_history_columns`
    per the two-writer convention. The engine writes `node_identity`,
    `definition_hash`, `execution_root_commit`, `sub_run_depth` and `node_type`
    (REQ-PIPELINE-107: the audits' execution classifier) once per attempt, and
    `stall_terminated_at` (REQ-PIPELINE-121) when it ends a stalled agent process; the server reads them for the node-history API and is the writer
    of `detail_pruned` via the size-cap pruner.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    for name, ddl in (
        ("node_identity", "TEXT"),
        ("definition_hash", "TEXT"),
        ("execution_root_commit", "TEXT"),
        ("sub_run_depth", "INTEGER NOT NULL DEFAULT 0"),
        ("detail_pruned", "INTEGER NOT NULL DEFAULT 0"),
        ("binding_profile", "TEXT"),
        ("node_type", "TEXT"),
        ("stall_terminated_at", "TEXT"),
    ):
        if name not in columns:
            conn.execute(f"ALTER TABLE node_runs ADD COLUMN {name} {ddl}")
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_node_runs_identity "
        "ON node_runs (node_identity, start_timestamp)"
    )


def _migrate_node_runs_pid_column(conn: sqlite3.Connection) -> None:
    """Add the `pid` column to `node_runs` when missing (REQ-PIPELINE-073).

    Mirror of `pipeline/artalized_pipeline/identity.py:_migrate_node_runs_pid_column`
    per the two-writer convention. The engine records the node's own OS
    subprocess pid at spawn time; `pause_node` reads this column back to
    signal the process directly. Unlike the engine's own copy of `node_runs`,
    the server's carries no CHECK constraint on `status`, so admitting the
    `'paused'` status value here needs no accompanying table-recreate
    migration -- a plain `UPDATE node_runs SET status = 'paused'` already
    succeeds against this table's schema.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    if "pid" not in columns:
        conn.execute("ALTER TABLE node_runs ADD COLUMN pid INTEGER")


def _migrate_node_runs_recovery_columns(conn: sqlite3.Connection) -> None:
    """Add the Agent Watchdog recovery counter columns to `node_runs` (REQ-UI-114).

    Mirror of `pipeline/artalized_pipeline/identity.py:_migrate_node_runs_recovery_columns`
    per the two-writer convention. The engine writes them from its recovery
    loop (`IdentityStore.record_node_run_recovery`); the server only reads
    them back into the public `recovery` object (`recovery_object`). The
    server's table carries no status CHECK, so admitting the `'recovering'`
    status needs no table rebuild here.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    for column, column_type in (
        ("recovery_attempt", "INTEGER"),
        ("recovery_max_attempts", "INTEGER"),
        ("recovery_binding", "TEXT"),
    ):
        if column not in columns:
            conn.execute(f"ALTER TABLE node_runs ADD COLUMN {column} {column_type}")


def _migrate_node_runs_served_by_column(conn: sqlite3.Connection) -> None:
    """Add the `served_by` column to `node_runs` when missing (REQ-FEATURE-004).

    Mirror of `pipeline/artalized_pipeline/identity.py:_migrate_node_runs_served_by`
    (the two-writer convention): `messages_api` or `claude_code_fallback` for a
    `single_shot` node run, NULL on every other node run.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    if "served_by" not in columns:
        conn.execute("ALTER TABLE node_runs ADD COLUMN served_by TEXT")


def _migrate_node_runs_batch_job_id_column(conn: sqlite3.Connection) -> None:
    """Add the `batch_job_id` column to `node_runs` when missing (REQ-PIPELINE-131).

    Mirror of `pipeline/artalized_pipeline/identity.py:_migrate_node_runs_batch_job_id`
    (the two-writer convention): links a batch node's request to its batch job.
    The server's `runs` and `node_runs` carry no status CHECK, so admitting the
    `waiting` and `waiting_for_batch` statuses needs no rebuild here.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    if "batch_job_id" not in columns:
        conn.execute("ALTER TABLE node_runs ADD COLUMN batch_job_id TEXT")


def _migrate_node_runs_prompt_resolution_column(conn: sqlite3.Connection) -> None:
    """Add the `prompt_resolution` column to `node_runs` when missing (REQ-PIPELINE-143).

    Mirror of `pipeline/artalized_pipeline/identity.py:_migrate_node_runs_prompt_resolution`
    (the two-writer convention): the engine's record of the config regions kept and dropped
    and the values substituted in an agent node's instruction text.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    if "prompt_resolution" not in columns:
        conn.execute("ALTER TABLE node_runs ADD COLUMN prompt_resolution TEXT")


def _migrate_node_runs_workspace_change_columns(conn: sqlite3.Connection) -> None:
    """Add the workspace-change columns to `node_runs` when missing (REQ-PIPELINE-151).

    Mirror of `pipeline/artalized_pipeline/identity.py:_migrate_node_runs_workspace_change`
    (the two-writer convention): the engine records, per execution, the workspace it ran in, the
    files it changed, the commits it made and the attribution of that change. NULL reads as
    unknown; the server only reads them for the pipeline audit.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    for name, ddl in (
        ("workspace_root", "TEXT"),
        ("workspace_files_changed", "INTEGER"),
        ("workspace_commits_made", "INTEGER"),
        ("workspace_change_attribution", "TEXT"),
    ):
        if name not in columns:
            conn.execute(f"ALTER TABLE node_runs ADD COLUMN {name} {ddl}")


def _migrate_batch_jobs_table(conn: sqlite3.Connection) -> None:
    """Create the `batch_jobs` table when missing (REQ-PIPELINE-131).

    Mirror of `pipeline/artalized_pipeline/identity.py:_migrate_batch_jobs_table`
    (the two-writer convention).
    """
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS batch_jobs (
            id             TEXT PRIMARY KEY,
            run_id         TEXT NOT NULL REFERENCES runs (id),
            node_id        TEXT NOT NULL,
            batch_id       TEXT NOT NULL,
            request_count  INTEGER NOT NULL,
            submitted_at   TEXT NOT NULL,
            status         TEXT NOT NULL CHECK (status IN ('in_progress', 'ended', 'cancelled')),
            ended_at       TEXT,
            UNIQUE (run_id, node_id)
        );

        CREATE INDEX IF NOT EXISTS idx_batch_jobs_status ON batch_jobs (status);
        """
    )


def _migrate_node_runs_recovery_outputs_column(conn: sqlite3.Connection) -> None:
    """Add the `recovery_outputs` column to `node_runs` when missing (REQ-UI-116).

    Mirror of `pipeline/artalized_pipeline/identity.py:_migrate_node_runs_recovery_outputs`
    (the two-writer convention): a JSON array of `{attempt, output}` entries, one per
    skill-bound Agent Watchdog recovery attempt.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    if "recovery_outputs" not in columns:
        conn.execute("ALTER TABLE node_runs ADD COLUMN recovery_outputs TEXT")


def _migrate_node_runs_item_key_column(conn: sqlite3.Connection) -> None:
    """Add the `item_key` column to `node_runs` when missing (REQ-BUG-021).

    Mirror of `pipeline/artalized_pipeline/identity.py:_migrate_node_runs_item_key`
    per the two-writer convention. The engine writes the fan-out branch's index
    path onto every interior-node row; the server only reads it back.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    if "item_key" not in columns:
        conn.execute("ALTER TABLE node_runs ADD COLUMN item_key TEXT")


def _migrate_node_runs_attempt_column(conn: sqlite3.Connection) -> None:
    """Add the `attempt` column to `node_runs` when missing.

    Mirror of `pipeline/artalized_pipeline/identity.py:_migrate_node_runs_attempt`
    per the two-writer convention (REQ-EXTENSION-026 AC-001). The engine
    writes this column once per attempt, at the moment it creates the row for
    that attempt; the server only ever reads it back, the same way it reads
    every other node-run field. Defaults every pre-existing row to `1` --
    a row written before this column existed is, by construction, a node's
    only (first) attempt.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    if "attempt" not in columns:
        conn.execute("ALTER TABLE node_runs ADD COLUMN attempt INTEGER NOT NULL DEFAULT 1")


def _migrate_node_runs_usage_columns(conn: sqlite3.Connection) -> None:
    """Add per-node usage/cost/served-model columns to `node_runs` when missing.

    Mirror of
    `pipeline/artalized_pipeline/identity.py:_migrate_node_runs_usage_columns`
    per the two-writer convention (REQ-PIPELINE-076). All seven columns are
    nullable with no default -- `NULL` is the distinguishable "the AI tool
    reported no usage" sentinel required by AC-005, and a measured zero is
    stored as `0`. The server only ever reads these back; these columns are
    now a derived cache recomputed from the `node_run_usage` ledger via
    `IdentityStore.refresh_node_run_usage_cache` (REQ-PIPELINE-082).
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    for column, column_type in (
        ("usage_input_tokens", "INTEGER"),
        ("usage_output_tokens", "INTEGER"),
        ("usage_cache_creation_tokens", "INTEGER"),
        ("usage_cache_read_tokens", "INTEGER"),
        ("usage_thinking_tokens", "INTEGER"),
        ("reported_cost", "REAL"),
        ("served_model", "TEXT"),
    ):
        if column not in columns:
            conn.execute(f"ALTER TABLE node_runs ADD COLUMN {column} {column_type}")


def _migrate_node_run_usage_table(conn: sqlite3.Connection) -> None:
    """Create the `node_run_usage` ledger and its append-only trigger.

    Mirror of
    `pipeline/artalized_pipeline/identity.py:_migrate_node_run_usage_table`
    per the two-writer convention (REQ-PIPELINE-082). `CREATE TABLE IF NOT
    EXISTS` is a no-op on pre-existing DBs, so this idempotent migration
    brings the schema forward.
    """
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS node_run_usage (
            id                          TEXT PRIMARY KEY,
            run_id                      TEXT NOT NULL REFERENCES runs (id),
            node_run_id                 TEXT NOT NULL REFERENCES node_runs (id),
            node_id                     TEXT NOT NULL,
            attempt_number              INTEGER NOT NULL,
            invocation_kind             TEXT NOT NULL,
            outcome_status              TEXT NOT NULL,
            usage_reported               INTEGER NOT NULL,
            usage_input_tokens          INTEGER,
            usage_output_tokens         INTEGER,
            usage_cache_creation_tokens INTEGER,
            usage_cache_read_tokens     INTEGER,
            usage_thinking_tokens       INTEGER,
            reported_cost               REAL,
            served_model                TEXT,
            toplevel_input_tokens       INTEGER,
            toplevel_output_tokens      INTEGER,
            toplevel_cost               REAL,
            cache_lapse_predecessor     TEXT,
            cache_lapse_elapsed_seconds REAL,
            cache_lapse_ttl_seconds     INTEGER,
            created_at                  TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_node_run_usage_run ON node_run_usage (run_id);
        CREATE INDEX IF NOT EXISTS idx_node_run_usage_node_run ON node_run_usage (node_run_id);

        CREATE TRIGGER IF NOT EXISTS trg_node_run_usage_append_only
        BEFORE UPDATE ON node_run_usage
        BEGIN
            SELECT RAISE(ABORT, 'node_run_usage is append-only; updates are not permitted');
        END;
        """
    )


def _migrate_node_run_offered_context_table(conn: sqlite3.Connection) -> None:
    """Create the REQ-PLATFORM-062 `node_run_offered_context` table (idempotent).

    Mirrors `pipeline/artalized_pipeline/identity.py:_migrate_node_run_offered_context_table`.
    """
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS node_run_offered_context (
            id                 TEXT PRIMARY KEY,
            run_id             TEXT NOT NULL REFERENCES runs (id),
            node_run_id        TEXT NOT NULL REFERENCES node_runs (id),
            node_id            TEXT NOT NULL,
            attempt_number     INTEGER NOT NULL,
            source             TEXT NOT NULL,
            builtin_tools      TEXT,
            mcp_servers        TEXT,
            instruction_files  TEXT,
            instruction_files_best_effort INTEGER NOT NULL DEFAULT 0,
            prefix_tokens      INTEGER,
            prefix_derivation  TEXT,
            created_at         TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_node_run_offered_context_run ON node_run_offered_context (run_id, node_id, attempt_number);
        """
    )


def _migrate_node_run_turns_table(conn: sqlite3.Connection) -> None:
    """Create the REQ-PIPELINE-090 `node_run_turns` ledger (idempotent).

    Mirrors `pipeline/artalized_pipeline/identity.py:_migrate_node_run_turns_table`.
    """
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS node_run_turns (
            id                 TEXT PRIMARY KEY,
            run_id             TEXT NOT NULL REFERENCES runs (id),
            node_run_id        TEXT NOT NULL REFERENCES node_runs (id),
            node_id            TEXT NOT NULL,
            attempt_number     INTEGER NOT NULL,
            turn_index         INTEGER NOT NULL,
            turn_kind          TEXT NOT NULL CHECK (turn_kind IN ('human_prompt', 'tool_round_trip')),
            prompt_source      TEXT CHECK (prompt_source IS NULL OR prompt_source IN ('node_prompt', 'hitl_reply')),
            tool_name          TEXT,
            cache_read_tokens  INTEGER NOT NULL DEFAULT 0,
            cache_write_tokens INTEGER NOT NULL DEFAULT 0,
            input_tokens       INTEGER NOT NULL DEFAULT 0,
            output_tokens      INTEGER NOT NULL DEFAULT 0,
            sub_agent_tool_use_id       TEXT,
            sub_agent_type              TEXT,
            sub_agent_parent_turn_index INTEGER,
            created_at         TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_node_run_turns_run ON node_run_turns (run_id, node_id, attempt_number);
        """
    )

    # REQ-PIPELINE-119: sub-agent marker, added append-only so a ledger created
    # before it keeps reading as all main-agent turns (NULL).
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_run_turns)")}
    for name, column_type in (
        ("sub_agent_tool_use_id", "TEXT"),
        ("sub_agent_type", "TEXT"),
        ("sub_agent_parent_turn_index", "INTEGER"),
    ):
        if name not in columns:
            conn.execute(f"ALTER TABLE node_run_turns ADD COLUMN {name} {column_type}")


def _migrate_node_run_usage_cache_lapse_columns(conn: sqlite3.Connection) -> None:
    """Add the REQ-PIPELINE-089 `cache_lapse_*` columns to `node_run_usage`.

    Idempotent; mirrors the same migration in
    `pipeline/artalized_pipeline/identity.py` per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_run_usage)")}
    for name, column_type in (
        ("cache_lapse_predecessor", "TEXT"),
        ("cache_lapse_elapsed_seconds", "REAL"),
        ("cache_lapse_ttl_seconds", "INTEGER"),
    ):
        if name not in columns:
            conn.execute(f"ALTER TABLE node_run_usage ADD COLUMN {name} {column_type}")


def _migrate_node_run_usage_session_scope_columns(conn: sqlite3.Connection) -> None:
    """Add the REQ-PIPELINE-111 session-scope columns to `node_run_usage`.

    Idempotent; mirrors the same migration in
    `pipeline/artalized_pipeline/identity.py` per the two-writer convention.
    `reported_cost_scope` carries no CHECK (SQLite cannot add one with ADD
    COLUMN); the allowed values are validated by the writer.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_run_usage)")}
    for name, column_type in (
        ("session_id", "TEXT"),
        ("resumed_session_id", "TEXT"),
        ("session_input_tokens", "INTEGER"),
        ("session_output_tokens", "INTEGER"),
        ("session_cache_creation_tokens", "INTEGER"),
        ("session_cache_read_tokens", "INTEGER"),
        ("session_thinking_tokens", "INTEGER"),
        ("session_cost", "REAL"),
        ("reported_cost_scope", "TEXT"),
    ):
        if name not in columns:
            conn.execute(f"ALTER TABLE node_run_usage ADD COLUMN {name} {column_type}")


# REQ-BUG-034: the causes the server records on a run before it signals the engine worker.
# Mirrors `SERVER_REQUESTED_TERMINATION_CAUSES` in `pipeline/artalized_pipeline/identity.py`.
_SERVER_REQUESTED_TERMINATION_CAUSES = frozenset({"run_timeout"})


def _migrate_node_run_usage_partial_columns(conn: sqlite3.Connection) -> None:
    """Add the REQ-BUG-034 partial-usage columns to `node_run_usage` (idempotent).

    Mirror of `pipeline/artalized_pipeline/identity.py:_migrate_node_run_usage_partial_columns`
    per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_run_usage)")}
    for name, ddl in (
        ("usage_partial", "INTEGER NOT NULL DEFAULT 0"),
        ("partial_cause", "TEXT"),
    ):
        if name not in columns:
            conn.execute(f"ALTER TABLE node_run_usage ADD COLUMN {name} {ddl}")


def _migrate_runs_termination_cause(conn: sqlite3.Connection) -> None:
    """Add the `termination_cause` column to `runs` when missing (REQ-BUG-034).

    Mirror of `pipeline/artalized_pipeline/identity.py:_migrate_runs_termination_cause`
    per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    if "termination_cause" not in columns:
        conn.execute("ALTER TABLE runs ADD COLUMN termination_cause TEXT")


def _migrate_node_run_offered_context_prefix_components(conn: sqlite3.Connection) -> None:
    """Add the REQ-PIPELINE-111 per-component prefix columns (idempotent).

    NULL means "unknown", never zero. Mirrors the same migration in
    `pipeline/artalized_pipeline/identity.py` per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_run_offered_context)")}
    for name in (
        "prefix_assistant_base_tokens",
        "prefix_mcp_tool_schema_tokens",
        "prefix_instruction_file_tokens",
        "prefix_listing_tokens",
        "prefix_node_prompt_tokens",
        "prefix_unattributed_tokens",
    ):
        if name not in columns:
            conn.execute(f"ALTER TABLE node_run_offered_context ADD COLUMN {name} INTEGER")
    # REQ-PIPELINE-124: per-source attribution of the instruction-file figure (JSON).
    if "prefix_instruction_sources" not in columns:
        conn.execute(
            "ALTER TABLE node_run_offered_context ADD COLUMN prefix_instruction_sources TEXT"
        )


def _migrate_node_run_transcripts_table(conn: sqlite3.Connection) -> None:
    """Create the REQ-PIPELINE-111 `node_run_transcripts` table (idempotent).

    Mirrors the same migration in `pipeline/artalized_pipeline/identity.py`
    per the two-writer convention.
    """
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS node_run_transcripts (
            id             TEXT PRIMARY KEY,
            usage_id       TEXT NOT NULL REFERENCES node_run_usage (id),
            run_id         TEXT NOT NULL REFERENCES runs (id),
            node_run_id    TEXT NOT NULL REFERENCES node_runs (id),
            node_id        TEXT NOT NULL,
            attempt_number INTEGER NOT NULL,
            command        TEXT NOT NULL,
            transcript     TEXT,
            stderr         TEXT,
            created_at     TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_node_run_transcripts_node_run ON node_run_transcripts (node_run_id, attempt_number);
        """
    )


def _migrate_node_run_replay_snapshots_table(conn: sqlite3.Connection) -> None:
    """Create the REQ-PIPELINE-108 `node_run_replay_snapshots` table (idempotent).

    Mirrors `pipeline/artalized_pipeline/replay_snapshot.py` per the two-writer
    convention; the engine writes snapshots, the server reads and prunes them.
    """
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS node_run_replay_snapshots (
            node_run_id               TEXT PRIMARY KEY,
            run_id                    TEXT NOT NULL,
            node_id                   TEXT NOT NULL,
            attempt_number            INTEGER NOT NULL,
            snapshot_version          INTEGER NOT NULL,
            rendered_prompt           TEXT,
            session_transcript        TEXT,
            workspace_diff            TEXT,
            execution_root_commit_ref TEXT,
            pruned                    INTEGER NOT NULL DEFAULT 0,
            captured_at               TEXT NOT NULL
        );
        """
    )


def _migrate_paused_nodes_table(conn: sqlite3.Connection) -> None:
    """Create the `paused_nodes` table when missing (REQ-PIPELINE-073).

    Mirror of `pipeline/artalized_pipeline/identity.py`'s copy of this table
    per the two-writer convention -- declared on both sides purely so
    whichever process opens the SQLite file first initialises it, though in
    this feature only the server ever reads or writes a row here: the pause/
    inspect/patch/resume operations are entirely server-owned, acting on the
    node's OS pid directly with no engine cooperation at request time.
    `schema_version` is this record shape's own version (AC-005), independent
    of the platform release version, so a future change to the pause-state
    shape is self-describing.
    """
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS paused_nodes (
            node_run_id    TEXT PRIMARY KEY REFERENCES node_runs (id),
            run_id         TEXT NOT NULL REFERENCES runs (id),
            node_id        TEXT NOT NULL,
            pid            INTEGER NOT NULL,
            inputs         TEXT NOT NULL,
            outputs        TEXT,
            config         TEXT NOT NULL,
            run_state      TEXT NOT NULL,
            schema_version INTEGER NOT NULL,
            paused_at      TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_paused_nodes_run ON paused_nodes (run_id);
        """
    )


def _migrate_node_run_output_chunks(conn: sqlite3.Connection) -> None:
    """Create the `node_run_output_chunks` table when missing (REQ-PIPELINE-058).

    Mirror of `pipeline/artalized_pipeline/identity.py:_migrate_node_run_output_chunks` per
    the two-writer convention. The engine appends incremental agent
    reasoning/tool-call events as ordered rows; the server poll loop reads new
    rows and broadcasts them over the run-monitor websocket, and `runs.get`
    replays them for a completed run. `CREATE TABLE IF NOT EXISTS` is a no-op
    on pre-existing DBs, so this idempotent migration brings the schema forward.
    """
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS node_run_output_chunks (
            id           TEXT PRIMARY KEY,
            node_run_id  TEXT NOT NULL REFERENCES node_runs (id),
            run_id       TEXT NOT NULL REFERENCES runs (id),
            seq          INTEGER NOT NULL,
            stream       TEXT NOT NULL,
            content      TEXT NOT NULL,
            created_at   TEXT NOT NULL,
            UNIQUE (node_run_id, seq)
        );

        CREATE INDEX IF NOT EXISTS idx_output_chunks_node_run
            ON node_run_output_chunks (node_run_id, seq);
        CREATE INDEX IF NOT EXISTS idx_output_chunks_run
            ON node_run_output_chunks (run_id, seq);
        """
    )


def _migrate_engine_incidents_watchdog_columns(conn: sqlite3.Connection) -> None:
    """Add the `attempts` / `budget_consumed` columns to `engine_incidents`.

    Mirror of `pipeline/artalized_pipeline/state.py`'s inline ALTER TABLE
    statements per the two-writer convention (REQ-PIPELINE-063 AC-003). The
    engine records the Agent Watchdog's actual recovery attempts and
    best-effort budget consumed at the moment of terminal failure; the
    server reads them out unchanged via `list_incidents`/`get_incident`
    (`_incident_row_to_dict` is generic over the row's columns, so no
    server-side reader needs updating). `CREATE TABLE IF NOT EXISTS` is a
    no-op on pre-existing DBs, so this PRAGMA-guarded migration brings the
    schema forward without data loss.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(engine_incidents)")}
    if "attempts" not in columns:
        conn.execute("ALTER TABLE engine_incidents ADD COLUMN attempts INTEGER")
    if "budget_consumed" not in columns:
        conn.execute("ALTER TABLE engine_incidents ADD COLUMN budget_consumed INTEGER")


_DEEP_AUDIT_JSON_FIELDS = frozenset({"plan", "dropped_nodes", "not_covered"})
_DEEP_AUDIT_UPDATABLE_FIELDS = _DEEP_AUDIT_JSON_FIELDS | {
    "status",
    "cap_tokens",
    "approved_cap_tokens",
    "evidence_fingerprint",
    "audit_run_id",
    "superseded_by",
    "status_reason",
}


def _deep_audit_plan_row_to_dict(row: sqlite3.Row) -> dict:
    """Render a `deep_audit_plans` row, decoding its JSON columns."""
    result = dict(row)
    result["plan"] = json.loads(row["plan"])
    result["dropped_nodes"] = json.loads(row["dropped_nodes"]) if row["dropped_nodes"] else []
    result["not_covered"] = json.loads(row["not_covered"]) if row["not_covered"] else []
    return result


AUDIT_PATCH_IN_PROGRESS_STATUSES = ("authoring", "replaying", "judging")

_AUDIT_PATCH_PLAN_JSON_FIELDS = frozenset({"plan", "dropped"})
_AUDIT_PATCH_PLAN_UPDATABLE_FIELDS = _AUDIT_PATCH_PLAN_JSON_FIELDS | {
    "status",
    "cap_tokens",
    "approved_cap_tokens",
    "author_run_id",
    "status_reason",
}
_AUDIT_PATCH_LIST_FIELDS = frozenset({"comparison_ids", "judge_run_ids", "steps"})
_AUDIT_PATCH_JSON_FIELDS = _AUDIT_PATCH_LIST_FIELDS | {"patch", "decision"}
_AUDIT_PATCH_UPDATABLE_FIELDS = _AUDIT_PATCH_JSON_FIELDS | {
    "status",
    "reason",
    "author_run_id",
    "finding_path",
    "finding_digest",
    "integration_reason",
}


@dataclass(frozen=True)
class NewAuditPatch:
    """One finding to record as a patch row; the plan supplies the project and deep audit."""

    verdict_id: str
    node_identity: str
    scope: str
    judged_definition_hash: str | None
    status: str = "authoring"
    reason: str | None = None


def _audit_patch_plan_row_to_dict(row: sqlite3.Row) -> dict:
    """Render an `audit_patch_plans` row, decoding its JSON columns."""
    result = dict(row)
    result["plan"] = json.loads(row["plan"])
    result["dropped"] = json.loads(row["dropped"]) if row["dropped"] else []
    return result


def _audit_patch_plan_of_run(conn: sqlite3.Connection, run_id: str) -> str | None:
    """The audit-patch plan that paid for a run as its author run or a judging run, or None."""
    row = conn.execute(
        "SELECT id AS plan_id FROM audit_patch_plans WHERE author_run_id = ? "
        "UNION SELECT plan_id FROM audit_patches WHERE author_run_id = ? "
        "OR EXISTS (SELECT 1 FROM json_each(audit_patches.judge_run_ids) WHERE value = ?) LIMIT 1",
        (run_id, run_id, run_id),
    ).fetchone()
    return row["plan_id"] if row is not None else None


def _audit_patch_row_to_dict(row: sqlite3.Row) -> dict:
    """Render an `audit_patches` row; an unset list reads as [], an unset object as None."""
    result = dict(row)
    for name in _AUDIT_PATCH_JSON_FIELDS:
        unset = [] if name in _AUDIT_PATCH_LIST_FIELDS else None
        result[name] = json.loads(row[name]) if row[name] else unset
    return result


class RunNumberAllocationError(Exception):
    """Raised when run_number assignment fails after retries (REQ-SERVER-016 AC-007)."""


def _repair_integration_public(row: sqlite3.Row) -> dict:
    """The wire shape of a repair-integration row (the node run's `integration` object)."""
    return {
        "status": row["status"],
        "pipeline": row["integration_pipeline"],
        "integration_run_id": row["integration_run_id"],
        "reason": row["reason"],
        "finding_path": row["finding_path"],
    }


def _repair_integrations_for_run(conn: sqlite3.Connection, run_id: str) -> dict[str, dict]:
    """`{node_run_id: integration}` for the node runs of ``run_id`` that carry a repair-integration row.

    A sub-run's node runs are recorded under the invoking run's id, so one query covers them.
    """
    rows = conn.execute(
        "SELECT ri.* FROM repair_integrations ri "
        "JOIN node_runs nr ON nr.id = ri.source_node_run_id WHERE nr.run_id = ?",
        (run_id,),
    ).fetchall()
    return {row["source_node_run_id"]: _repair_integration_public(row) for row in rows}


@dataclass(frozen=True)
class NodeRunPipelineContext:
    """What resolves which pipeline a node run belongs to, as the run recorded it."""

    run_id: str
    pipeline_id: str
    binding_profile: str | None
    variable_scope: str
    snapshot: dict
    node_runs: list[dict]


def known_record(record: dict | None) -> dict:
    """Return a stored *record* that has to exist, for a caller that was given its id by the store.

    Raises:
        LookupError: the store does not hold it.
    """
    if record is None:
        raise LookupError("the store does not hold the record")
    return record


class RunMonitorStore:
    """SQLite-backed read/write layer for the run-monitoring tables.

    Operates against the shared `~/.artalized/state.db` file. The store
    initialises all tables it needs idempotently — both the `dag_snapshots`
    table it owns and the identity-model tables (`branches`, `runs`,
    `node_runs`) it reads from and writes to during the trigger path
    (REQ-SERVER-016).

    Concurrency model: a per-instance lock serialises application-level
    writers, and SQLite's own `BEGIN IMMEDIATE` transactions serialise
    writers at the database level. Reads run under WAL mode and do not
    take the process lock.
    """

    def __init__(self, db_path: Path, *, start_gate: RunStartGate | None = None) -> None:
        """`start_gate` refuses new runs while the server is upgraded; the server passes the gate
        of its `ServerUpdates`. Without one, as in a store that only reads, nothing is refused."""
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self._start_gate = start_gate if start_gate is not None else RunStartGate()
        self._db_path = db_path
        self._blob_root = blob_root_for(db_path)
        self._lock = threading.Lock()
        self._init_schema()

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    @property
    def start_gate(self) -> RunStartGate:
        """The gate every run creation and resume of this store passes."""
        return self._start_gate

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self._db_path, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        return conn

    def _init_schema(self) -> None:
        with self._connect() as conn:
            conn.executescript(_SCHEMA_DDL)
            _migrate_failure_reason_columns(conn)
            _migrate_runs_failure_kind(conn)
            _migrate_runs_validation_errors(conn)
            _migrate_runs_invocation_context(conn)
            _migrate_runs_result(conn)
            _migrate_runs_binding_profile(conn)
            _migrate_runs_run_level_controls(conn)
            _migrate_runs_audit_option(conn)
            _migrate_runs_spend_cap(conn)
            _migrate_runs_applied_overlays(conn)
            _migrate_runs_agent_context_sources(conn)
            _migrate_runs_resolved_config(conn)
            _migrate_runs_run_control(conn)
            _migrate_runs_watchdog_state(conn)
            _migrate_runs_replay_columns(conn)
            _migrate_runs_origin_url(conn)
            _migrate_runs_continuation_columns(conn)
            _migrate_runs_termination_cause(conn)
            _migrate_runs_concurrency_key(conn)
            _migrate_dag_snapshots_sub_dags(conn)
            _migrate_dag_snapshots_node_groups(conn)
            _migrate_node_runs_short_id_column(conn)
            _migrate_node_runs_output_columns(conn)
            _migrate_node_runs_variable_scope(conn)
            _migrate_node_runs_failure_diagnostic(conn)
            _migrate_node_runs_pack_revision(conn)
            _migrate_node_runs_history_columns(conn)
            ensure_blob_refs_table(conn)
            ensure_replay_tables(conn)
            _migrate_node_runs_pid_column(conn)
            _migrate_node_runs_attempt_column(conn)
            _migrate_node_runs_usage_columns(conn)
            _migrate_node_runs_recovery_columns(conn)
            _migrate_node_runs_item_key_column(conn)
            _migrate_node_runs_recovery_outputs_column(conn)
            _migrate_node_runs_reused_from_column(conn)
            _migrate_node_runs_assumed_column(conn)
            _migrate_node_runs_served_by_column(conn)
            _migrate_node_runs_batch_job_id_column(conn)
            _migrate_node_runs_prompt_resolution_column(conn)
            _migrate_node_runs_workspace_change_columns(conn)
            _migrate_runs_entry_plan_columns(conn)
            _migrate_paused_nodes_table(conn)
            _migrate_batch_jobs_table(conn)
            _migrate_node_run_output_chunks(conn)
            _migrate_engine_incidents_watchdog_columns(conn)
            _migrate_node_run_usage_table(conn)
            _migrate_node_run_usage_cache_lapse_columns(conn)
            _migrate_node_run_turns_table(conn)
            _migrate_node_run_offered_context_table(conn)
            _migrate_node_run_usage_session_scope_columns(conn)
            _migrate_node_run_usage_partial_columns(conn)
            _migrate_node_run_offered_context_prefix_components(conn)
            _migrate_node_run_transcripts_table(conn)
            _migrate_node_run_replay_snapshots_table(conn)
            _migrate_audit_tables(conn)
            _migrate_audit_patch_tables(conn)
            _migrate_repair_integration_table(conn)

    # ------------------------------------------------------------------
    # DAG snapshots (written at pipeline registration)
    # ------------------------------------------------------------------

    def save_dag_snapshot(
        self,
        pipeline_id: str,
        nodes: list[dict],
        edges: list[dict],
        sub_dags: dict[str, dict] | None = None,
        groups: dict[str, dict] | None = None,
    ) -> str:
        """Persist a DAG snapshot and return its ID.

        ``sub_dags`` maps each ``pipeline`` node id to its callee's
        ``{nodes, edges, sub_dags, groups}`` (REQ-UI-113), nested to the callee's own depth.
        ``groups`` is the root pipeline's :func:`read_pipeline_groups` result.

        Called once at pipeline registration so the request path for
        `runs.dag` never reads pipeline YAML from disk (AC-004).
        """
        snapshot_id = str(uuid6.uuid7())
        created_at = _now_iso8601()
        with self._connect() as conn:
            conn.execute(
                "INSERT INTO dag_snapshots "
                "(id, pipeline_id, nodes, edges, created_at, sub_dags, node_groups) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    snapshot_id,
                    pipeline_id,
                    json.dumps(nodes),
                    json.dumps(edges),
                    created_at,
                    json.dumps(sub_dags or {}),
                    json.dumps(groups or {}),
                ),
            )
        return snapshot_id

    def get_dag_snapshot(self, snapshot_id: str) -> dict | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM dag_snapshots WHERE id = ?", (snapshot_id,)
            ).fetchone()
        if row is None:
            return None
        return {
            "id": row["id"],
            "pipeline_id": row["pipeline_id"],
            "nodes": json.loads(row["nodes"]),
            "edges": json.loads(row["edges"]),
            "sub_dags": json.loads(row["sub_dags"]),
            "groups": json.loads(row["node_groups"]),
            "created_at": row["created_at"],
        }

    def latest_snapshot_for_pipeline(self, pipeline_id: str) -> dict | None:
        """Return the most recently created snapshot for a pipeline, or None."""
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM dag_snapshots WHERE pipeline_id = ? "
                "ORDER BY created_at DESC LIMIT 1",
                (pipeline_id,),
            ).fetchone()
        if row is None:
            return None
        return {
            "id": row["id"],
            "pipeline_id": row["pipeline_id"],
            "nodes": json.loads(row["nodes"]),
            "edges": json.loads(row["edges"]),
            "sub_dags": json.loads(row["sub_dags"]),
            "groups": json.loads(row["node_groups"]),
            "created_at": row["created_at"],
        }

    # ------------------------------------------------------------------
    # Run queries (AC-001, AC-002, AC-006)
    # ------------------------------------------------------------------

    def list_runs(
        self,
        pipeline_id: str | None,
        project_id: str,
        *,
        branch_name: str | None = None,
        status: str | None = None,
        statuses: Sequence[str] | None = None,
        since: str | None = None,
        until: str | None = None,
        page: int = 0,
        page_size: int = _DEFAULT_PAGE_SIZE,
    ) -> tuple[list[dict], bool]:
        """Return a paginated list of runs for a pipeline or a whole project, newest first.

        The project-scope guard ensures a single server process managing
        multiple projects never returns cross-project runs in one response
        (resolved Open Question 5).

        Args:
            pipeline_id: Scopes the query to one pipeline. ``None`` lists the runs
                of every pipeline the project owns; each run then also carries
                ``pipeline_name`` so a caller needs no second lookup.
            project_id: Required; validated against the `projects` table.
            branch_name: Optional branch filter.
            status: Optional run status filter.
            statuses: Optional multi-status filter; a run matches when its status
                is any listed one. Combines with ``status`` as an AND.
            since: Optional ISO 8601 lower bound on `start_timestamp` (inclusive).
            until: Optional ISO 8601 upper bound on `start_timestamp` (inclusive).
            page: Zero-based page number.
            page_size: Maximum rows per page; capped at `_MAX_PAGE_SIZE`.

        Returns:
            Tuple of (runs, has_more) where `has_more` is True when additional
            pages exist beyond the returned slice.
        """
        effective_page_size = min(max(1, page_size), _MAX_PAGE_SIZE)
        offset = page * effective_page_size
        fetch_limit = effective_page_size + 1

        project_wide = pipeline_id is None
        if project_wide:
            clauses = [
                "r.pipeline_id IN ("
                "  SELECT p.id FROM pipelines p"
                "  JOIN projects pr ON rtrim(p.workspace_path, '/') = rtrim(pr.workspace_path, '/')"
                "  WHERE pr.id = ?"
                ")"
            ]
            params: list = [project_id]
        else:
            clauses = [
                "r.pipeline_id = ?",
                "EXISTS ("
                "  SELECT 1 FROM pipelines p"
                "  JOIN projects pr ON rtrim(p.workspace_path, '/') = rtrim(pr.workspace_path, '/')"
                "  WHERE p.id = r.pipeline_id AND pr.id = ?"
                ")",
            ]
            params = [pipeline_id, project_id]

        if branch_name is not None:
            clauses.append("b.branch_name = ?")
            params.append(branch_name)
        if status is not None:
            clauses.append("r.status = ?")
            params.append(status)
        if statuses is not None:
            clauses.append(f"r.status IN ({', '.join('?' * len(statuses))})")
            params.extend(statuses)
        if since is not None:
            clauses.append("r.start_timestamp >= ?")
            params.append(since)
        if until is not None:
            clauses.append("r.start_timestamp <= ?")
            params.append(until)

        params += [fetch_limit, offset]
        where = " AND ".join(clauses)
        pipeline_columns = ", rp.pipeline_config AS pipeline_config" if project_wide else ""
        pipeline_join = "JOIN pipelines rp ON rp.id = r.pipeline_id " if project_wide else ""
        sql = (
            f"SELECT r.*, b.branch_name AS branch_name, {_REPLAY_SOURCE_COLUMNS}"
            f"{pipeline_columns} FROM runs r "
            f"{pipeline_join}"
            f"LEFT JOIN branches b ON r.branch_id = b.id "
            f"{_REPLAY_SOURCE_JOIN} "
            f"WHERE {where} "
            f"ORDER BY r.start_timestamp DESC, r.run_number DESC "
            f"LIMIT ? OFFSET ?"
        )
        with self._connect() as conn:
            rows = conn.execute(sql, params).fetchall()
            page_rows = rows[:effective_page_size]
            usage_rows_by_run = self._ledger_rows_by_run(conn, [r["id"] for r in page_rows])

        has_more = len(rows) > effective_page_size
        runs = [_run_row_to_dict(r) for r in page_rows]
        for run, row in zip(runs, page_rows):
            # REQ-BUG-034: the run's `usage_total` in the `runs.get` shape, partial
            # marker included, summed from the ledger rows of the listed page.
            run["usage_total"] = _sum_run_usage_from_ledger_rows(usage_rows_by_run[run["id"]])
            if project_wide:
                run["pipeline_name"] = Path(row["pipeline_config"]).stem
        return runs, has_more

    @staticmethod
    def _ledger_rows_by_run(conn: sqlite3.Connection, run_ids: list[str]) -> dict[str, list[dict]]:
        """Return the ledger rows of every run in ``run_ids`` in one query, keyed by run id."""
        rows_by_run: dict[str, list[dict]] = {run_id: [] for run_id in run_ids}
        if not run_ids:
            return rows_by_run
        placeholders = ", ".join("?" * len(run_ids))
        ledger_rows = conn.execute(
            f"SELECT * FROM node_run_usage WHERE run_id IN ({placeholders}) "
            "ORDER BY created_at, rowid",
            run_ids,
        ).fetchall()
        for ledger_row in ledger_rows:
            rows_by_run[ledger_row["run_id"]].append(dict(ledger_row))
        return rows_by_run

    # ------------------------------------------------------------------
    # Single run + node runs (AC-002)
    # ------------------------------------------------------------------

    def get_run_with_node_runs(
        self, run_id: str, project_id: str, *, summary: bool = False
    ) -> dict | None:
        """Return a run record with all its node run records.

        With ``summary`` the record holds only the members `run_summary` lists;
        output chunks and output kept outside the database are not loaded.

        Returns None when the run does not exist or does not belong to the
        given project (project-scope guard, resolved OQ-5).
        """
        with self._connect() as conn:
            row = conn.execute(
                f"SELECT r.*, b.branch_name AS branch_name, {_REPLAY_SOURCE_COLUMNS} FROM runs r "
                "LEFT JOIN branches b ON r.branch_id = b.id "
                f"{_REPLAY_SOURCE_JOIN} "
                "WHERE r.id = ? "
                "  AND EXISTS ("
                "    SELECT 1 FROM pipelines p"
                "    JOIN projects pr ON rtrim(p.workspace_path, '/') = rtrim(pr.workspace_path, '/')"
                "    WHERE p.id = r.pipeline_id AND pr.id = ?"
                "  )",
                (run_id, project_id),
            ).fetchone()
            if row is None:
                return None
            nr_rows = conn.execute(
                f"SELECT node_runs.*, {_BATCH_SUBMITTED_AT_COLUMN} FROM node_runs "
                "WHERE run_id = ? ORDER BY start_timestamp ASC",
                (run_id,),
            ).fetchall()
            # REQ-PIPELINE-082 AC-003/AC-004: the ledger is the single source
            # of truth for every node run's usage, invocation count and
            # per-attempt breakdown -- fetched once here and grouped by
            # `node_run_id` below rather than per-node-run querying it N times.
            usage_rows = fetch_invocation_usage_rows(conn, run_id)
            # REQ-PIPELINE-107 AC-005: the recorded per-run audit (None when the run has none).
            audit_block = run_audit_block(conn, run_id)
            audit_costs = (
                execution_audit_costs_for_run(conn, run_id) if audit_block is not None else {}
            )
            integrations = _repair_integrations_for_run(conn, run_id)

            # Bounded per node (bug-013): rank each node's chunks most-recent
            # first and keep only the last N, rather than loading the whole
            # transcript of every node just to render the run overview.
            chunk_rows = (
                []
                if summary
                else conn.execute(
                    "SELECT node_run_id, seq, stream, content FROM ("
                    "  SELECT node_run_id, seq, stream, content,"
                    "         ROW_NUMBER() OVER ("
                    "           PARTITION BY node_run_id ORDER BY seq DESC"
                    "         ) AS rn"
                    "  FROM node_run_output_chunks WHERE run_id = ?"
                    ") WHERE rn <= ? "
                    "ORDER BY node_run_id ASC, seq ASC",
                    (run_id, _MAX_OUTPUT_CHUNKS_PER_NODE_IN_RUN_OVERVIEW),
                ).fetchall()
            )
            # REQ-CLI-035: newest persisted output chunk per node run, from an
            # aggregate so it is independent of the per-node cap above.
            last_output_rows = (
                []
                if summary
                else conn.execute(
                    "SELECT node_run_id, MAX(created_at) AS last_output_at "
                    "FROM node_run_output_chunks WHERE run_id = ? GROUP BY node_run_id",
                    (run_id,),
                ).fetchall()
            )

        run = _run_row_to_dict(row)
        last_output_at_by_node_run = {
            last_row["node_run_id"]: last_row["last_output_at"] for last_row in last_output_rows
        }
        # Fold each TERMINAL node's persisted incremental agent output stream
        # into `output_chunks` so a run opened after completion replays the
        # full reasoning/tool-call transcript. Chunks are deliberately NOT
        # folded for a still-`running` node: a client attaching mid-stream must
        # rely purely on the live `node.output_chunk` websocket channel for the
        # incremental render, and an `output_chunks` entry on a running node
        # would populate `nodeOutputs` in the UI and freeze the pane at the
        # partial transcript persisted so far. Single-source-of-truth: a folded
        # `output_chunks` entry means "this node is terminal, no more live
        # chunks are coming".
        # Headline chunks are per-node progress metadata, not transcript text:
        # folding them in would interleave progress one-liners with the agent's
        # reasoning stream in every client transcript. Clients that want them
        # read the live/replayed `node.output_chunk` channel, where the
        # `stream` field keeps them separable.
        chunks_by_node: dict[str, list[str]] = {}
        for cr in chunk_rows:
            if cr["stream"] == "headline":
                continue
            chunks_by_node.setdefault(cr["node_run_id"], []).append(cr["content"])
        usage_rows_by_node_run: dict[str, list[dict]] = {}
        for usage_row in usage_rows:
            usage_rows_by_node_run.setdefault(usage_row["node_run_id"], []).append(usage_row)
        run["audit"] = audit_block
        compact_verdicts = compact_verdicts_by_node_run(
            audit_block["verdicts"] if audit_block is not None else []
        )

        blob_fields = ("output_detail",) if summary else ("output", "output_detail")
        node_runs: list[dict] = []
        for nr in nr_rows:
            node_run = _node_run_row_to_dict(nr, usage_rows_by_node_run.get(nr["id"], []))
            # Compact `{scope, verdict, severity, cached_verdict}` per verdict so the DAG
            # can badge a node, sub-run nodes included, without fetching the findings
            # list, plus the audit's measured cost of this execution (None when no
            # auditor session judged it or the binding reported no usage).
            node_run["audit_verdicts"] = compact_verdicts.get(nr["id"], [])
            node_run["audit_tokens"] = audit_costs.get(nr["id"])
            node_run["integration"] = integrations.get(nr["id"])
            node_run["last_output_at"] = last_output_at_by_node_run.get(nr["id"])
            resolve_blob_fields(self._blob_root, node_run, blob_fields)
            with_current_node_type_names(node_run)
            is_terminal = node_run["status"] in _TERMINAL_NODE_RUN_STATUSES
            contents = chunks_by_node.get(node_run["id"], []) if is_terminal else []
            node_run["output_chunks"] = contents
            node_runs.append(node_run)
        run["node_runs"] = node_runs
        # REQ-PIPELINE-082 AC-003/AC-002: the run-level total, summed directly
        # from every ledger row for this run (a subpipeline's node runs are
        # recorded under this same `run_id` -- bug-011's own note -- so this
        # already counts a subpipeline's usage exactly once, with no
        # `variable_scope` join to double it), so the server computes one
        # authoritative number every client (first-party UI, CLI, any add-on)
        # agrees on rather than each reimplementing the fold.
        run["usage_total"] = _sum_run_usage_from_ledger_rows(usage_rows)
        if summary:
            return summarize_run(run)
        attempt_chain = self._attempt_chain(conn, row)
        if attempt_chain:
            run["attempt_chain"] = attempt_chain
        return run

    @staticmethod
    def _attempt_chain(conn: sqlite3.Connection, run_row: sqlite3.Row) -> list[dict]:
        """Return the earlier attempts of a run, oldest first (REQ-PIPELINE-134 AC-008).

        The chain is the one `run_chain` defines; each entry carries the attempt's
        own `usage_total`, summed from its own ledger rows only (a reused node left
        none), so the attempts' totals add up to the chain's ledger.
        """

        def fetch_run(run_id: str) -> sqlite3.Row | None:
            return conn.execute("SELECT * FROM runs WHERE id = ?", (run_id,)).fetchone()

        chain = [
            {
                "run_id": parent["id"],
                "status": parent["status"],
                "usage_total": _sum_run_usage_from_ledger_rows(
                    fetch_invocation_usage_rows(conn, parent["id"])
                ),
            }
            for parent in earlier_attempts(run_row, fetch_run)
        ]
        chain.reverse()
        return chain

    # ------------------------------------------------------------------
    # Node-run output chunks (REQ-PIPELINE-058)
    # ------------------------------------------------------------------

    def list_output_chunks_for_run(self, run_id: str) -> list[dict]:
        """Return all persisted output chunks for a run, ordered by seq.

        Used for run-scope subscribe replay so a client joining mid/after run
        still receives the full stream.
        """
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT node_run_id, run_id, seq, stream, content "
                "FROM node_run_output_chunks WHERE run_id = ? "
                "ORDER BY node_run_id ASC, seq ASC",
                (run_id,),
            ).fetchall()
        return [dict(r) for r in rows]

    def list_output_chunks_for_node_run(self, node_run_id: str) -> list[dict]:
        """Return one node run's persisted output chunks, ordered by seq.

        Serves the `hitl.history` thread replay so a node thread opened after
        (or during) execution seeds the persisted agent output stream, not only
        the HITL conversation turns.
        """
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT seq, stream, content "
                "FROM node_run_output_chunks WHERE node_run_id = ? "
                "ORDER BY seq ASC",
                (node_run_id,),
            ).fetchall()
        return [dict(r) for r in rows]

    # ------------------------------------------------------------------
    # DAG with run state overlay (AC-003)
    # ------------------------------------------------------------------

    def get_dag_with_states(
        self, run_id: str, project_id: str, variable_scope: str | None = None
    ) -> dict | None:
        """Return the pipeline DAG annotated with node run states for a run.

        Each node in the snapshot is annotated with its run state from the
        corresponding node run record, or None when no node run record exists
        (meaning the node did not execute). Nodes are never omitted (AC-003).

        Only node runs belonging to ONE variable scope annotate the snapshot: a
        subpipeline's nodes are recorded under the invoking run's id but are not
        part of the invoking pipeline's DAG (REQ-PIPELINE-030 bug-010). Without
        ``variable_scope`` that scope is the run's own bare id; with it (REQ-UI-113)
        the callee pipeline's DAG is returned, annotated by exactly that scope.

        Every ``pipeline`` node additionally carries ``sub_run_scopes`` (direct
        child scopes, one per fan-out branch), ``variable_scope`` (the single
        child scope, else None) and ``sub_run_urgency`` (the most urgent state
        anywhere beneath it). Every node of any type additionally carries
        ``repair_runs``: one entry per Agent Watchdog repair run a ``watchdog.pipeline``
        recovery started for it (REQ-UI-116), never mixed into ``sub_run_scopes``.

        ``groups`` maps every group of the returned DAG to ``{"parent": <name or None>}``.
        A snapshot stored before groups existed has ``group: None`` on every node and an
        empty ``groups``.

        Returns None when the run or its snapshot is not found; raises
        :class:`ScopeNotFoundError` when ``variable_scope`` names no sub-run.
        """
        run = self.get_run_with_node_runs(run_id, project_id)
        if run is None:
            return None

        snapshot = self.get_dag_snapshot(run["dag_snapshot_id"])
        if snapshot is None:
            return None

        scope = variable_scope or run_id
        all_node_runs = run["node_runs"]
        dag_nodes, dag_edges, dag_groups = snapshot["nodes"], snapshot["edges"], snapshot["groups"]
        if scope != run_id:
            dag_nodes, dag_edges, dag_groups = _resolve_scoped_dag(
                snapshot, all_node_runs, run_id, scope
            )

        # Build short_id -> latest node run state + failure_reason lookup.
        # start_timestamp ASC ordering from get_run_with_node_runs means the
        # last dict write for a node wins (most recent state).
        #
        # REQ-PIPELINE-029: dag_snapshot.nodes[].id is the YAML short ID. The
        # engine's storage key in node_runs.node_id is the UUID when the node
        # declared a `uuid:` sibling, else the short ID. node_runs.short_id
        # carries the short-ID alias when storage_key is a UUID, else NULL.
        # Coalesce(short_id, node_id) gives the short ID for both cases and
        # restores the join against dag_snapshot.nodes[].id.
        node_states: dict[str, str] = {}
        failure_reasons: dict[str, str | None] = {}
        elapsed_seconds: dict[str, float | None] = {}
        # REQ-EXTENSION-026 AC-001: the latest node_runs row's `attempt`
        # column, so a retried node's monitor card can show "attempt N of M"
        # instead of collapsing to a single, attempt-less state -- mirrors
        # the other per-attempt fields above (same latest-row-wins lookup).
        attempts: dict[str, int | None] = {}
        # REQ-UI-114: the latest row's Agent Watchdog recovery counter.
        recoveries: dict[str, dict | None] = {}
        integrations: dict[str, dict | None] = {}
        # REQ-BUG-021: a node inside a fan-out branch has one row per item, all
        # sharing the YAML id, so latest-row-wins would show only the last
        # item. Those rows are collected per node and folded below.
        item_runs: dict[str, list[dict]] = {}
        for node_run in all_node_runs:
            if _node_run_scope(node_run, run_id) != scope:
                continue
            lookup_key = node_run.get("short_id") or node_run["node_id"]
            if node_run.get("item_key") is not None:
                item_runs.setdefault(lookup_key, []).append(node_run)
                continue
            node_states[lookup_key] = node_run["status"]
            failure_reasons[lookup_key] = node_run.get("failure_reason")
            elapsed_seconds[lookup_key] = compute_elapsed_seconds(
                node_run.get("start_timestamp"),
                node_run.get("end_timestamp"),
            )
            attempts[lookup_key] = node_run.get("attempt")
            recoveries[lookup_key] = node_run.get("recovery")
            integrations[lookup_key] = node_run.get("integration")

        for lookup_key, executions in item_runs.items():
            latest = _latest_attempt_per_item(executions)
            node_states[lookup_key] = aggregate_item_status(latest)
            failure_reasons[lookup_key] = next(
                (e.get("failure_reason") for e in latest if e["status"] == "failed"), None
            )
            elapsed_seconds[lookup_key] = _sum_elapsed_seconds(executions)

        repair_runs = _repair_runs_by_node(all_node_runs, run_id, scope)
        # REQ-PIPELINE-145: the budgets the run's own pipeline resolved from its settings.
        retry_budgets = (
            (run.get("retry_budgets") or {}).get(run.get("pipeline_id"), {})
            if scope == run_id
            else {}
        )
        # REQ-UI-119: the overlay marker belongs to the run's own pipeline; a sub-run scope
        # shows another pipeline's nodes, whose overlay record this lookup does not address.
        node_overlays = self.get_run_node_overlays(run_id) if scope == run_id else {}
        annotated_nodes = []
        for node in dag_nodes:
            annotated = {
                "group": None,
                **node,
                "type": current_node_type(node.get("type")),
                "run_state": node_states.get(node["id"]),
                "item_runs": [
                    item_run_summary(e)
                    for e in sorted(item_runs.get(node["id"], []), key=_item_order)
                ],
                "failure_reason": failure_reasons.get(node["id"]),
                "elapsed_seconds": elapsed_seconds.get(node["id"]),
                "attempt": attempts.get(node["id"]),
                "max_attempts": _retry_max_attempts(
                    node.get("config"), retry_budgets.get(node["id"])
                ),
                "recovery": recoveries.get(node["id"]),
                "integration": integrations.get(node["id"]),
                "repair_runs": repair_runs.get(node["id"], []),
            }
            if node.get("type") == "pipeline":
                annotated.update(_sub_run_fields(node["id"], all_node_runs, run_id, scope))
            if node["id"] in node_overlays:
                annotated["overlay"] = node_overlays[node["id"]]
            annotated_nodes.append(annotated)
        return {
            "run_id": run_id,
            "variable_scope": scope,
            "pipeline_id": run["pipeline_id"],
            "dag_snapshot_id": run["dag_snapshot_id"],
            "nodes": annotated_nodes,
            "edges": dag_edges,
            "groups": dag_groups,
        }

    def get_run_node_overlays(self, run_id: str) -> dict[str, dict]:
        """The project-overlay marker of each node of the run's own pipeline (REQ-UI-119).

        Read from the overlay record the engine wrote on the run row when the run started,
        so it shows the overlay the run applied, not the file on disk now. Empty for a run
        with no overlay, a run recorded before the field changes were, or an unknown run.
        """
        with self._connect() as conn:
            row = conn.execute(
                "SELECT r.applied_overlays, p.pipeline_config FROM runs r "
                "JOIN pipelines p ON p.id = r.pipeline_id WHERE r.id = ?",
                (run_id,),
            ).fetchone()
        if row is None or not row["applied_overlays"]:
            return {}
        return run_node_overlays(json.loads(row["applied_overlays"]), row["pipeline_config"])

    # ------------------------------------------------------------------
    # State polling for AC-007 push events
    # ------------------------------------------------------------------

    def list_pipeline_run_states(self, pipeline_id: str) -> list[dict]:
        """Return current (run_id, status, failure_reason) tuples for a pipeline.

        REQ-UI-023 FB-009: `failure_reason` is surfaced so subscribers can
        render a banner explaining *why* a run reached the terminal `failed`
        status, distinguishing a registration error or engine reject from a
        not-yet-started run.
        """
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT r.id, r.run_number, r.status, r.failure_reason, r.failure_kind, "
                "r.end_status, r.end_message, r.start_timestamp, r.end_timestamp, "
                "r.replay_of_node_run_id, r.replay_comparison_id, "
                f"{_REPLAY_SOURCE_COLUMNS} FROM runs r {_REPLAY_SOURCE_JOIN} "
                "WHERE r.pipeline_id = ?",
                (pipeline_id,),
            ).fetchall()
        return [
            {
                "id": r["id"],
                "run_number": r["run_number"],
                "status": r["status"],
                "failure_reason": r["failure_reason"],
                "failure_kind": r["failure_kind"],
                "end_status": r["end_status"],
                "end_message": r["end_message"],
                "started_at": r["start_timestamp"],
                "ended_at": r["end_timestamp"],
                **replay_link_fields(r),
            }
            for r in rows
        ]

    def get_run_state(self, run_id: str) -> dict | None:
        """Return the current ``(id, pipeline_id, status, failure_reason)`` for a run.

        Returns ``None`` when no run row exists. Used to replay the run's current
        state to a freshly-subscribed run-scope client so a run that already
        reached its terminal status before the subscription landed is still
        reported, instead of the client waiting indefinitely for a state *change*
        that will never be detected again.
        """
        with self._connect() as conn:
            row = conn.execute(
                "SELECT r.id, r.pipeline_id, r.run_number, r.status, r.failure_reason, "
                "r.failure_kind, r.end_status, r.end_message, "
                "r.start_timestamp, r.end_timestamp, "
                "r.replay_of_node_run_id, r.replay_comparison_id, "
                f"{_REPLAY_SOURCE_COLUMNS} FROM runs r {_REPLAY_SOURCE_JOIN} WHERE r.id = ?",
                (run_id,),
            ).fetchone()
        if row is None:
            return None
        return {
            "id": row["id"],
            "pipeline_id": row["pipeline_id"],
            "run_number": row["run_number"],
            "status": row["status"],
            "failure_reason": row["failure_reason"],
            "failure_kind": row["failure_kind"],
            "end_status": row["end_status"],
            "end_message": row["end_message"],
            "started_at": row["start_timestamp"],
            "ended_at": row["end_timestamp"],
            **replay_link_fields(row),
        }

    def list_project_run_states(self, project_id: str) -> list[dict]:
        """Return current run-state tuples for every run in a project.

        REQ-UI-023 FB-009: include `failure_reason` so monitor subscribers
        can render a failure banner immediately on `run_state_changed`
        without re-fetching the run row.
        """
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT r.id, r.pipeline_id, r.run_number, r.status, r.failure_reason, r.failure_kind, "
                "r.end_status, r.end_message, r.start_timestamp, r.end_timestamp, "
                "r.replay_of_node_run_id, r.replay_comparison_id, "
                f"{_REPLAY_SOURCE_COLUMNS} FROM runs r {_REPLAY_SOURCE_JOIN} "
                "JOIN pipelines p ON r.pipeline_id = p.id "
                "JOIN projects pr ON rtrim(p.workspace_path, '/') = rtrim(pr.workspace_path, '/') "
                "WHERE pr.id = ?",
                (project_id,),
            ).fetchall()
        return [
            {
                "id": r["id"],
                "pipeline_id": r["pipeline_id"],
                "run_number": r["run_number"],
                "status": r["status"],
                "failure_reason": r["failure_reason"],
                "failure_kind": r["failure_kind"],
                "end_status": r["end_status"],
                "end_message": r["end_message"],
                "started_at": r["start_timestamp"],
                "ended_at": r["end_timestamp"],
                **replay_link_fields(r),
            }
            for r in rows
        ]

    def list_project_runs_for_lines(self, project_id: str) -> list[dict]:
        """Return the facts line-of-work grouping needs for every run in a project.

        Same project join as `list_project_run_states`, so the runs a line
        computation sees are exactly the runs `runs.list` sees (REQ-PLATFORM-059
        AC-004). One query; the human-wait flag and last node transition are
        correlated subqueries rather than per-run follow-up reads.
        """
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT r.id, r.pipeline_id, r.run_number, r.status, r.start_timestamp, "
                "r.end_timestamp, r.trigger_metadata, r.invocation_context, "
                "p.pipeline_config, p.workspace_path, "
                "EXISTS (SELECT 1 FROM node_runs n WHERE n.run_id = r.id "
                "AND n.status = 'hitl_needed') AS has_open_hitl, "
                "(SELECT MAX(COALESCE(n.end_timestamp, n.start_timestamp)) "
                "FROM node_runs n WHERE n.run_id = r.id) AS last_node_transition "
                "FROM runs r "
                "JOIN pipelines p ON r.pipeline_id = p.id "
                "JOIN projects pr ON rtrim(p.workspace_path, '/') = rtrim(pr.workspace_path, '/') "
                "WHERE pr.id = ?",
                (project_id,),
            ).fetchall()
        return [{**dict(row), "has_open_hitl": bool(row["has_open_hitl"])} for row in rows]

    def pipeline_ids_for_runs_in_project(
        self, run_ids: list[str], project_id: str
    ) -> dict[str, str]:
        """Map each of *run_ids* that belongs to *project_id* to its pipeline id.

        Uses the same pipeline-workspace / project-workspace join as
        `list_project_run_states`; runs of other projects are omitted.
        """
        if not run_ids:
            return {}
        placeholders = ",".join("?" for _ in run_ids)
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT r.id, r.pipeline_id FROM runs r "
                "JOIN pipelines p ON r.pipeline_id = p.id "
                "JOIN projects pr ON rtrim(p.workspace_path, '/') = rtrim(pr.workspace_path, '/') "
                f"WHERE pr.id = ? AND r.id IN ({placeholders})",
                (project_id, *run_ids),
            ).fetchall()
        return {row["id"]: row["pipeline_id"] for row in rows}

    def list_non_terminal_runs_for_project(self, project_id: str) -> list[dict]:
        """Return the runs in a project that have not reached a terminal state.

        REQ-UI-076 AC-004: project removal is refused while any of these
        exist. The blocking set is `_NON_TERMINAL_RUN_STATUSES` -- the single
        server-side definition of "still in flight" that the startup recovery
        sweep already uses -- rather than a second copy of the same list.

        Each entry carries the run id and its pipeline so the refusal can name
        the blocking run(s).
        """
        placeholders = ",".join("?" for _ in _NON_TERMINAL_RUN_STATUSES)
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT r.id, r.pipeline_id, r.status FROM runs r "
                "JOIN pipelines p ON r.pipeline_id = p.id "
                "JOIN projects pr ON rtrim(p.workspace_path, '/') = rtrim(pr.workspace_path, '/') "
                f"WHERE pr.id = ? AND r.status IN ({placeholders}) "
                "ORDER BY r.start_timestamp ASC",
                (project_id, *_NON_TERMINAL_RUN_STATUSES),
            ).fetchall()
        return [
            {
                "id": row["id"],
                "pipeline_id": row["pipeline_id"],
                "status": row["status"],
            }
            for row in rows
        ]

    def list_active_runs(self, driven_run_ids: Collection[str]) -> list[dict]:
        """The runs that the end of this server process would interrupt, oldest first.

        `driven_run_ids` are the runs the runner is driving now. A pending or running row counts
        also before the runner has taken it up. A paused run, or one with a paused node, survives
        a restart unless its engine still runs. A driven run that has failed waits for its retry.
        """
        candidates = (*_NON_TERMINAL_RUN_STATUSES, "failed")
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT r.id, r.pipeline_id, r.status, p.workspace_path, p.pipeline_config, "
                "EXISTS (SELECT 1 FROM paused_nodes n WHERE n.run_id = r.id) AS has_paused_node "
                "FROM runs r JOIN pipelines p ON r.pipeline_id = p.id "
                f"WHERE r.status IN ({','.join('?' for _ in candidates)}) "
                "ORDER BY r.start_timestamp",
                candidates,
            ).fetchall()
        return [
            {
                "run_id": row["id"],
                "pipeline_id": row["pipeline_id"],
                "name": Path(row["pipeline_config"]).stem,
                "workspace_path": row["workspace_path"],
            }
            for row in rows
            if row["id"] in driven_run_ids
            or (row["status"] in ("pending", "running") and not row["has_paused_node"])
        ]

    def list_run_node_run_states(self, run_id: str) -> list[dict]:
        """Return current node-run rows, one per attempt, for a run.

        REQ-PIPELINE-029: `node_id` is the engine's storage key (UUID when the
        node has a `uuid:` sibling, else the short ID). `short_id` is the
        author-facing alias and is NULL for legacy rows. Callers that need the
        short ID for human-readable surfaces should prefer ``short_id`` and
        fall back to ``node_id``.

        `failure_reason`, `start_timestamp` and `end_timestamp` are included
        so a caller can compose the node's live failure text (via
        `failure_reason.select_failed_node`) or compute its elapsed wall-clock
        seconds (`compute_elapsed_seconds`) without a second query — the
        poll-loop broadcast (below) needs both.

        Rows are ordered by :data:`FAILED_NODE_ORDER_BY` (start timestamp,
        with `rowid` as a deterministic tie-breaker for attempts that share a
        timestamp). This makes recency an explicit query contract rather than an
        artifact of SQLite's scan order: callers resolving the most-recent
        attempt for a re-run node (REQ-UI-050 arch-002, ``_resolve_node_run_id``)
        can rely on the last matching row being the newest attempt, and a
        caller selecting the run's causal failed node sees rows in the order
        that selection rule requires — the same clause the engine splices into
        its own `node_runs` query, so the two components cannot attribute a
        run to different nodes because of a scan-order difference.

        Every row of the run is returned, including nodes that ran inside a
        subpipeline — they are part of the same run and their live output,
        HITL blocking and state transitions all belong to it. What distinguishes
        them is ``variable_scope`` (REQ-PIPELINE-030): the invoking pipeline's own
        nodes carry the bare ``run_id`` (or NULL for rows written before the
        column existed), a subpipeline's carry the invocation-qualified
        namespace. A caller mapping a DAG node id back to a node run MUST filter
        on it via :func:`belongs_to_run_scope`, or a node id present on both
        sides of the boundary resolves to the wrong row (bug-010).
        """
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT id, node_id, short_id, status, variable_scope, "
                "failure_reason, start_timestamp, end_timestamp, attempt, "
                "usage_input_tokens, usage_output_tokens, "
                "usage_cache_creation_tokens, usage_cache_read_tokens, "
                "usage_thinking_tokens, reported_cost, served_model, "
                "recovery_attempt, recovery_max_attempts, recovery_binding, item_key, "
                f"{_BATCH_SUBMITTED_AT_COLUMN} "
                "FROM node_runs WHERE run_id = ? "
                f"ORDER BY {FAILED_NODE_ORDER_BY}",
                (run_id,),
            ).fetchall()
            # REQ-PIPELINE-082 AC-003/AC-004: ledger rows for the whole run,
            # grouped below by `node_run_id` -- one query rather than one per
            # node run, matching `get_run_with_node_runs`'s own shape.
            usage_rows = fetch_invocation_usage_rows(conn, run_id)
        usage_rows_by_node_run: dict[str, list[dict]] = {}
        for usage_row in usage_rows:
            usage_rows_by_node_run.setdefault(usage_row["node_run_id"], []).append(usage_row)
        entries = []
        for r in rows:
            node_run_usage_rows = usage_rows_by_node_run.get(r["id"], [])
            entries.append(
                {
                    "id": r["id"],
                    "node_id": r["node_id"],
                    "short_id": r["short_id"],
                    "status": r["status"],
                    "variable_scope": r["variable_scope"],
                    "item_key": r["item_key"],
                    **_batch_submitted_at_entry(r),
                    "failure_reason": r["failure_reason"],
                    "start_timestamp": r["start_timestamp"],
                    "end_timestamp": r["end_timestamp"],
                    # REQ-EXTENSION-026 AC-001: 1-based attempt number this row
                    # describes, so a retried node's live transitions can carry
                    # "attempt N of M" the same way its `runs.dag` snapshot does.
                    "attempt": r["attempt"],
                    # REQ-UI-114: the Agent Watchdog recovery counter, so the
                    # poll loop broadcasts each attempt of a `recovering` node.
                    "recovery": recovery_object(r),
                    # REQ-PIPELINE-076: attempt-scoped per-node usage/cost/served
                    # model cache columns, kept as a fallback for a caller of
                    # `usage_object_from_node_run_state` that omits
                    # `ledger_rows`. Callers fold these into the same nested
                    # `usage` shape `_node_run_row_to_dict` emits on `runs.get`.
                    "usage_input_tokens": r["usage_input_tokens"],
                    "usage_output_tokens": r["usage_output_tokens"],
                    "usage_cache_creation_tokens": r["usage_cache_creation_tokens"],
                    "usage_cache_read_tokens": r["usage_cache_read_tokens"],
                    "usage_thinking_tokens": r["usage_thinking_tokens"],
                    "reported_cost": r["reported_cost"],
                    "served_model": r["served_model"],
                    # REQ-PIPELINE-082 AC-004: the node run's own ledger rows,
                    # so a `node_run_state_changed` frame builder can derive
                    # `invocation_count`/`invocations` exactly like `runs.get`.
                    "ledger_rows": node_run_usage_rows,
                }
            )
        return entries

    def get_failed_node_summary(self, run_id: str) -> tuple[str, str] | None:
        """Return ``(node label, reason)`` for the run's causal failed node.

        The server-side counterpart to the pipeline engine's own
        `select_failed_node(identity_store.list_node_runs(run_id))` call —
        both read the same `node_runs` rows (the engine through
        `IdentityStore`, this through `RunMonitorStore`), ordered by the same
        `FAILED_NODE_ORDER_BY` clause, and apply the identical selection rule.
        See `failure_reason.select_failed_node` for the rule itself.
        """
        return select_failed_node(self.list_run_node_run_states(run_id))

    def get_node_id_for_node_run(self, node_run_id: str) -> str | None:
        """Return the node_id (engine storage key) for a given node_run_id, or None.

        Use ``get_short_id_for_node_run`` when the human-readable short ID is
        needed for surfaces like event payloads or log lines (REQ-PIPELINE-029
        AC-003).
        """
        with self._connect() as conn:
            row = conn.execute(
                "SELECT node_id FROM node_runs WHERE id = ?",
                (node_run_id,),
            ).fetchone()
        return row["node_id"] if row is not None else None

    def get_short_id_for_node_run(self, node_run_id: str) -> str | None:
        """Return the short ID for a given node_run_id, or None when absent.

        Prefers ``short_id`` (written by the engine alongside the UUID storage
        key for REQ-PIPELINE-029 nodes); falls back to ``node_id`` for legacy
        rows whose storage key already IS the short ID.
        """
        with self._connect() as conn:
            row = conn.execute(
                "SELECT node_id, short_id FROM node_runs WHERE id = ?",
                (node_run_id,),
            ).fetchone()
        if row is None:
            return None
        return row["short_id"] or row["node_id"]

    def get_variable_scope_for_node_run(self, node_run_id: str) -> str | None:
        """Return the boundary discriminator for a single node run.

        The row-at-a-time counterpart of the ``variable_scope`` field
        :meth:`list_run_node_run_states` exposes, for the emitters that already
        hold one ``node_run_id`` and never list the run (``hitl.respond.accept``,
        ``runs.cancel``). Their ``node_run_state_changed`` frame must carry the
        tag too: an absent tag reads as NULL, which
        :func:`belongs_to_run_scope` classifies as the invoking pipeline's own
        node, so a subpipeline HITL node's transition would repaint a colliding
        parent DAG node (REQ-PIPELINE-030 bug-016).
        """
        with self._connect() as conn:
            row = conn.execute(
                "SELECT variable_scope FROM node_runs WHERE id = ?",
                (node_run_id,),
            ).fetchone()
        return row["variable_scope"] if row is not None else None

    def _session_chain_short_ids(self, conn: sqlite3.Connection, run_id: str) -> set[str]:
        """Return the short ids of the run's nodes that resume a shared/fork session."""
        row = conn.execute(
            "SELECT s.nodes FROM runs r JOIN dag_snapshots s ON s.id = r.dag_snapshot_id "
            "WHERE r.id = ?",
            (run_id,),
        ).fetchone()
        if row is None:
            return set()
        try:
            nodes = json.loads(row["nodes"])
        except (json.JSONDecodeError, TypeError):
            return set()
        return {
            node["id"]
            for node in nodes
            if isinstance(node, dict)
            and isinstance(node.get("config"), dict)
            and node["config"].get("context") in _SESSION_CHAIN_CONTEXTS
        }

    def get_run_usage(
        self,
        run_id: str,
        project_id: str,
        node_ids: list[str] | None = None,
        models: list[str] | None = None,
    ) -> dict | None:
        """Return the run's token ledger in execution order (REQ-PIPELINE-090 AC-001).

        Token-only: no cost or rendering fields (AC-007). Each invocation is
        attributed to its `served_model` alone (AC-002; helper-agent tokens
        were folded in by the engine). Returns None when the run is not in
        the project.
        """
        if not self.run_in_project(run_id, project_id):
            return None
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT u.*, nr.short_id AS short_id, nr.item_key AS item_key "
                "FROM node_run_usage u "
                "LEFT JOIN node_runs nr ON nr.id = u.node_run_id "
                "WHERE u.run_id = ? ORDER BY u.created_at, u.rowid",
                (run_id,),
            ).fetchall()
            chain_node_ids = self._session_chain_short_ids(conn, run_id)
        node_filter = set(node_ids or [])
        model_filter = set(models or [])
        invocations = []
        for row in rows:
            node_id = row["short_id"] or row["node_id"]
            if node_filter and node_id not in node_filter and row["node_id"] not in node_filter:
                continue
            if model_filter and row["served_model"] not in model_filter:
                continue
            invocations.append(_usage_invocation_to_wire(row, node_id, node_id in chain_node_ids))
        return {"run_id": run_id, "invocations": invocations}

    def get_run_interactions(
        self,
        run_id: str,
        project_id: str,
        node_id: str,
        attempt: int | None = None,
    ) -> dict | None:
        """Return the ordered per-turn timeline of one node invocation (AC-006).

        Defaults to the node's latest attempt. Returns None when the run is
        not in the project.
        """
        if not self.run_in_project(run_id, project_id):
            return None
        with self._connect() as conn:
            base = (
                "FROM node_run_turns t LEFT JOIN node_runs nr ON nr.id = t.node_run_id "
                "WHERE t.run_id = ? AND (t.node_id = ? OR nr.short_id = ?)"
            )
            if attempt is None:
                latest = conn.execute(
                    "SELECT MAX(t.attempt_number) AS latest " + base,
                    (run_id, node_id, node_id),
                ).fetchone()
                attempt = latest["latest"]
            rows = (
                conn.execute(
                    "SELECT t.*, nr.short_id AS short_id " + base + " AND t.attempt_number = ? "
                    "ORDER BY t.sub_agent_tool_use_id IS NOT NULL, t.turn_index, t.rowid",
                    (run_id, node_id, node_id, attempt),
                ).fetchall()
                if attempt is not None
                else []
            )
        return {
            "run_id": run_id,
            "node_id": node_id,
            "attempt": attempt,
            "turns": [_turn_row_to_wire(row) for row in rows],
        }

    def run_in_project(self, run_id: str, project_id: str) -> bool:
        """Return True when the run exists and belongs to `project_id`."""
        with self._connect() as conn:
            row = conn.execute(
                "SELECT 1 FROM runs r WHERE r.id = ? AND EXISTS ("
                "  SELECT 1 FROM pipelines p"
                "  JOIN projects pr ON rtrim(p.workspace_path, '/') = rtrim(pr.workspace_path, '/')"
                "  WHERE p.id = r.pipeline_id AND pr.id = ?)",
                (run_id, project_id),
            ).fetchone()
        return row is not None

    def get_node_name_map_for_run(self, run_id: str) -> dict[str, str]:
        """Return ``{node_id: node_name}`` for the run's DAG snapshot.

        Falls back to ``node_id`` when the YAML did not specify a name.
        Returns an empty mapping when the run or its snapshot cannot be
        resolved (e.g. an orphaned record); callers must treat the absent
        case the same as a missing entry.
        """
        with self._connect() as conn:
            run_row = conn.execute(
                "SELECT dag_snapshot_id FROM runs WHERE id = ?",
                (run_id,),
            ).fetchone()
            if run_row is None:
                return {}
            snapshot_row = conn.execute(
                "SELECT nodes FROM dag_snapshots WHERE id = ?",
                (run_row["dag_snapshot_id"],),
            ).fetchone()
        if snapshot_row is None:
            return {}
        try:
            nodes = json.loads(snapshot_row["nodes"])
        except (json.JSONDecodeError, TypeError):
            return {}
        name_map: dict[str, str] = {}
        for node in nodes:
            if isinstance(node, dict) and "id" in node:
                name_map[node["id"]] = node.get("name") or node["id"]
        return name_map

    def get_pipeline_id_for_node_run(self, node_run_id: str) -> str | None:
        """Return the ``pipeline_id`` for a given ``node_run_id``, or ``None``.

        Joins ``node_runs`` to ``runs`` to resolve the owning pipeline.
        Used by ``node_run.draft.get`` to authorise reads against the project
        owner (REQ-SERVER-022 AC-003).
        """
        with self._connect() as conn:
            row = conn.execute(
                "SELECT r.pipeline_id FROM node_runs nr "
                "JOIN runs r ON r.id = nr.run_id "
                "WHERE nr.id = ?",
                (node_run_id,),
            ).fetchone()
        return row["pipeline_id"] if row is not None else None

    def get_node_run_pipeline_context(
        self, run_id: str, node_run_id: str
    ) -> NodeRunPipelineContext | None:
        """Return what resolves which pipeline a node run of *run_id* belongs to, or ``None``.

        ``None`` when the node run does not exist or belongs to another run, so a foreign
        node run resolves nothing. ``variable_scope`` is the node run's recorded scope, or
        the run id for a node run of the run's own top-level pipeline.
        """
        with self._connect() as conn:
            row = conn.execute(
                "SELECT id, node_id, short_id, variable_scope FROM node_runs "
                "WHERE id = ? AND run_id = ?",
                (node_run_id, run_id),
            ).fetchone()
            run = conn.execute(
                "SELECT id, pipeline_id, binding_profile, dag_snapshot_id FROM runs WHERE id = ?",
                (run_id,),
            ).fetchone()
            if row is None or run is None:
                return None
            node_runs = conn.execute(
                "SELECT id, node_id, short_id, variable_scope FROM node_runs WHERE run_id = ?",
                (run_id,),
            ).fetchall()
        snapshot = self.get_dag_snapshot(run["dag_snapshot_id"])
        if snapshot is None:
            return None
        return NodeRunPipelineContext(
            run_id=run["id"],
            pipeline_id=run["pipeline_id"],
            binding_profile=run["binding_profile"],
            variable_scope=row["variable_scope"] or run["id"],
            snapshot=snapshot,
            node_runs=[dict(node_run) for node_run in node_runs],
        )

    def generated_pack_keys_for_run(self, run_id: str) -> dict[str, str]:
        """Return the generated-pack keys *run_id* recorded, keyed by pack name; empty when none."""
        with self._connect() as conn:
            return recorded_generated_pack_keys(conn, run_id)

    def update_node_run_status(
        self, node_run_id: str, status: str, *, failure_reason: str | None = None
    ) -> bool:
        """Transition a node run to a new status. Returns True when a row was updated.

        ``failure_reason``, when given, is stamped alongside the status
        (REQ-SERVER-037 task-03: resetting a stale node run on restart-resume
        records why it was reset, distinct from a real execution failure).
        """
        with self._connect() as conn:
            if failure_reason is not None:
                cursor = conn.execute(
                    "UPDATE node_runs SET status = ?, failure_reason = ? WHERE id = ?",
                    (status, failure_reason, node_run_id),
                )
            else:
                cursor = conn.execute(
                    "UPDATE node_runs SET status = ? WHERE id = ?",
                    (status, node_run_id),
                )
        return cursor.rowcount > 0

    def move_node_run_status(self, node_run_id: str, from_status: str, to_status: str) -> bool:
        """Move a node run from one status to another; return False when it is not in the first.

        For a change that races with the engine, which may have ended the step in the meantime: a
        finished step is never put back.
        """
        with self._connect() as conn:
            cursor = conn.execute(
                "UPDATE node_runs SET status = ? WHERE id = ? AND status = ?",
                (to_status, node_run_id, from_status),
            )
        return cursor.rowcount > 0

    def settle_answered_node_run(self, node_run_id: str, status: str) -> str:
        """Move a node run whose person answered to *status*; return the status it then has.

        The engine reads the stored answer at once and can already have continued, or even
        finished, the node. Only a node run that is still open moves, so a finished step is never
        put back to `running`.
        """
        with self._lock, self._connect() as conn:
            conn.execute(
                "UPDATE node_runs SET status = ? "
                "WHERE id = ? AND status IN ('hitl_needed', 'running', 'paused')",
                (status, node_run_id),
            )
            row = conn.execute(
                "SELECT status FROM node_runs WHERE id = ?", (node_run_id,)
            ).fetchone()
        return row[0] if row is not None else status

    def cancel_waiting_batch_node_runs(self, run_id: str) -> int:
        """End the `waiting_for_batch` node runs of a run as `cancelled` (REQ-PIPELINE-131).

        A waiting run has no engine process left to settle its parked nodes, so a
        cancel must. Returns the number of node runs ended.
        """
        with self._lock, self._connect() as conn:
            cursor = conn.execute(
                "UPDATE node_runs SET status = 'cancelled', "
                "end_timestamp = COALESCE(end_timestamp, ?) "
                "WHERE run_id = ? AND status = 'waiting_for_batch'",
                (_now_iso8601(), run_id),
            )
        return cursor.rowcount

    def list_open_batch_jobs(self, run_id: str | None = None) -> list[dict]:
        """The `in_progress` Message Batches jobs of live runs, oldest first (REQ-PIPELINE-131).

        Every open job whose run is not terminal, or only those of *run_id* when given
        (a cancel ends the jobs of a run whatever the run's status then is).
        """
        query = "SELECT j.id, j.run_id, j.node_id, j.batch_id FROM batch_jobs j "
        parameters: tuple[str, ...]
        if run_id is not None:
            query += "WHERE j.status = 'in_progress' AND j.run_id = ? "
            parameters = (run_id,)
        else:
            marks = ",".join("?" for _ in _TERMINAL_RUN_STATUSES)
            query += (
                "JOIN runs r ON r.id = j.run_id "
                f"WHERE j.status = 'in_progress' AND r.status NOT IN ({marks}) "
            )
            parameters = _TERMINAL_RUN_STATUSES
        with self._connect() as conn:
            rows = conn.execute(query + "ORDER BY j.submitted_at ASC", parameters).fetchall()
        return [dict(row) for row in rows]

    def mark_batch_job(self, job_id: str, status: str) -> bool:
        """Record that an open batch job `ended` or was `cancelled` (REQ-PIPELINE-131)."""
        if status not in ("ended", "cancelled"):
            raise ValueError(f"a batch job settles ended or cancelled, got {status!r}")
        with self._lock, self._connect() as conn:
            cursor = conn.execute(
                "UPDATE batch_jobs SET status = ?, ended_at = ? "
                "WHERE id = ? AND status = 'in_progress'",
                (status, _now_iso8601(), job_id),
            )
        return cursor.rowcount > 0

    def list_ready_waiting_runs(self) -> list[dict]:
        """The `waiting` runs whose batch jobs have all ended, oldest start first (REQ-PIPELINE-131)."""
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT r.id FROM runs r WHERE r.status = 'waiting' "
                f"AND {_READY_WAITING_JOBS} ORDER BY r.start_timestamp ASC"
            ).fetchall()
        runs = (self.get_run_raw(row["id"]) for row in rows)
        return [run for run in runs if run is not None]

    def lane_has_free_slot(self, run_id: str) -> bool:
        """Whether the run's lane has fewer running or paused runs than its cap, excluding itself.

        The lane is the run's branch, narrowed to its concurrency key when it has one
        (REQ-PIPELINE-140). A waiting run being resumed claims the slot by becoming `running`.
        """
        with self._connect() as conn:
            run = conn.execute(
                "SELECT branch_id, concurrency_key FROM runs WHERE id = ?", (run_id,)
            ).fetchone()
            if run is None:
                return False
            branch = conn.execute(
                "SELECT max_concurrent_runs FROM branches WHERE id = ?", (run["branch_id"],)
            ).fetchone()
            holders = self._active_run_ids(
                conn, run["branch_id"], run["concurrency_key"], include_ready_waiting=False
            )
        others = [holder for holder in holders if holder != run_id]
        return branch is not None and len(others) < branch["max_concurrent_runs"]

    def resume_waiting_run(self, run_id: str) -> bool:
        """Move a `waiting` run back to `running`; False when it is no longer waiting.

        Raises:
            UpgradeInProgressError: the server is being upgraded.
        """
        with self._start_gate.starting(), self._lock, self._connect() as conn:
            cursor = conn.execute(
                "UPDATE runs SET status = 'running' WHERE id = ? AND status = 'waiting'",
                (run_id,),
            )
        return cursor.rowcount > 0

    def respawn_paused_run(self, run_id: str) -> bool:
        """Mark a paused run whose engine is gone `running` again, before a new engine starts.

        Raises:
            UpgradeInProgressError: the server is being upgraded.
        """
        with self._start_gate.starting():
            return self.transition_run(run_id, "running")

    def get_node_run(self, node_run_id: str) -> dict | None:
        """Return the full `node_runs` row for `node_run_id`, or `None`.

        REQ-PIPELINE-073: the row-at-a-time counterpart `pause_node` /
        `inspect_paused_node` / `patch_and_resume` need -- unlike the
        narrower single-column lookups above, these handlers need the
        row's `status` (to guard against a non-`running` or `hitl_needed`
        target) and `pid` (to signal the process) together.
        """
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM node_runs WHERE id = ?", (node_run_id,)).fetchone()
        if row is None:
            return None
        return with_current_node_type_names(
            resolve_blob_fields(self._blob_root, dict(row), ("output", "output_detail"))
        )

    # ------------------------------------------------------------------
    # REQ-PIPELINE-073: debug-mode pause/restart state (`paused_nodes`)
    # ------------------------------------------------------------------

    def create_paused_node_record(
        self,
        *,
        node_run_id: str,
        run_id: str,
        node_id: str,
        pid: int,
        inputs: str,
        outputs: str | None,
        config: str,
        run_state: str,
        schema_version: int,
        paused_at: str,
    ) -> None:
        """Insert one `paused_nodes` row, capturing a node's pause-time state.

        `inputs` / `outputs` / `config` / `run_state` are pre-serialized JSON
        text -- the caller (the `pause_node` handler) owns composing them from
        `run_variables`, `node_runs.output`/`output_detail`, and the pipeline's
        own node config, so this method stays a plain row write with no
        JSON-shape knowledge of its own.
        """
        with self._connect() as conn:
            conn.execute(
                "INSERT INTO paused_nodes "
                "(node_run_id, run_id, node_id, pid, inputs, outputs, "
                "config, run_state, schema_version, paused_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    node_run_id,
                    run_id,
                    node_id,
                    pid,
                    inputs,
                    outputs,
                    config,
                    run_state,
                    schema_version,
                    paused_at,
                ),
            )

    def get_paused_node_record(self, node_run_id: str) -> dict | None:
        """Return the `paused_nodes` row for `node_run_id`, or `None` when absent."""
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM paused_nodes WHERE node_run_id = ?", (node_run_id,)
            ).fetchone()
        return dict(row) if row is not None else None

    def update_paused_node_config(self, node_run_id: str, config: str) -> bool:
        """Overwrite a paused node's stored config with a validated patch applied.

        Returns True when a row was updated. Called by `patch_and_resume`
        after validating the patch touches no structural field.
        """
        with self._connect() as conn:
            cursor = conn.execute(
                "UPDATE paused_nodes SET config = ? WHERE node_run_id = ?",
                (config, node_run_id),
            )
        return cursor.rowcount > 0

    def delete_paused_node_record(self, node_run_id: str) -> bool:
        """Remove a `paused_nodes` row once the node has resumed.

        Returns True when a row was deleted. Called by `patch_and_resume`
        after the subprocess has been signalled back to running -- the
        pause window is over, so `inspect_paused_node` should no longer
        find it.
        """
        with self._connect() as conn:
            cursor = conn.execute("DELETE FROM paused_nodes WHERE node_run_id = ?", (node_run_id,))
        return cursor.rowcount > 0

    # ------------------------------------------------------------------
    # REQ-PLATFORM-030: Autonomous Pipeline Monitor -- pending patches and
    # supervised-mode amendments
    # ------------------------------------------------------------------

    def create_pending_node_patch(
        self,
        *,
        run_id: str,
        node_id: str,
        patch: str,
        monitor_run_id: str | None,
        confidence: float,
        rationale: str | None,
    ) -> None:
        """Queue an autonomous-mode patch for a not-yet-started TARGET node.

        `patch` is pre-serialized JSON text (allowlisted fields only -- the
        caller, `propose_or_apply_node_amendment`, validates this before
        calling). One row per `(run_id, node_id)`: a later proposal for the
        same node before the engine has consumed the first one replaces it
        outright, matching "the monitor's latest judgement wins" rather than
        stacking patches.
        """
        with self._connect() as conn:
            conn.execute(
                "INSERT INTO pending_node_patches "
                "(run_id, node_id, patch, monitor_run_id, confidence, rationale, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT (run_id, node_id) DO UPDATE SET "
                "patch = excluded.patch, monitor_run_id = excluded.monitor_run_id, "
                "confidence = excluded.confidence, rationale = excluded.rationale, "
                "created_at = excluded.created_at",
                (
                    run_id,
                    node_id,
                    patch,
                    monitor_run_id,
                    confidence,
                    rationale,
                    _now_iso8601(),
                ),
            )

    def create_amendment(
        self,
        *,
        target_run_id: str,
        target_node_id: str,
        patch: str,
        monitor_run_id: str | None,
        confidence: float,
        rationale: str | None,
    ) -> dict:
        """Queue a supervised-mode amendment for human review (AC-004).

        Returns the stored row. `patch` is pre-serialized JSON text.
        """
        now = _now_iso8601()
        with self._connect() as conn:
            row = conn.execute(
                "INSERT INTO monitor_amendments "
                "(target_run_id, target_node_id, monitor_run_id, patch, confidence, "
                " rationale, status, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, 'pending', ?) "
                "RETURNING *",
                (
                    target_run_id,
                    target_node_id,
                    monitor_run_id,
                    patch,
                    confidence,
                    rationale,
                    now,
                ),
            ).fetchone()
        return dict(row)

    def list_amendments(
        self, *, target_run_id: str | None = None, status: str | None = None
    ) -> list[dict]:
        """List queued amendments, optionally filtered by target run and/or status."""
        clauses: list[str] = []
        params: list[str] = []
        if target_run_id is not None:
            clauses.append("target_run_id = ?")
            params.append(target_run_id)
        if status is not None:
            clauses.append("status = ?")
            params.append(status)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._connect() as conn:
            rows = conn.execute(
                f"SELECT * FROM monitor_amendments {where} ORDER BY id", params
            ).fetchall()
        return [dict(row) for row in rows]

    def get_amendment(self, amendment_id: int) -> dict | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM monitor_amendments WHERE id = ?", (amendment_id,)
            ).fetchone()
        return dict(row) if row is not None else None

    def resolve_amendment(self, amendment_id: int, status: str) -> bool:
        """Transition an amendment to a terminal review status.

        `status` is caller-validated (e.g. 'approved' / 'rejected') -- this
        method stays a plain row write with no vocabulary knowledge of its
        own, mirroring `resolve_incident`. Returns True when a pending row
        was updated; a non-pending row (already resolved) is left untouched.
        """
        with self._connect() as conn:
            cursor = conn.execute(
                "UPDATE monitor_amendments SET status = ?, resolved_at = ? "
                "WHERE id = ? AND status = 'pending'",
                (status, _now_iso8601(), amendment_id),
            )
        return cursor.rowcount > 0

    def fail_node_runs_for_run(
        self,
        run_id: str,
        failure_reason: str,
        end_timestamp: str | None = None,
    ) -> int:
        """Stamp every non-terminal node_run of ``run_id`` as ``failed``.

        REQ-UI-058 bug-013: when the pipeline-engine subprocess dies
        (`subprocess_died`), the engine process that owned the in-flight
        node_run never gets a chance to write its own terminal status --
        only the runs row is stamped by the caller. Left untouched, that
        node_run stays `running` forever with no `failure_reason`, so the
        monitor's fallback chain (failureReason -> nodeOutputs -> liveOutput
        -> completion card) has nothing to render.

        First-terminal-write-wins, mirroring `transition_run`: a node_run
        that already reached a terminal status (e.g. it completed just
        before the process died) is left untouched by the `WHERE` guard.

        Returns the number of node_run rows updated.
        """
        effective_end = end_timestamp or _now_iso8601()
        with self._lock, self._connect() as conn:
            cursor = conn.execute(
                "UPDATE node_runs SET status = 'failed', "
                "end_timestamp = COALESCE(end_timestamp, ?), "
                "failure_reason = COALESCE(failure_reason, ?) "
                "WHERE run_id = ? "
                # `skipped` (REQ-PIPELINE-021) is terminal — a pruned node never
                # ran, so orphan-recovery must not resurrect it as `failed`.
                "AND status NOT IN ('completed', 'failed', 'cancelled', 'skipped')",
                (effective_end, failure_reason, run_id),
            )
        return cursor.rowcount

    # ------------------------------------------------------------------
    # Incident store access (REQ-SERVER-028)
    # ------------------------------------------------------------------

    def record_incident(
        self,
        run_id: str,
        pipeline_id: str,
        failure_reason: str,
        node_id: str | None = None,
        node_type: str | None = None,
        output_detail: str | None = None,
        severity: str = "error",
        suggested_fix: str | None = None,
    ) -> dict:
        """Append (or dedupe into) an incident row in the engine-owned table.

        Mirrors `pipeline/artalized_pipeline/state.py:SQLiteStateStore.record_incident` per the
        two-writer convention: same dedupe key ``(run_id, node_id, failure
        signature)``, same increment-on-repeat semantics, so an MCP-written
        incident and an engine-written incident for the same failure collapse
        into one row. Returns the stored row plus a ``created`` flag that is
        ``True`` only when a new row was inserted.

        bug-003: the write is a single atomic ``ON CONFLICT`` upsert (a
        per-process lock cannot serialise this process against the engine
        writer on the shared DB file), and ``node_id`` is stored as ``''``
        (never NULL) so the UNIQUE dedupe constraint covers run-level
        incidents too. ``occurrence_count == 1`` identifies a fresh insert.
        """
        signature = _normalize_failure_signature(failure_reason)
        stored_node_id = node_id if node_id is not None else ""
        now = _now_iso8601()
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "INSERT INTO engine_incidents "
                "(run_id, pipeline_id, node_id, node_type, failure_signature, "
                " failure_reason, output_detail, severity, suggested_fix, "
                " occurrence_count, created_at, last_occurred_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?) "
                "ON CONFLICT (run_id, node_id, failure_signature) "
                "DO UPDATE SET occurrence_count = occurrence_count + 1, "
                "              last_occurred_at = excluded.last_occurred_at "
                "RETURNING *",
                (
                    run_id,
                    pipeline_id,
                    stored_node_id,
                    node_type,
                    signature,
                    failure_reason,
                    output_detail,
                    severity,
                    suggested_fix,
                    now,
                    now,
                ),
            ).fetchone()
        return {
            **_incident_row_to_dict(row),
            "created": row["occurrence_count"] == 1,
        }

    def list_incidents(
        self,
        run_id: str | None = None,
        pipeline_id: str | None = None,
        resolved: bool | None = None,
        include_sub_runs: bool = False,
        project_id: str | None = None,
    ) -> list[dict]:
        """Return incident rows from the engine-owned table, newest first.

        Reads the engine state store directly — the same way run state is
        surfaced — with no server-side copy. The pipeline filter matches the
        stored ``pipeline_id`` column or the owning run's ``runs.pipeline_id``
        so both the engine-config id and the server registry id resolve.

        A node of a nested sub-pipeline run records its incident under a scoped
        run id, ``<run id>/<scope>`` (for example ``<run>/<uuid>#attempt2``), so
        the exact ``run_id`` filter never sees it. ``include_sub_runs`` widens
        that filter to the run's own incidents plus every scoped one beneath it.
        """
        clauses: list[str] = []
        params: list[object] = []
        if run_id is not None and include_sub_runs:
            # substr, not LIKE: a run id is matched literally, whatever characters it holds.
            sub_run_prefix = f"{run_id}/"
            clauses.append("(incident.run_id = ? OR substr(incident.run_id, 1, ?) = ?)")
            params.extend([run_id, len(sub_run_prefix), sub_run_prefix])
        elif run_id is not None:
            clauses.append("incident.run_id = ?")
            params.append(run_id)
        if pipeline_id is not None:
            clauses.append(
                "(incident.pipeline_id = ? OR incident.run_id IN "
                "(SELECT id FROM runs WHERE pipeline_id = ?))"
            )
            params.extend([pipeline_id, pipeline_id])
        if resolved is not None:
            clauses.append("incident.resolved = ?")
            params.append(1 if resolved else 0)
        if project_id is not None:
            clauses.append(_INCIDENT_PROJECT_SCOPE_SQL)
            params.append(project_id)
        where = f" WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._connect() as conn:
            rows = conn.execute(
                f"SELECT incident.* FROM engine_incidents AS incident{where} "
                "ORDER BY incident.last_occurred_at DESC, incident.id DESC",
                tuple(params),
            ).fetchall()
            records = [_incident_row_to_dict(row) for row in rows]
            _attach_node_short_ids(conn, records)
            _attach_run_pipeline_ids(conn, records)
        return records

    def get_incident(self, incident_id: int) -> dict | None:
        """Return one incident row by id, or ``None`` when absent."""
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM engine_incidents WHERE id = ?", (incident_id,)
            ).fetchone()
            if row is None:
                return None
            record = _incident_row_to_dict(row)
            _attach_node_short_ids(conn, [record])
            _attach_run_pipeline_ids(conn, [record])
        return record

    def incident_belongs_to_project(self, incident_id: int, project_id: str) -> bool:
        """Return whether the incident's run belongs to *project_id*.

        ``False`` for an unknown incident and for one whose run row no longer
        exists, so a project-scoped caller never reaches either.
        """
        with self._connect() as conn:
            row = conn.execute(
                "SELECT 1 FROM engine_incidents AS incident "
                f"WHERE incident.id = ? AND {_INCIDENT_PROJECT_SCOPE_SQL}",
                (incident_id, project_id),
            ).fetchone()
        return row is not None

    def resolve_incident(self, incident_id: int) -> bool:
        """Mark one incident resolved in the engine-owned table.

        One resolve action per distinct incident, not per occurrence.
        Returns ``True`` when a row was updated.
        """
        with self._lock, self._connect() as conn:
            cursor = conn.execute(
                "UPDATE engine_incidents SET resolved = 1 WHERE id = ?",
                (incident_id,),
            )
        return cursor.rowcount > 0

    def resolve_project_incidents(self, incident_ids: list[int], project_id: str) -> list[int]:
        """Mark the open incidents among *incident_ids* that belong to *project_id* resolved.

        Returns the ids that changed. An unknown id, an incident of another project and one
        that is already resolved are left alone. The ids travel as one JSON parameter, so
        their number is not bound by SQLite's limit on parameters.
        """
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                "UPDATE engine_incidents AS incident SET resolved = 1 "
                "WHERE incident.resolved = 0 "
                "AND incident.id IN (SELECT value FROM json_each(?)) "
                f"AND {_INCIDENT_PROJECT_SCOPE_SQL} RETURNING id",
                (json.dumps(incident_ids), project_id),
            ).fetchall()
        return sorted(row["id"] for row in rows)

    def open_incident_pipelines(self) -> dict[int, str | None]:
        """Return the registry pipeline id of every open incident's run, by incident id.

        The value is ``None`` when the run row no longer exists.
        """
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT incident.id, r.pipeline_id FROM engine_incidents AS incident "
                f"LEFT JOIN runs r ON r.id = {_INCIDENT_ROOT_RUN_ID_SQL} "
                "WHERE incident.resolved = 0"
            ).fetchall()
        return {row["id"]: row["pipeline_id"] for row in rows}

    def max_incident_id(self) -> int:
        """Return the highest incident id, or 0 when the table is empty.

        The broadcast loop uses this to baseline on startup so pre-existing
        incidents are not re-announced, then announces only rows above the
        baseline (row creation happens only on the first occurrence of a
        failure signature within a run, so repeats never re-emit).
        """
        with self._connect() as conn:
            row = conn.execute(
                "SELECT COALESCE(MAX(id), 0) AS max_id FROM engine_incidents"
            ).fetchone()
        return int(row["max_id"])

    def list_incidents_after(self, incident_id: int) -> list[dict]:
        """Return incident rows with id greater than *incident_id*, oldest first."""
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM engine_incidents WHERE id > ? ORDER BY id",
                (incident_id,),
            ).fetchall()
            records = [_incident_row_to_dict(row) for row in rows]
            _attach_node_short_ids(conn, records)
            _attach_run_pipeline_ids(conn, records)
        return records

    # ------------------------------------------------------------------
    # Branch + run write path (REQ-SERVER-016 trigger_pipeline wiring)
    # ------------------------------------------------------------------

    def get_or_create_branch(
        self,
        pipeline_id: str,
        branch_name: str,
        max_concurrent_runs: int = 1,
        on_cap_reached: str = "queue",
    ) -> dict:
        """Return an existing branch or create one; idempotent on concurrent creation.

        Mirrors `pipeline/artalized_pipeline/identity.py:IdentityStore.get_or_create_branch` so
        the server and engine agree on branch identity for a given
        `(pipeline_id, branch_name)`.
        """
        if on_cap_reached not in _VALID_ON_CAP_REACHED:
            raise ValueError(
                f"on_cap_reached must be one of {_VALID_ON_CAP_REACHED}, got {on_cap_reached!r}"
            )
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM branches WHERE pipeline_id = ? AND branch_name = ?",
                (pipeline_id, branch_name),
            ).fetchone()
            if row is not None:
                return _branch_row_to_dict(row)
            branch_id = str(uuid6.uuid7())
            created_at = _now_iso8601()
            cursor = conn.execute(
                "INSERT INTO branches "
                "(id, pipeline_id, branch_name, max_concurrent_runs, on_cap_reached, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (pipeline_id, branch_name) DO NOTHING",
                (
                    branch_id,
                    pipeline_id,
                    branch_name,
                    max_concurrent_runs,
                    on_cap_reached,
                    created_at,
                ),
            )
            if cursor.rowcount == 0:
                # Another process created the branch between the read and the insert.
                row = conn.execute(
                    "SELECT * FROM branches WHERE pipeline_id = ? AND branch_name = ?",
                    (pipeline_id, branch_name),
                ).fetchone()
                return _branch_row_to_dict(row)
        return {
            "id": branch_id,
            "pipeline_id": pipeline_id,
            "branch_name": branch_name,
            "max_concurrent_runs": max_concurrent_runs,
            "on_cap_reached": on_cap_reached,
            "created_at": created_at,
        }

    def count_active_runs(self, branch_id: str) -> int:
        """Return the number of active (running or paused) runs for a branch."""
        with self._connect() as conn:
            row = conn.execute(
                "SELECT COUNT(*) AS n FROM runs "
                "WHERE branch_id = ? AND status IN ('running', 'paused')",
                (branch_id,),
            ).fetchone()
        return int(row["n"])

    def get_oldest_active_run(self, branch_id: str) -> dict | None:
        """Return the oldest running or paused run for a branch, or None."""
        with self._connect() as conn:
            row = conn.execute(
                "SELECT r.*, b.branch_name AS branch_name FROM runs r "
                "LEFT JOIN branches b ON r.branch_id = b.id "
                "WHERE r.branch_id = ? AND r.status IN ('running', 'paused') "
                "ORDER BY r.start_timestamp ASC LIMIT 1",
                (branch_id,),
            ).fetchone()
        return _run_row_to_dict(row) if row is not None else None

    def _insert_run_row(
        self,
        conn: sqlite3.Connection,
        status: str,
        *,
        pipeline_id: str,
        branch_id: str,
        trigger_source: str,
        dag_snapshot_id: str,
        parent_run_id: str | None = None,
        trigger_metadata: str | None = None,
        invocation_context: str | None = None,
        binding_profile: str | None = None,
        max_retries: int | None = None,
        timeout_seconds: int | None = None,
        replay_of_node_run_id: str | None = None,
        non_interactive: bool = False,
        is_continuation: bool = False,
        continuation_rerun: list[str] | None = None,
        workspace_acceptance: str | None = None,
        origin_url: str | None = None,
        concurrency_key: str | None = None,
        spend_cap_tokens: int | None = None,
    ) -> tuple[str, int, str]:
        """Insert a `runs` row on *conn*, inside the caller's open transaction.

        Assigns the next `run_number` of the pipeline. Returns the new run id, its
        run number and its start timestamp.
        """
        run_id = str(uuid6.uuid7())
        started_at = _now_iso8601()
        row = conn.execute(
            "SELECT COALESCE(MAX(run_number), 0) AS max_num FROM runs WHERE pipeline_id = ?",
            (pipeline_id,),
        ).fetchone()
        next_number = int(row["max_num"]) + 1
        conn.execute(
            "INSERT INTO runs "
            "(id, pipeline_id, branch_id, run_number, trigger_source, "
            "trigger_metadata, dag_snapshot_id, parent_run_id, status, "
            "start_timestamp, end_timestamp, failure_reason, "
            "invocation_context, binding_profile, max_retries, "
            "timeout_seconds, replay_of_node_run_id, "
            "non_interactive, is_continuation, continuation_rerun, "
            "workspace_acceptance, origin_url, concurrency_key, spend_cap_tokens) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                run_id,
                pipeline_id,
                branch_id,
                next_number,
                trigger_source,
                trigger_metadata,
                dag_snapshot_id,
                parent_run_id,
                status,
                started_at,
                None,
                None,
                invocation_context,
                binding_profile,
                max_retries,
                timeout_seconds,
                replay_of_node_run_id,
                1 if non_interactive else 0,
                1 if is_continuation else 0,
                json.dumps(continuation_rerun) if continuation_rerun else None,
                workspace_acceptance,
                origin_url,
                concurrency_key,
                spend_cap_tokens,
            ),
        )
        return run_id, next_number, started_at

    def create_run(
        self,
        pipeline_id: str,
        branch_id: str,
        trigger_source: str,
        dag_snapshot_id: str,
        parent_run_id: str | None = None,
        trigger_metadata: str | None = None,
        invocation_context: str | None = None,
        binding_profile: str | None = None,
        max_retries: int | None = None,
        timeout_seconds: int | None = None,
        replay_of_node_run_id: str | None = None,
        non_interactive: bool = False,
        is_continuation: bool = False,
        continuation_rerun: list[str] | None = None,
        workspace_acceptance: str | None = None,
        origin_url: str | None = None,
    ) -> dict:
        """Create a new run row.

        REQ-PIPELINE-134: `is_continuation` marks the run as the continuation of
        the run named by `parent_run_id`; `continuation_rerun` lists the nodes the
        request named for a rerun, `workspace_acceptance` is the stored JSON of an
        accepted workspace difference and `origin_url` the workspace origin of the
        chain's first run.

        Assigns `run_number` atomically per `pipeline_id` (REQ-SERVER-016
        AC-007 / OQ-001). The row is created with `status = 'pending'`;
        callers transition to `'running'` via `transition_run` once the
        runner is ready to dispatch.

        `binding_profile` (REQ-UI-064 AC-004) records the profile this run was
        actually triggered with -- `None` when the trigger carried no explicit
        override, which renders as unknown/absent rather than a wrong value.

        `max_retries` and `timeout_seconds` (REQ-CLI-028 AC-002) record the
        run-level retry limit and compute timeout the caller chose -- `None`
        when the trigger carried none, so the pipeline-level retry limit governed
        the run and it had no compute limit of its own.

        `replay_of_node_run_id` (REQ-PIPELINE-108) marks the run as a replay of
        that recorded node execution; replay runs stay out of node history and
        analytics by default.

        `non_interactive` (REQ-PIPELINE-126 AC-003) records that the run has no
        human: a gate that declares a non-interactive outcome takes it instead of
        asking. The engine reads it back from the run row.

        Raises:
            sqlite3.IntegrityError: if `branch_id` or `parent_run_id` do not
                exist or if `trigger_source` is rejected by the CHECK constraint.
        """
        fields = dict(
            pipeline_id=pipeline_id,
            branch_id=branch_id,
            trigger_source=trigger_source,
            dag_snapshot_id=dag_snapshot_id,
            parent_run_id=parent_run_id,
            trigger_metadata=trigger_metadata,
            invocation_context=invocation_context,
            binding_profile=binding_profile,
            max_retries=max_retries,
            timeout_seconds=timeout_seconds,
            replay_of_node_run_id=replay_of_node_run_id,
            non_interactive=non_interactive,
            is_continuation=is_continuation,
            continuation_rerun=continuation_rerun,
            workspace_acceptance=workspace_acceptance,
            origin_url=origin_url,
        )
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                run_id, next_number, started_at = self._insert_run_row(conn, "pending", **fields)
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()
        return {
            "id": run_id,
            "pipeline_id": pipeline_id,
            "branch_id": branch_id,
            "run_number": next_number,
            "trigger_source": trigger_source,
            "trigger_metadata": trigger_metadata,
            "dag_snapshot_id": dag_snapshot_id,
            "parent_run_id": parent_run_id,
            "status": "pending",
            "start_timestamp": started_at,
            "end_timestamp": None,
            "failure_reason": None,
            "invocation_context": invocation_context,
            "binding_profile": binding_profile,
            "max_retries": max_retries,
            "timeout_seconds": timeout_seconds,
            "non_interactive": 1 if non_interactive else 0,
            "is_continuation": 1 if is_continuation else 0,
        }

    def concurrency_key_of(self, run_id: str) -> str | None:
        """Return the concurrency key stored on the run's row, `None` for an unkeyed run."""
        with self._connect() as conn:
            row = conn.execute(
                "SELECT concurrency_key FROM runs WHERE id = ?", (run_id,)
            ).fetchone()
        return row["concurrency_key"] if row is not None else None

    def create_retry(self, failed_run_id: str) -> str | None:
        """Create the row of the next attempt of *failed_run_id*; `None` when it has no row.

        A server upgrade does not refuse it: the run is active already (`list_active_runs`).

        The retry copies the failed attempt's inputs, context and run options.
        An unkeyed retry is created `pending` and is not counted against the cap.
        A keyed one is created `running`, so that it holds the key from this
        transaction on (REQ-PIPELINE-140).

        Raises:
            ConcurrencyKeyHeld: other runs took the key since the attempt failed
                and the lane's policy does not queue.
        """
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                failed = conn.execute(
                    "SELECT * FROM runs WHERE id = ?", (failed_run_id,)
                ).fetchone()
                run_id = None
                if failed is not None:
                    key = failed["concurrency_key"]
                    if key is not None:
                        self._require_free_key(conn, failed["branch_id"], key)
                    run_id, _number, _started = self._insert_run_row(
                        conn,
                        "pending" if key is None else "running",
                        pipeline_id=failed["pipeline_id"],
                        branch_id=failed["branch_id"],
                        trigger_source=failed["trigger_source"],
                        dag_snapshot_id=failed["dag_snapshot_id"],
                        parent_run_id=failed_run_id,
                        trigger_metadata=failed["trigger_metadata"],
                        invocation_context=failed["invocation_context"],
                        binding_profile=failed["binding_profile"],
                        max_retries=failed["max_retries"],
                        timeout_seconds=failed["timeout_seconds"],
                        spend_cap_tokens=failed["spend_cap_tokens"],
                        concurrency_key=key,
                    )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()
        return run_id

    def _require_free_key(
        self, conn: sqlite3.Connection, branch_id: str, concurrency_key: str
    ) -> None:
        """Refuse a retry whose key is at the branch's cap, unless the branch queues.

        A retry never cancels another run: under `cancel_oldest` the newer run wins.
        """
        branch = conn.execute(
            "SELECT max_concurrent_runs, on_cap_reached FROM branches WHERE id = ?", (branch_id,)
        ).fetchone()
        if branch is None or branch["on_cap_reached"] == "queue":
            return
        holders = self._active_run_ids(conn, branch_id, concurrency_key)
        if len(holders) >= branch["max_concurrent_runs"]:
            raise ConcurrencyKeyHeld(concurrency_key, holders[0])

    # ------------------------------------------------------------------
    # Deep audit (REQ-PIPELINE-152)
    # ------------------------------------------------------------------

    def create_deep_audit_plan(
        self,
        project_id: str,
        pipeline_id: str,
        plan: dict,
        cap_tokens: int | None,
        evidence_fingerprint: str | None,
        *,
        not_covered: list[dict] | None = None,
    ) -> dict:
        """Record a proposed deep-audit plan and return it."""
        plan_id = str(uuid6.uuid7())
        now = _now_iso8601()
        with self._lock, self._connect() as conn:
            conn.execute(
                "INSERT INTO deep_audit_plans (id, project_id, pipeline_id, status, plan, "
                "cap_tokens, evidence_fingerprint, not_covered, created_at, updated_at) "
                "VALUES (?, ?, ?, 'proposed', ?, ?, ?, ?, ?, ?)",
                (
                    plan_id,
                    project_id,
                    pipeline_id,
                    json.dumps(plan),
                    cap_tokens,
                    evidence_fingerprint,
                    json.dumps(not_covered if not_covered is not None else []),
                    now,
                    now,
                ),
            )
            row = conn.execute("SELECT * FROM deep_audit_plans WHERE id = ?", (plan_id,)).fetchone()
        return _deep_audit_plan_row_to_dict(row)

    def get_deep_audit_plan(self, deep_audit_id: str) -> dict | None:
        """Return one deep-audit plan, or None when it is unknown."""
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM deep_audit_plans WHERE id = ?", (deep_audit_id,)
            ).fetchone()
        return _deep_audit_plan_row_to_dict(row) if row is not None else None

    def update_deep_audit_plan(self, deep_audit_id: str, **fields: object) -> dict | None:
        """Update the named fields of a plan and return it (None when it is unknown).

        Only the fields in `_DEEP_AUDIT_UPDATABLE_FIELDS` are accepted; a JSON-valued
        field is passed as its Python value and stored encoded.

        Raises:
            ValueError: a field is not updatable.
            sqlite3.IntegrityError: `status` falls outside the vocabulary.
        """
        row = self._update_record(
            "deep_audit_plans",
            deep_audit_id,
            fields,
            updatable=_DEEP_AUDIT_UPDATABLE_FIELDS,
            json_fields=_DEEP_AUDIT_JSON_FIELDS,
        )
        return _deep_audit_plan_row_to_dict(row) if row is not None else None

    def list_deep_audit_plans(
        self,
        *,
        project_id: str | None = None,
        pipeline_id: str | None = None,
        status: str | None = None,
    ) -> list[dict]:
        """Return the plans matching every given filter, oldest first."""
        rows = self._list_records(
            "deep_audit_plans",
            {"project_id": project_id, "pipeline_id": pipeline_id, "status": status},
        )
        return [_deep_audit_plan_row_to_dict(row) for row in rows]

    def _update_record(
        self,
        table: str,
        record_id: str,
        fields: Mapping[str, object],
        *,
        updatable: frozenset[str],
        json_fields: frozenset[str],
    ) -> sqlite3.Row | None:
        """Update the named fields of one row, touch `updated_at` and return the row.

        A field in `json_fields` is stored encoded, except None, which is stored as NULL.

        Raises:
            ValueError: a field is not in `updatable`.
        """
        unknown = set(fields) - updatable
        if unknown:
            raise ValueError(f"not updatable {table} field(s): {sorted(unknown)}")
        assignments = ["updated_at = ?"]
        values: list[object] = [_now_iso8601()]
        for name, value in fields.items():
            encoded = name in json_fields and value is not None
            assignments.append(f"{name} = ?")
            values.append(json.dumps(value) if encoded else value)
        values.append(record_id)
        with self._lock, self._connect() as conn:
            conn.execute(f"UPDATE {table} SET {', '.join(assignments)} WHERE id = ?", values)
            row = conn.execute(f"SELECT * FROM {table} WHERE id = ?", (record_id,)).fetchone()
        return row

    def _list_records(self, table: str, filters: Mapping[str, str | None]) -> list[sqlite3.Row]:
        """Return the rows matching every filter whose value is not None, oldest first."""
        given = {column: value for column, value in filters.items() if value is not None}
        where = f"WHERE {' AND '.join(f'{column} = ?' for column in given)} " if given else ""
        with self._connect() as conn:
            rows = conn.execute(
                f"SELECT * FROM {table} {where}ORDER BY created_at, rowid", list(given.values())
            ).fetchall()
        return rows

    def list_deep_audit_summaries(
        self, project_id: str, pipeline_id: str, limit: int
    ) -> list[dict]:
        """The newest `limit` plans of a pipeline without their content, newest first."""
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT id, status, status_reason, superseded_by, cap_tokens, approved_cap_tokens, "
                "json_array_length(plan, '$.nodes') AS node_count, created_at, updated_at "
                "FROM deep_audit_plans WHERE project_id = ? AND pipeline_id = ? "
                "ORDER BY created_at DESC, rowid DESC LIMIT ?",
                (project_id, pipeline_id, limit),
            ).fetchall()
        return [dict(row) for row in rows]

    def record_deep_audit_session(
        self,
        deep_audit_id: str,
        node_identity: str,
        usage: dict[str, int | None],
        *,
        node_run_ids: Sequence[str] = (),
        verdicts: Sequence[DeepVerdict] = (),
        evidence: list[dict] | None = None,
        audit_node_run_id: str | None = None,
        definition_hash: str | None = None,
        model_tier: str | None = None,
        not_covered_reason: str | None = None,
    ) -> None:
        """Record one auditor session: its measured tokens and every verdict, in one transaction.

        A session with a cost row is therefore settled: its verdicts are stored with it, or it
        was recorded without any. `not_covered_reason` says why, and adds the node to the
        plan's `not_covered` in the same transaction. `usage` is keyed `input`, `output`,
        `cache_creation`, `cache_read`, `thinking`; a kind the session did not report stays NULL,
        never 0.

        Raises:
            ValueError: there are verdicts and `node_run_ids` is empty or names an unknown
                first node run.
            sqlite3.IntegrityError: a value falls outside the CHECK vocabulary or this
                deep audit already has a verdict for the first execution and scope.
        """
        with self._lock, self._connect() as conn:
            conn.execute(
                "INSERT INTO deep_audit_costs (deep_audit_id, audit_node_run_id, node_identity, "
                "definition_hash, model_tier, input_tokens, output_tokens, "
                "cache_creation_tokens, cache_read_tokens, thinking_tokens, "
                "created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    deep_audit_id,
                    audit_node_run_id,
                    node_identity,
                    definition_hash,
                    model_tier,
                    usage.get("input"),
                    usage.get("output"),
                    usage.get("cache_creation"),
                    usage.get("cache_read"),
                    usage.get("thinking"),
                    _now_iso8601(),
                ),
            )
            for verdict in verdicts:
                self._insert_deep_verdict(
                    conn,
                    deep_audit_id,
                    node_run_ids,
                    verdict,
                    definition_hash=definition_hash,
                    evidence=evidence,
                    audit_node_run_id=audit_node_run_id,
                )
            if not_covered_reason is not None:
                conn.execute(
                    "UPDATE deep_audit_plans SET updated_at = ?, not_covered = "
                    "json_insert(COALESCE(not_covered, '[]'), '$[#]', "
                    "json_object('node_identity', ?, 'reason', ?)) WHERE id = ?",
                    (_now_iso8601(), node_identity, not_covered_reason, deep_audit_id),
                )

    def list_deep_audit_costs(self, deep_audit_id: str) -> list[dict]:
        """Return the recorded session costs of a deep audit in recording order."""
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM deep_audit_costs WHERE deep_audit_id = ? ORDER BY created_at, rowid",
                (deep_audit_id,),
            ).fetchall()
        return [dict(row) for row in rows]

    @staticmethod
    def _insert_deep_verdict(
        conn: sqlite3.Connection,
        deep_audit_id: str,
        node_run_ids: Sequence[str],
        verdict: DeepVerdict,
        *,
        definition_hash: str | None,
        evidence: list[dict] | None,
        audit_node_run_id: str | None,
    ) -> None:
        """Insert one deep verdict over several executions of a node, and cache it.

        The verdict row's `node_run_id` and `audited_run_id` are those of the first
        execution; every execution is linked in `deep_verdict_executions`. The cache entry
        sits under the empty inputs digest, keyed by `definition_hash`, so a later plan finds
        the node judged; a verdict that judges nothing gets none.
        """
        if not node_run_ids:
            raise ValueError("a deep verdict needs at least one execution")
        first = conn.execute(
            "SELECT run_id FROM node_runs WHERE id = ?", (node_run_ids[0],)
        ).fetchone()
        if first is None:
            raise ValueError(f"unknown node run {node_run_ids[0]}")
        verdict_id = str(uuid6.uuid7())
        conn.execute(
            "INSERT INTO node_run_audit_verdicts (id, audited_run_id, node_run_id, scope, "
            "scope_version, verdict, severity, reason, origin, handbook_rule, proposal, "
            "evidence, inputs_digest, audit_node_run_id, deep_audit_id, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?, ?)",
            (
                verdict_id,
                first["run_id"],
                node_run_ids[0],
                verdict.scope,
                verdict.scope_version,
                verdict.verdict,
                verdict.severity,
                verdict.reason,
                verdict.origin,
                verdict.handbook_rule,
                verdict.proposal,
                json.dumps(evidence if evidence is not None else []),
                audit_node_run_id,
                deep_audit_id,
                _now_iso8601(),
            ),
        )
        conn.executemany(
            "INSERT INTO deep_verdict_executions (verdict_id, node_run_id, position) "
            "VALUES (?, ?, ?)",
            [(verdict_id, node_run_id, index) for index, node_run_id in enumerate(node_run_ids)],
        )
        if verdict.judges:
            conn.execute(
                "INSERT INTO node_audit_cache "
                "(definition_hash, inputs_digest, scope, scope_version, verdict_id, "
                "sample_count) VALUES (?, '', ?, ?, ?, ?) "
                "ON CONFLICT(definition_hash, inputs_digest, scope, scope_version) "
                "DO UPDATE SET verdict_id = excluded.verdict_id, "
                "sample_count = excluded.sample_count",
                (
                    definition_hash,
                    verdict.scope,
                    verdict.scope_version,
                    verdict_id,
                    len(node_run_ids),
                ),
            )

    def open_read_connection(self) -> sqlite3.Connection:
        """Open a row-factory connection for a reader that composes its own queries.

        The pipeline audit and the deep audit read many tables; the caller closes the
        connection.
        """
        return self._connect()

    def list_run_audit_states(self, run_ids: list[str]) -> dict[str, dict]:
        """`{run_id: {status, progress}}` for the runs among `run_ids` that have an audit."""
        with self._connect() as conn:
            return list_run_audit_states(conn, run_ids)

    # ------------------------------------------------------------------
    # Audit patches (REQ-PIPELINE-109)
    # ------------------------------------------------------------------

    def create_audit_patch_plan(
        self, project_id: str, deep_audit_id: str, plan: dict, cap_tokens: int | None
    ) -> dict:
        """Record a proposed audit-patch plan and return it.

        Raises:
            sqlite3.IntegrityError: the deep audit is unknown.
        """
        plan_id = str(uuid6.uuid7())
        now = _now_iso8601()
        with self._lock, self._connect() as conn:
            conn.execute(
                "INSERT INTO audit_patch_plans (id, project_id, deep_audit_id, status, plan, "
                "cap_tokens, created_at, updated_at) VALUES (?, ?, ?, 'proposed', ?, ?, ?, ?)",
                (plan_id, project_id, deep_audit_id, json.dumps(plan), cap_tokens, now, now),
            )
            row = conn.execute(
                "SELECT * FROM audit_patch_plans WHERE id = ?", (plan_id,)
            ).fetchone()
        return _audit_patch_plan_row_to_dict(row)

    def get_audit_patch_plan(self, plan_id: str) -> dict | None:
        """Return one audit-patch plan, or None when it is unknown."""
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM audit_patch_plans WHERE id = ?", (plan_id,)
            ).fetchone()
        return _audit_patch_plan_row_to_dict(row) if row is not None else None

    def update_audit_patch_plan(self, plan_id: str, **fields: object) -> dict | None:
        """Update the named fields of a plan and return it (None when it is unknown).

        Raises:
            ValueError: a field is not updatable.
            sqlite3.IntegrityError: `status` falls outside the vocabulary.
        """
        row = self._update_record(
            "audit_patch_plans",
            plan_id,
            fields,
            updatable=_AUDIT_PATCH_PLAN_UPDATABLE_FIELDS,
            json_fields=_AUDIT_PATCH_PLAN_JSON_FIELDS,
        )
        return _audit_patch_plan_row_to_dict(row) if row is not None else None

    def list_audit_patch_plans(
        self,
        *,
        project_id: str | None = None,
        deep_audit_id: str | None = None,
        status: str | None = None,
    ) -> list[dict]:
        """Return the plans matching every given filter, oldest first."""
        rows = self._list_records(
            "audit_patch_plans",
            {"project_id": project_id, "deep_audit_id": deep_audit_id, "status": status},
        )
        return [_audit_patch_plan_row_to_dict(row) for row in rows]

    def create_audit_patches(self, plan_id: str, patches: Sequence[NewAuditPatch]) -> list[dict]:
        """Record one row per finding of a plan, all or none, and return them in order.

        Raises:
            ValueError: the plan is unknown.
            sqlite3.IntegrityError: a verdict is unknown or a status falls outside the
                vocabulary.
        """
        now = _now_iso8601()
        rows = []
        with self._lock, self._connect() as conn:
            plan = conn.execute(
                "SELECT project_id, deep_audit_id FROM audit_patch_plans WHERE id = ?", (plan_id,)
            ).fetchone()
            if plan is None:
                raise ValueError(f"unknown audit-patch plan {plan_id}")
            for patch in patches:
                patch_id = str(uuid6.uuid7())
                conn.execute(
                    "INSERT INTO audit_patches (id, plan_id, project_id, deep_audit_id, "
                    "verdict_id, node_identity, scope, judged_definition_hash, status, reason, "
                    "created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        patch_id,
                        plan_id,
                        plan["project_id"],
                        plan["deep_audit_id"],
                        patch.verdict_id,
                        patch.node_identity,
                        patch.scope,
                        patch.judged_definition_hash,
                        patch.status,
                        patch.reason,
                        now,
                        now,
                    ),
                )
                rows.append(
                    conn.execute("SELECT * FROM audit_patches WHERE id = ?", (patch_id,)).fetchone()
                )
        return [_audit_patch_row_to_dict(row) for row in rows]

    def withdraw_audit_patch_approval(self, plan_id: str, verdict_ids: Sequence[str]) -> None:
        """Make an approved plan proposed again and delete the patches its approval created.

        `verdict_ids` are the planned findings; the rows of the findings that could not be patched
        were recorded with the plan and stay.
        """
        placeholders = ", ".join("?" for _ in verdict_ids)
        with self._lock, self._connect() as conn:
            conn.execute(
                f"DELETE FROM audit_patches WHERE plan_id = ? AND verdict_id IN ({placeholders})",
                (plan_id, *verdict_ids),
            )
            conn.execute(
                "UPDATE audit_patch_plans SET status = 'proposed', approved_cap_tokens = NULL, "
                "dropped = NULL, updated_at = ? WHERE id = ?",
                (_now_iso8601(), plan_id),
            )

    def get_audit_patch(self, patch_id: str) -> dict | None:
        """Return one audit patch, or None when it is unknown."""
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM audit_patches WHERE id = ?", (patch_id,)).fetchone()
        return _audit_patch_row_to_dict(row) if row is not None else None

    def update_audit_patch(self, patch_id: str, **fields: object) -> dict | None:
        """Update the named fields of a patch and return it (None when it is unknown).

        Raises:
            ValueError: a field is not updatable.
            sqlite3.IntegrityError: `status` falls outside the vocabulary, or the verdict
                already has another `proven` patch.
        """
        row = self._update_record(
            "audit_patches",
            patch_id,
            fields,
            updatable=_AUDIT_PATCH_UPDATABLE_FIELDS,
            json_fields=_AUDIT_PATCH_JSON_FIELDS,
        )
        return _audit_patch_row_to_dict(row) if row is not None else None

    def list_audit_patches(
        self,
        *,
        plan_id: str | None = None,
        deep_audit_id: str | None = None,
        verdict_id: str | None = None,
        status: str | None = None,
    ) -> list[dict]:
        """Return the patches matching every given filter, oldest first."""
        rows = self._list_records(
            "audit_patches",
            {
                "plan_id": plan_id,
                "deep_audit_id": deep_audit_id,
                "verdict_id": verdict_id,
                "status": status,
            },
        )
        return [_audit_patch_row_to_dict(row) for row in rows]

    def list_audit_patches_for_run(self, run_id: str) -> list[dict]:
        """Return the patches whose verdict rests on an execution of the run, oldest first."""
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM audit_patches WHERE verdict_id IN ("
                "SELECT e.verdict_id FROM deep_verdict_executions e "
                "JOIN node_runs n ON n.id = e.node_run_id WHERE n.run_id = ?) "
                "ORDER BY created_at, rowid",
                (run_id,),
            ).fetchall()
        return [_audit_patch_row_to_dict(row) for row in rows]

    def get_blocking_audit_patch(self, verdict_id: str) -> dict | None:
        """Return the patch that keeps a verdict from being patched again, or None.

        A proven patch blocks for good, a patch in progress until it is settled. An
        `unproven` or `not_patched` one blocks nothing.
        """
        blocking_statuses = ("proven", *AUDIT_PATCH_IN_PROGRESS_STATUSES)
        placeholders = ", ".join("?" for _ in blocking_statuses)
        with self._connect() as conn:
            row = conn.execute(
                f"SELECT * FROM audit_patches WHERE verdict_id = ? AND status IN ({placeholders}) "
                "ORDER BY created_at, rowid LIMIT 1",
                (verdict_id, *blocking_statuses),
            ).fetchone()
        return _audit_patch_row_to_dict(row) if row is not None else None

    # ------------------------------------------------------------------
    # Repair integrations (REQ-PIPELINE-123)
    # ------------------------------------------------------------------

    def claim_repair_integration(
        self,
        *,
        finding_path: str,
        source_run_id: str,
        source_node_run_id: str,
        integration_pipeline: str,
    ) -> bool:
        """Claim a finding for integration; True only when this call created the row.

        The row starts `starting`. A second claim of the same finding path inserts nothing and
        returns False, which is what makes the integration run at-most-once per finding.
        """
        now = _now_iso8601()
        with self._lock, self._connect() as conn:
            cursor = conn.execute(
                "INSERT OR IGNORE INTO repair_integrations "
                "(id, finding_path, source_run_id, source_node_run_id, integration_pipeline, "
                "status, created_at, updated_at) VALUES (?, ?, ?, ?, ?, 'starting', ?, ?)",
                (
                    str(uuid6.uuid7()),
                    finding_path,
                    source_run_id,
                    source_node_run_id,
                    integration_pipeline,
                    now,
                    now,
                ),
            )
            return cursor.rowcount == 1

    def release_repair_integration(self, finding_path: str) -> None:
        """Take back a claim that started nothing, so that the finding can be claimed again."""
        with self._lock, self._connect() as conn:
            conn.execute(
                "DELETE FROM repair_integrations WHERE finding_path = ? AND status = 'starting'",
                (finding_path,),
            )

    def mark_repair_integration(
        self,
        finding_path: str,
        status: str,
        reason: str | None = None,
        integration_run_id: str | None = None,
    ) -> None:
        """Record the outcome of a claimed finding: `started` or `not_started` (with its reason)."""
        with self._lock, self._connect() as conn:
            conn.execute(
                "UPDATE repair_integrations SET status = ?, reason = ?, integration_run_id = ?, "
                "updated_at = ? WHERE finding_path = ?",
                (status, reason, integration_run_id, _now_iso8601(), finding_path),
            )

    def get_repair_integration(self, finding_path: str) -> dict | None:
        """The row for one finding path in its wire shape plus its ids, or None."""
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM repair_integrations WHERE finding_path = ?", (finding_path,)
            ).fetchone()
        if row is None:
            return None
        return {
            **_repair_integration_public(row),
            "source_run_id": row["source_run_id"],
            "source_node_run_id": row["source_node_run_id"],
        }

    def list_repair_integrations_for_run(self, run_id: str) -> dict[str, dict]:
        """`{node_run_id: integration}` for the run's node runs that carry a row."""
        with self._connect() as conn:
            return _repair_integrations_for_run(conn, run_id)

    def list_unfinished_repair_integrations(self) -> list[dict]:
        """Rows still `starting` (a crash between the claim and the activation), oldest first."""
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM repair_integrations WHERE status = 'starting' "
                "ORDER BY created_at, rowid"
            ).fetchall()
        return [
            {
                **_repair_integration_public(row),
                "source_run_id": row["source_run_id"],
                "source_node_run_id": row["source_node_run_id"],
            }
            for row in rows
        ]

    def find_integration_run_for_finding(self, finding_path: str) -> str | None:
        """The run a previous attempt already activated for ``finding_path``, or None.

        Matches on the trigger source and the exact inputs JSON the service stores, so a crash
        between the activation and the `started` mark is adopted rather than repeated.
        """
        with self._connect() as conn:
            row = conn.execute(
                "SELECT id FROM runs WHERE trigger_source = ? AND trigger_metadata = ? "
                "ORDER BY start_timestamp, rowid LIMIT 1",
                (
                    WATCHDOG_INTEGRATION_TRIGGER_SOURCE,
                    json.dumps({"finding_path": finding_path}),
                ),
            ).fetchone()
        return row["id"] if row is not None else None

    def list_run_ids_with_repair_findings(self) -> list[str]:
        """Terminal runs holding a completed node run whose output records a repair finding.

        Used at server start to re-offer runs whose terminal notification was lost; the
        claim keeps a finding that already has a row from being started again. A large
        output lives in a blob reference, so the marker is matched on the stored column text
        only when it is inline; bounded by the most recent runs.
        """
        placeholders = ",".join("?" for _ in _TERMINAL_RUN_STATUSES)
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT DISTINCT r.id FROM runs r JOIN node_runs nr ON nr.run_id = r.id "
                f"WHERE r.status IN ({placeholders}) AND nr.status = 'completed' "
                "AND nr.output_detail LIKE '%\"repair_finding\"%' "
                "AND NOT EXISTS (SELECT 1 FROM repair_integrations ri "
                "WHERE ri.source_run_id = r.id) "
                "AND NOT EXISTS (SELECT 1 FROM runs c WHERE c.parent_run_id = r.id) "
                "ORDER BY r.start_timestamp DESC, r.rowid DESC LIMIT 200",
                _TERMINAL_RUN_STATUSES,
            ).fetchall()
        return [row["id"] for row in rows]

    def transition_run(
        self,
        run_id: str,
        status: str,
        end_timestamp: str | None = None,
        failure_reason: str | None = None,
        failure_kind: str | None = None,
    ) -> bool:
        """Transition a run to a new status, optionally stamping end_timestamp.

        Terminal transitions (`completed`, `failed`, `cancelled`, `incomplete`)
        auto-set `end_timestamp` to now when the caller does not supply one. The
        `failure_reason` argument is only persisted for terminal `failed` or
        `incomplete` transitions; it lets the recovery sweep distinguish a real
        failure from a server-restart-induced one (AC-008).

        REQ-PIPELINE-056: `failure_kind` records the machine-readable
        classification alongside the message. The value space mirrors
        `pipeline/artalized_pipeline/identity.py:RunFailureKind`, duplicated as
        plain strings here because `pipeline` and `server` are separate
        deployable packages and neither imports the other.

        REQ-PIPELINE-112: a `completed` request settles as `incomplete` when the
        engine recorded a failing delivery verdict on the run row
        (`failure_kind = verdict_failed`). The runner that observes a clean
        engine exit therefore needs no knowledge of the verdict; the decision
        is made here, where every completion passes. The same rule lives in
        `IdentityStore.transition_run` under the two-writer convention.

        Both failure arguments are rejected on a `completed` or `cancelled`
        target, matching the guard in `IdentityStore.transition_run`. The two
        classes write the same `runs` table under the two-writer convention, so
        an invariant enforced by only one of them would hold or not depending on
        which process happened to perform the write.

        First-terminal-write-wins (bug-003): once a run reaches a terminal
        status (`completed`, `failed`, `cancelled`, `incomplete`) it is immutable.
        The UPDATE is guarded with `WHERE status NOT IN (terminal set)` so a later
        write from a different thread cannot clobber the settled outcome. This
        makes the runner worker's subprocess-death `failed` write a no-op when the
        cancel handler already recorded `cancelled` (and vice versa) — the SQLite
        row is the single source of truth, and whichever terminal write commits
        first wins regardless of cross-thread ordering. Non-terminal transitions
        (`pending` -> `running`) are unaffected because they target rows that are
        by definition not yet terminal.

        Returns True when a row was updated.
        """
        if status not in ("failed", "incomplete") and (
            failure_reason is not None or failure_kind is not None
        ):
            raise ValueError(
                f"failure_reason/failure_kind may only be set when transitioning "
                f"to failed or incomplete (got status={status})"
            )
        with self._lock, self._connect() as conn:
            effective_status = status
            if status == "completed":
                recorded = conn.execute(
                    "SELECT failure_kind FROM runs WHERE id = ?", (run_id,)
                ).fetchone()
                if recorded is not None and recorded["failure_kind"] in (
                    _VERDICT_FAILED_KIND,
                    _HALTED_KIND,
                ):
                    effective_status = "incomplete"
            terminal = effective_status in _TERMINAL_RUN_STATUSES
            effective_end = end_timestamp
            if terminal and effective_end is None:
                effective_end = _now_iso8601()
            cursor = conn.execute(
                "UPDATE runs SET status = ?, "
                "end_timestamp = COALESCE(?, end_timestamp), "
                "failure_reason = COALESCE(?, failure_reason), "
                "failure_kind = COALESCE(?, failure_kind) "
                "WHERE id = ? "
                f"AND status NOT IN ({','.join('?' for _ in _TERMINAL_RUN_STATUSES)})",
                (
                    effective_status,
                    effective_end,
                    failure_reason,
                    failure_kind,
                    run_id,
                    *_TERMINAL_RUN_STATUSES,
                ),
            )
        if terminal and cursor.rowcount > 0:
            self.prune_history_to_cap()
        return cursor.rowcount > 0

    def list_node_history(
        self,
        project_id: str,
        identity: str,
        filters: dict | None = None,
        cursor: str | None = None,
        limit: int | None = None,
    ) -> dict:
        """Page through one node identity's executions (REQ-SERVER-039 AC-002)."""
        with self._connect() as conn:
            return list_node_executions(conn, project_id, identity, filters, cursor, limit)

    def get_node_history_execution(self, project_id: str, node_run_id: str) -> dict | None:
        """One execution's detail (REQ-SERVER-039 AC-003); None when not in the project."""
        with self._connect() as conn:
            return get_node_execution(conn, self._db_path, project_id, node_run_id)

    def node_analytics(self, project_id: str, identity: str, filters: dict | None = None) -> dict:
        """Aggregates and time series over a node's filtered executions (REQ-UI-112 AC-001/002)."""
        with self._connect() as conn:
            return compute_node_analytics(conn, project_id, identity, filters)

    def compare_node_definitions(
        self,
        project_id: str,
        identity: str,
        hash_a: str,
        hash_b: str,
        filters: dict | None = None,
        min_sample: int | None = None,
    ) -> dict:
        """Side-by-side comparison of two definition hashes (REQ-UI-112 AC-003)."""
        effective_min_sample = (
            load_history_settings_or_defaults().analytics_min_sample
            if min_sample is None
            else min_sample
        )
        with self._connect() as conn:
            comparison = compare_definitions(
                conn, project_id, identity, hash_a, hash_b, filters, effective_min_sample
            )
            comparison["replay_comparisons"] = comparisons_for_pair(
                conn, project_id, identity, hash_a, hash_b
            )
        return comparison

    def pipeline_rollup(
        self,
        project_id: str,
        pipeline_id: str,
        started_after: object = None,
        started_before: object = None,
        sort_by: str | None = None,
    ) -> dict:
        """Per-pipeline node ranking across every sub-run depth (REQ-UI-112 AC-004)."""
        with self._connect() as conn:
            return compute_pipeline_rollup(
                conn, project_id, pipeline_id, started_after, started_before, sort_by
            )

    def pipeline_audit(
        self,
        project_id: str,
        pipeline_id: str,
        last_runs: object = None,
        started_after: object = None,
        started_before: object = None,
    ) -> dict:
        """Audit of a pipeline over its selected terminal runs (REQ-PIPELINE-151)."""
        with self._connect() as conn:
            return build_pipeline_audit(
                conn, project_id, pipeline_id, last_runs, started_after, started_before
            )

    def node_history_storage(self) -> dict:
        """Effective cap and current size of the history store (REQ-SERVER-039 AC-006)."""
        return storage_report(self._db_path).to_dict()

    def prune_history_to_cap(self) -> None:
        """Enforce the node-history size cap (REQ-SERVER-039); never fails a transition."""
        try:
            prune_to_cap(self._db_path)
        except Exception:  # retention is best-effort and must not break run bookkeeping
            logging.getLogger(__name__).exception("node-history pruning failed")
        self.prune_generated_packs()

    def prune_generated_packs(self) -> None:
        """Collect unused generated pack keys in every registered project's config root.

        Runs beside the size-cap prune. It reads no run table: a key is collected only
        when no marker in the shared store holds it and it went unused for the
        `generated_pack_unused_days` window, so this database never releases a key a
        run recorded in another worktree's database still uses. Best-effort, never raises.
        """
        try:
            window = load_history_settings_or_defaults().generated_pack_unused_days
            with self._connect() as conn:
                rows = conn.execute("SELECT DISTINCT config_root FROM projects").fetchall()
            for config_root in sorted({row["config_root"] for row in rows if row["config_root"]}):
                store_root = Path(config_root).joinpath(*GENERATED_PACK_NAMESPACE_SEGMENTS)
                collect_unused_generated_packs(store_root, window)
        except Exception:  # retention is best-effort and must not break run bookkeeping
            logging.getLogger(__name__).exception("generated-pack collection failed")

    def run_exists(self, run_id: str) -> bool:
        """Return whether a run row exists for ``run_id``."""
        with self._connect() as conn:
            row = conn.execute("SELECT 1 FROM runs WHERE id = ?", (run_id,)).fetchone()
        return row is not None

    # ------------------------------------------------------------------
    # Node replay (REQ-PIPELINE-108)
    # ------------------------------------------------------------------

    def activate_for_replay(
        self,
        *,
        pipeline_id: str,
        replay_of_node_run_id: str,
    ) -> str:
        """Create and start the run a node replay executes under; return its run id.

        The run is created through the same `create_run` path a trigger uses,
        on the dedicated replay lane (no concurrency cap applies, so a replay
        never cancels or queues behind a production run), already `running`.

        Raises:
            UpgradeInProgressError: the server is being upgraded.
        """
        branch = self.get_or_create_branch(
            pipeline_id, REPLAY_BRANCH_NAME, _REPLAY_MAX_CONCURRENT_RUNS, "queue"
        )
        snapshot = self.latest_snapshot_for_pipeline(pipeline_id)
        with self._start_gate.starting():
            run = self.create_run(
                pipeline_id=pipeline_id,
                branch_id=branch["id"],
                trigger_source=REPLAY_TRIGGER_SOURCE,
                dag_snapshot_id=snapshot["id"] if snapshot is not None else "",
                replay_of_node_run_id=replay_of_node_run_id,
                binding_profile=self._profile_of_replayed_run(replay_of_node_run_id),
            )
            self.transition_run(run["id"], "running")
        return run["id"]

    def _profile_of_replayed_run(self, replay_of_node_run_id: str) -> str:
        """The profile of the run that recorded *replay_of_node_run_id*, never null.

        REQ-BUG-030 AC-003: a replay row stores the profile of the run it replays. A source run
        that predates the change (D-8) stores none, so it resolves like a fresh launch, by the
        same rule a continuation applies (D-5).
        """
        with self._connect() as conn:
            row = conn.execute(
                "SELECT r.binding_profile, r.pipeline_id FROM node_runs n "
                "JOIN runs r ON r.id = n.run_id WHERE n.id = ?",
                (replay_of_node_run_id,),
            ).fetchone()
            if row is None:
                return DEFAULT_BINDING_PROFILE
            return self._continuation_profile(conn, row)

    def prepare_node_replay(
        self, project_id: str, node_run_id: str, samples: object, patch: object
    ) -> PreparedReplay:
        """Validate a replay request and run its preflight; creates no run, row or file.

        Raises:
            ReplayLaunchError: see `replay.prepare_replay`.
        """
        with self._connect() as conn:
            return prepare_replay(
                conn,
                self._db_path,
                project_id,
                node_run_id,
                samples,
                patch,
                load_history_settings_or_defaults(),
            )

    def start_node_replay(self, prepared: PreparedReplay) -> tuple[dict, list[str]]:
        """Create the replay run and its pending comparison; return the reply and the worker argv."""
        run_id = self.activate_for_replay(
            pipeline_id=prepared.pipeline_id, replay_of_node_run_id=prepared.source_node_run_id
        )
        with self._connect() as conn:
            comparison_id, patch_blob = record_pending_comparison(
                conn, self._db_path, prepared, run_id
            )
        self.link_replay_comparison(run_id, comparison_id)
        reply = {
            "replay_run_id": run_id,
            "comparison_id": comparison_id,
            "samples_per_side": prepared.samples_per_side,
            "dispatch_class": prepared.dispatch_class,
            "definition_hash_a": prepared.definition_hash_a,
            "definition_hash_b": prepared.definition_hash_b,
        }
        return reply, replay_worker_command(prepared, self._db_path, run_id, patch_blob)

    def link_replay_comparison(self, run_id: str, comparison_id: str) -> None:
        """Point a replay run at the comparison it produces."""
        with self._lock, self._connect() as conn:
            conn.execute(
                "UPDATE runs SET replay_comparison_id = ? WHERE id = ?", (comparison_id, run_id)
            )

    def get_replay_comparison(self, project_id: str, comparison_id: str) -> dict | None:
        """One stored replay comparison with its samples; None when absent or outside the project."""
        with self._connect() as conn:
            comparison = get_comparison(conn, comparison_id, blob_root_for(self._db_path))
        if comparison is not None and comparison["project_id"] != project_id:
            comparison = None
        return comparison

    def list_replay_comparisons(
        self,
        project_id: str,
        identity: str,
        hash_a: str | None = None,
        hash_b: str | None = None,
    ) -> list[dict]:
        """A node identity's replay comparisons, newest first, optionally for one hash pair."""
        with self._connect() as conn:
            return list_comparisons(conn, project_id, identity, hash_a, hash_b)

    def list_call_node_usage(self, run_id: str) -> list[dict]:
        """Return, per call node run, the usage of every node run it called (REQ-PIPELINE-126 AC-006).

        The same query the engine's identity store answers: a `pipeline` node runs
        its callee under this run, so the ledger holds the callee's rows under the
        callee's own node ids, and this attributes them to the call node.
        """
        with self._connect() as conn:
            return query_call_node_usage(conn, run_id)

    def get_run_raw(self, run_id: str) -> dict | None:
        """Return a runs row by id without project-scoping (writer-side lookup)."""
        with self._connect() as conn:
            row = conn.execute(
                f"SELECT r.*, b.branch_name AS branch_name, {_REPLAY_SOURCE_COLUMNS} FROM runs r "
                f"LEFT JOIN branches b ON r.branch_id = b.id {_REPLAY_SOURCE_JOIN} "
                "WHERE r.id = ?",
                (run_id,),
            ).fetchone()
        return _run_row_to_dict(row) if row is not None else None

    def record_run_termination_cause(self, run_id: str, cause: str) -> None:
        """Record why the server is about to end the run's engine worker (REQ-BUG-034).

        Written before the SIGTERM: the engine worker is signalled the same way for a
        cancel (the run row is already `cancelled`) and for a run timeout, so it reads
        the cause it records on the usage of its running agent calls from this column.
        Only the causes the server itself knows are accepted, as on the engine's store.
        """
        if cause not in _SERVER_REQUESTED_TERMINATION_CAUSES:
            raise ValueError(
                f"termination cause must be one of {sorted(_SERVER_REQUESTED_TERMINATION_CAUSES)}, "
                f"got {cause!r}"
            )
        with self._connect() as conn:
            conn.execute("UPDATE runs SET termination_cause = ? WHERE id = ?", (cause, run_id))

    @property
    def db_path(self) -> Path:
        """The SQLite file this store writes, shared with the engine's own stores."""
        return self._db_path

    # ------------------------------------------------------------------
    # Continuation of a failed, cancelled or incomplete run (REQ-PIPELINE-134, REQ-PIPELINE-136)
    # ------------------------------------------------------------------

    @staticmethod
    def _chain_child(conn: sqlite3.Connection, run: sqlite3.Row) -> sqlite3.Row | None:
        """Return the newest row that continues or retries *run*, or `None`.

        The chain is the one `run_chain` defines: a run a watch or an edge started
        also names its parent but is never part of it.
        """
        children = conn.execute(
            "SELECT * FROM runs WHERE parent_run_id = ? ORDER BY run_number DESC", (run["id"],)
        ).fetchall()
        return next((child for child in children if continues_chain(run, child)), None)

    def _latest_in_chain(self, conn: sqlite3.Connection, run: sqlite3.Row) -> sqlite3.Row:
        latest, seen = run, {run["id"]}
        child = self._chain_child(conn, latest)
        while child is not None and child["id"] not in seen:
            latest = child
            seen.add(child["id"])
            child = self._chain_child(conn, latest)
        return latest

    def _continuation_outcome(self, conn: sqlite3.Connection, source_run_id: str) -> dict:
        """Decide what a request to continue *source_run_id* may do, from the rows alone.

        `outcome` is `not_found`, `live` (a continuation is already pending,
        running or paused: its row is `continuation`), `superseded` (the chain
        went on and ended: `latest_run_id`), `invalid_status` (`status`),
        `deep_audit_run` (the auditor run of the deep audit `deep_audit_id`, whose plan
        closed with it), `audit_patch_run` (the author run or a judging run of the audit-patch
        plan `plan_id`, which has settled its patches) or `continuable`.
        """
        source = conn.execute("SELECT * FROM runs WHERE id = ?", (source_run_id,)).fetchone()
        if source is None:
            return {"outcome": "not_found"}
        child = self._chain_child(conn, source)
        outcome: dict
        if child is not None and child["status"] in _NON_TERMINAL_RUN_STATUSES:
            outcome = {"outcome": "live", "continuation": child["id"], "source": source}
        elif child is not None:
            latest = self._latest_in_chain(conn, source)
            outcome = {"outcome": "superseded", "latest_run_id": latest["id"], "source": source}
        elif source["status"] not in CONTINUABLE_RUN_STATUSES:
            outcome = {"outcome": "invalid_status", "status": source["status"], "source": source}
        else:
            deep_audit = conn.execute(
                "SELECT id FROM deep_audit_plans WHERE audit_run_id = ?", (source_run_id,)
            ).fetchone()
            outcome = {"outcome": "continuable", "source": source}
            if deep_audit is not None:
                outcome = {
                    "outcome": "deep_audit_run",
                    "deep_audit_id": deep_audit["id"],
                    "source": source,
                }
            else:
                patch_plan_id = _audit_patch_plan_of_run(conn, source_run_id)
                if patch_plan_id is not None:
                    outcome = {
                        "outcome": "audit_patch_run",
                        "plan_id": patch_plan_id,
                        "source": source,
                    }
        return outcome

    def continuation_state(self, source_run_id: str) -> dict:
        """Read-only form of the decision `create_continuation` takes inside its transaction."""
        with self._connect() as conn:
            outcome = self._continuation_outcome(conn, source_run_id)
        outcome.pop("source", None)
        return outcome

    def get_workspace_state(self, run_id: str) -> dict | None:
        """Return the decoded workspace record taken when *run_id* ended, or `None`."""
        with self._connect() as conn:
            row = conn.execute(
                "SELECT workspace_state FROM runs WHERE id = ?", (run_id,)
            ).fetchone()
        raw = row["workspace_state"] if row is not None else None
        return json.loads(raw) if raw else None

    def create_continuation(
        self,
        source_run_id: str,
        *,
        rerun: list[str],
        workspace_acceptance: str | None,
        dag_snapshot_id: str | None = None,
        entry_plan_record: dict | None = None,
    ) -> dict:
        """Create the continuation row of *source_run_id* in one transaction.

        *entry_plan_record*, when given, is the derived entry plan the row starts from
        (REQ-PIPELINE-136); it is written in the same transaction as the row.

        The status check, the chain check, the concurrency cap and the insert
        share one `BEGIN IMMEDIATE` transaction, so two concurrent requests
        create one row: the second finds the first's row `running` and answers
        with it (`outcome: live`). The row inherits the source run's inputs,
        invocation context, binding profile, non-interactive flag, run options
        and the workspace origin of the chain's first run; the source row and
        its node runs are never written. It is created `running`, as a trigger's
        row is, on the source run's branch under the branch's cap policy.

        Returns the `_continuation_outcome` dict with `outcome: created` and the
        new `continuation` run id, `live` with the existing one, or the refusal:
        `concurrency_cap_reached`, `concurrency_key_held` (with `concurrency_key`
        and `holding_run_id`; the source run was keyed), `superseded`,
        `invalid_status`, `deep_audit_run`, `audit_patch_run`, `not_found`.

        Raises:
            UpgradeInProgressError: the server is being upgraded.
        """
        with self._start_gate.starting(), self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                outcome = self._continuation_outcome(conn, source_run_id)
                if outcome["outcome"] == "continuable":
                    outcome = self._insert_continuation(
                        conn, outcome["source"], rerun, workspace_acceptance, dag_snapshot_id
                    )
                    if outcome["outcome"] == "created" and entry_plan_record is not None:
                        conn.execute(
                            "UPDATE runs SET entry_plan = ?, entry_plan_executable = ?, "
                            "started_from_entry_plan = 1 WHERE id = ?",
                            (
                                encode_entry_plan_record(entry_plan_record),
                                encode_executable_entry_plan(entry_plan_record),
                                outcome["continuation"],
                            ),
                        )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()
        outcome.pop("source", None)
        if outcome.pop("cancelled_run_id", None) is not None:
            self.prune_history_to_cap()
        return outcome

    def _insert_continuation(
        self,
        conn: sqlite3.Connection,
        source: sqlite3.Row,
        rerun: list[str],
        workspace_acceptance: str | None,
        dag_snapshot_id: str | None,
    ) -> dict:
        branch = conn.execute(
            "SELECT max_concurrent_runs, on_cap_reached FROM branches WHERE id = ?",
            (source["branch_id"],),
        ).fetchone()
        cancelled_run_id: str | None = None
        key = source["concurrency_key"]
        if branch is not None:
            admitted, cancelled_run_id = self._apply_cap_policy(
                conn,
                source["branch_id"],
                branch["max_concurrent_runs"],
                branch["on_cap_reached"],
                key,
            )
            if not admitted and key is not None:
                return {
                    "outcome": CONCURRENCY_KEY_HELD_CODE,
                    "concurrency_key": key,
                    "holding_run_id": self._active_run_ids(conn, source["branch_id"], key)[0],
                    "source": source,
                }
            if not admitted:
                return {"outcome": "concurrency_cap_reached", "source": source}
        profile = self._continuation_profile(conn, source)
        run_id, _number, _started = self._insert_run_row(
            conn,
            "running",
            pipeline_id=source["pipeline_id"],
            branch_id=source["branch_id"],
            trigger_source=source["trigger_source"],
            dag_snapshot_id=dag_snapshot_id or source["dag_snapshot_id"],
            parent_run_id=source["id"],
            trigger_metadata=source["trigger_metadata"],
            invocation_context=source["invocation_context"],
            binding_profile=profile,
            max_retries=source["max_retries"],
            timeout_seconds=source["timeout_seconds"],
            spend_cap_tokens=source["spend_cap_tokens"],
            non_interactive=bool(source["non_interactive"]),
            is_continuation=True,
            continuation_rerun=rerun,
            workspace_acceptance=workspace_acceptance,
            origin_url=source["origin_url"],
            concurrency_key=key,
        )
        return {
            "outcome": "created",
            "continuation": run_id,
            "binding_profile": profile,
            "source": source,
            "cancelled_run_id": cancelled_run_id,
        }

    @staticmethod
    def _continuation_profile(conn: sqlite3.Connection, source: sqlite3.Row) -> str:
        """The profile a continuation runs on: its source run's, else a fresh launch's.

        A source row created before REQ-BUG-030 stores none; it resolves like a fresh launch
        (the pipeline's declared profile, else `default`) and the continuation stores the result.
        """
        if source["binding_profile"]:
            return source["binding_profile"]
        pipeline = conn.execute(
            "SELECT workspace_path, pipeline_config FROM pipelines WHERE id = ?",
            (source["pipeline_id"],),
        ).fetchone()
        if pipeline is None:
            return DEFAULT_BINDING_PROFILE
        return resolve_binding_profile(
            None, pipeline_yaml_path(pipeline["workspace_path"], pipeline["pipeline_config"])
        )

    @staticmethod
    def _active_run_ids(
        conn: sqlite3.Connection,
        branch_id: str,
        concurrency_key: str | None,
        *,
        include_ready_waiting: bool = True,
    ) -> list[str]:
        """The running or paused runs the cap counts, oldest first.

        Every run of the branch, or only those of *concurrency_key* (REQ-PIPELINE-140).
        A `waiting` run whose batch jobs have all ended holds its slot too
        (REQ-PIPELINE-131 D-10), so a new trigger cannot take it; only a caller choosing
        a run to cancel or measuring the room a resume needs leaves it out.
        """
        scope = "branch_id = ? AND (status IN ('running', 'paused')"
        if include_ready_waiting:
            scope += (
                f" OR (status = 'waiting' AND {_READY_WAITING_JOBS.replace('r.id', 'runs.id')})"
            )
        scope += ")"
        parameters: tuple[str, ...] = (branch_id,)
        if concurrency_key is not None:
            scope += " AND concurrency_key = ?"
            parameters += (concurrency_key,)
        rows = conn.execute(
            f"SELECT id FROM runs WHERE {scope} ORDER BY start_timestamp ASC", parameters
        ).fetchall()
        return [row["id"] for row in rows]

    @classmethod
    def _apply_cap_policy(
        cls,
        conn: sqlite3.Connection,
        branch_id: str,
        max_concurrent_runs: int,
        on_cap_reached: str,
        concurrency_key: str | None = None,
    ) -> tuple[bool, str | None]:
        """Decide whether a new run may start on a branch, and make room when the policy says so.

        The one cap policy of a trigger and of a continuation, run on the caller's
        connection inside the transaction that inserts the run. `drop` refuses a
        run once *max_concurrent_runs* runs are active; `cancel_oldest` cancels the
        oldest active run with the same first-terminal-write-wins guard
        `transition_run` applies; `queue` admits. A keyed run counts, and cancels,
        only runs of its own *concurrency_key*.
        Returns whether the run is admitted and the id of the run cancelled, if any;
        the caller prunes the node history for a cancelled run, as a terminal
        transition does.
        """
        active = cls._active_run_ids(conn, branch_id, concurrency_key)
        admitted = True
        cancelled_run_id: str | None = None
        if len(active) >= max_concurrent_runs:
            if on_cap_reached == "drop":
                admitted = False
            elif on_cap_reached == "cancel_oldest":
                # A waiting run whose job has ended holds a slot but is never the victim:
                # it is paid work that resumes first in line (REQ-PIPELINE-131 D-10).
                victims = cls._active_run_ids(
                    conn, branch_id, concurrency_key, include_ready_waiting=False
                )
                if victims:
                    cursor = conn.execute(
                        "UPDATE runs SET status = 'cancelled', "
                        "end_timestamp = COALESCE(end_timestamp, ?) WHERE id = ? "
                        f"AND status NOT IN ({','.join('?' for _ in _TERMINAL_RUN_STATUSES)})",
                        (_now_iso8601(), victims[0], *_TERMINAL_RUN_STATUSES),
                    )
                    cancelled_run_id = victims[0] if cursor.rowcount > 0 else None
        return admitted, cancelled_run_id

    # ------------------------------------------------------------------
    # Trigger-path activation (REQ-SERVER-016 AC-001 / AC-004 / AC-007)
    # ------------------------------------------------------------------

    def activate_for_trigger(
        self,
        *,
        pipeline_id: str,
        workspace_path: str,
        pipeline_config: str,
        trigger_source: str,
        inputs: dict | None = None,
        invocation_context: str | None = None,
        binding_profile: str | None = None,
        max_retries: int | None = None,
        timeout_seconds: int | None = None,
        non_interactive: bool = False,
        spend_cap_tokens: int | None = None,
    ) -> str | None:
        """Materialise a runs row for a triggered execution.

        Parses the pipeline's start-node config from the YAML, then:

        - resolves the start node's `concurrency_key`, when it declares one
        - gets or creates the matching branch
        - in one transaction, applies the cap policy (drop / queue / cancel_oldest)
          and creates the runs row, already `running` so the run-state poll loop
          broadcasts the new run immediately to subscribers

        ``inputs`` are serialised as JSON into ``trigger_metadata`` so the
        pipeline engine can read them when it starts the run (AC-003).

        ``binding_profile`` (REQ-UI-064 AC-004) is the caller's explicit
        profile -- already parsed and validated by the caller so it is
        available at row-creation time. REQ-BUG-030: without one, the row
        stores the top-level pipeline's declared profile, else `default`, so
        the profile of every run created here is known and never null. A caller
        that already resolved the profile (the API trigger handler, which needs it
        for the launch notice) passes it explicitly; the resolution here is then
        an idempotent safety net, so this store stays the one owner of the rule
        (D-1) for every other trigger source.

        ``max_retries`` and ``timeout_seconds`` (REQ-CLI-028 AC-002) are the
        caller-chosen run-level controls, likewise validated by the caller.

        ``non_interactive`` (REQ-PIPELINE-126 AC-003) records that the run has
        no human, persisted on the run row for the same reason: a gate that
        declares a non-interactive outcome takes it instead of asking.

        ``spend_cap_tokens`` (REQ-PIPELINE-152) is the run-level cap on measured tokens
        the engine enforces before each agent session; ``None`` means no cap. A retry or a
        continuation of the run keeps it, and the engine counts the whole chain against it.

        Returns the new `run_id` on success; `None` when the `drop` policy
        rejected an unkeyed activation. Queue policy still returns a run_id.

        Raises:
            ConcurrencyKeyHeld: `drop` rejected a keyed activation.
            ConcurrencyKeyEmpty: an input the key reads is empty.
            UpgradeInProgressError: the server is being upgraded.
        """
        yaml_path = pipeline_yaml_path(workspace_path, pipeline_config)
        start_cfg = parse_start_node(yaml_path)
        concurrency_key = None
        if start_cfg is None:
            branch_name, max_runs, on_cap = "main", 1, "queue"
        else:
            branch_name = start_cfg["run_lane"]
            max_runs = start_cfg["max_concurrent_runs"]
            on_cap = start_cfg["on_cap_reached"]
            if start_cfg["concurrency_key"] is not None:
                concurrency_key = resolve_concurrency_key(
                    start_cfg["concurrency_key"], inputs or {}, start_cfg["input_defaults"]
                )

        branch = self.get_or_create_branch(pipeline_id, branch_name, max_runs, on_cap)
        snapshot = self.latest_snapshot_for_pipeline(pipeline_id)
        fields = dict(
            pipeline_id=pipeline_id,
            branch_id=branch["id"],
            trigger_source=trigger_source,
            dag_snapshot_id=snapshot["id"] if snapshot is not None else "",
            trigger_metadata=json.dumps(inputs) if inputs else None,
            invocation_context=invocation_context,
            binding_profile=resolve_binding_profile(binding_profile, yaml_path),
            max_retries=max_retries,
            timeout_seconds=timeout_seconds,
            non_interactive=non_interactive,
            concurrency_key=concurrency_key,
            spend_cap_tokens=spend_cap_tokens,
        )

        run_id: str | None = None
        with self._start_gate.starting(), self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                admitted, cancelled_run_id = self._apply_cap_policy(
                    conn, branch["id"], max_runs, on_cap, concurrency_key
                )
                if admitted:
                    run_id, _number, _started = self._insert_run_row(conn, "running", **fields)
                elif concurrency_key is not None:
                    holders = self._active_run_ids(conn, branch["id"], concurrency_key)
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()
        if cancelled_run_id is not None:
            self.prune_history_to_cap()
        if not admitted and concurrency_key is not None:
            raise ConcurrencyKeyHeld(concurrency_key, holders[0])
        return run_id

    # ------------------------------------------------------------------
    # Startup recovery (REQ-SERVER-016 AC-008)
    # ------------------------------------------------------------------

    def recover_orphaned_runs(self, *, reason: str = RECOVERY_FAILURE_REASON) -> dict[str, int]:
        """Transition any non-terminal run / node_run rows to `failed`.

        Called once at server startup to clean up rows left in a non-terminal
        state by a previous server lifetime (e.g. a process crash mid-run).
        The transition is recorded with `failure_reason=reason` so it is
        distinguishable from real execution failures. `end_timestamp` is
        stamped to the recovery time on every affected row.

        A run that still has a live `paused_nodes` row (REQ-PIPELINE-073
        bug-001) is excluded from the sweep entirely: `debug.pause_node`
        leaves the node's own `node_runs.status='paused'` (already outside
        `_NON_TERMINAL_NODE_RUN_STATUSES`, so untouched here) but never
        updates the enclosing `runs.status`, which stays `'running'`. Without
        this exclusion, every server restart would flip that run to `failed`
        while the paused node -- and its `paused_nodes` record -- remain
        resumable via `debug.patch_and_resume`, producing a persisted,
        self-contradictory run (`failed`) with a `running` child node. Both
        rows are left exactly as they were pre-restart so `inspect_paused_node`
        / `patch_and_resume` keep working across a restart per AC-004.

        A run whose `runs.status='paused'` (REQ-SERVER-037 `runs.pause`) is
        excluded from the run sweep the same way, and its node runs are
        excluded from the node sweep too (`AND run_id NOT IN (SELECT id FROM
        runs WHERE status='paused')`), so every row of a paused run --
        the run itself, and every node run underneath it, whatever their
        individual status -- survives a restart untouched. `_handle_runs_resume`
        reconciles them on resume: it resets any non-terminal node run to
        `cancelled` before respawning the engine, because the frozen node
        processes died with the server and cannot be resumed in place. Without
        this exclusion, the sweep would flip the paused run and its node runs
        to `failed` before resume gets a chance to reconcile them.

        Returns a `{"runs": N, "node_runs": M}` summary of how many rows were
        affected. The existing run-state poll loop picks up the transitions
        and broadcasts them to project / pipeline / run subscribers (AC-008
        "the same `_check_run_state_changes` loop broadcasts these recovery
        transitions").
        """
        recovery_time = _now_iso8601()
        run_placeholders = ",".join("?" for _ in _NON_TERMINAL_RUN_STATUSES)
        node_run_placeholders = ",".join("?" for _ in _NON_TERMINAL_NODE_RUN_STATUSES)
        with self._lock, self._connect() as conn:
            run_cursor = conn.execute(
                f"UPDATE runs SET status = 'failed', "
                f"end_timestamp = COALESCE(end_timestamp, ?), "
                f"failure_reason = COALESCE(failure_reason, ?) "
                f"WHERE status IN ({run_placeholders}) "
                f"AND id NOT IN (SELECT run_id FROM paused_nodes) "
                f"AND status != 'paused'",
                (recovery_time, reason, *_NON_TERMINAL_RUN_STATUSES),
            )
            node_cursor = conn.execute(
                f"UPDATE node_runs SET status = 'failed', "
                f"end_timestamp = COALESCE(end_timestamp, ?), "
                f"failure_reason = COALESCE(failure_reason, ?) "
                f"WHERE status IN ({node_run_placeholders}) "
                f"AND run_id NOT IN (SELECT id FROM runs WHERE status='paused')",
                (recovery_time, reason, *_NON_TERMINAL_NODE_RUN_STATUSES),
            )
        return {"runs": run_cursor.rowcount, "node_runs": node_cursor.rowcount}


# ------------------------------------------------------------------
# Row conversion helpers
# ------------------------------------------------------------------


def _decode_validation_errors(raw: str | None) -> list[dict]:
    """Decode a run's persisted `validation_errors` JSON into `[{"reason", "remedy"}]`.

    The engine writes the column already sanitized (`IdentityStore.transition_run`),
    so this only decodes. A missing or unreadable value reads as no issues rather
    than failing the whole run read.
    """
    decoded: object = []
    if raw:
        try:
            decoded = json.loads(raw)
        except ValueError:
            decoded = []
    entries = decoded if isinstance(decoded, list) else []
    return [
        {"reason": str(entry.get("reason", "")), "remedy": str(entry.get("remedy", ""))}
        for entry in entries
        if isinstance(entry, dict)
    ]


def _run_row_to_dict(row: sqlite3.Row) -> dict:
    keys = row.keys()
    out = {
        "id": row["id"],
        "pipeline_id": row["pipeline_id"],
        "branch_id": row["branch_id"],
        "branch_name": row["branch_name"] if "branch_name" in keys else None,
        "run_number": row["run_number"],
        "trigger_source": row["trigger_source"],
        "trigger_metadata": row["trigger_metadata"],
        "dag_snapshot_id": row["dag_snapshot_id"],
        "parent_run_id": row["parent_run_id"],
        "status": row["status"],
        "start_timestamp": row["start_timestamp"],
        "end_timestamp": row["end_timestamp"],
    }
    if "failure_reason" in keys:
        out["failure_reason"] = row["failure_reason"]
    if "failure_kind" in keys:
        out["failure_kind"] = row["failure_kind"]
    if "validation_errors" in keys:
        out["validation_errors"] = _decode_validation_errors(row["validation_errors"])
    if "invocation_context" in keys:
        out["invocation_context"] = row["invocation_context"]
    if "result" in keys:
        # The engine-resolved run result (result-marked node runs, else
        # traversed sinks); clients render it as the run's final output.
        out["result"] = row["result"]
    if "binding_profile" in keys:
        # REQ-UI-064 AC-004: the binding profile this run was actually
        # triggered with; the launcher and monitor clients render it from
        # this server-truth value rather than inferring it.
        out["binding_profile"] = row["binding_profile"]
    if "max_retries" in keys:
        # REQ-CLI-028 AC-002: the run-level retry limit and compute timeout the
        # caller chose; absent (NULL) when the pipeline-level limit and the
        # server default governed the run.
        out["max_retries"] = row["max_retries"]
    if "timeout_seconds" in keys:
        out["timeout_seconds"] = row["timeout_seconds"]
    if "audit_option" in keys:
        # REQ-PIPELINE-107 AC-001: stored JSON of the option a run of the removed
        # per-run audit was started with; NULL means it had none.
        out["audit_option"] = row["audit_option"]
    if "non_interactive" in keys:
        # REQ-PIPELINE-126 AC-003: the run has no human to ask.
        out["non_interactive"] = bool(row["non_interactive"])
    if "end_status" in keys:
        # REQ-PIPELINE-126 AC-004: the status (completed/halted/failed) and
        # message a node ended the run with; NULL when no node ended the run.
        out["end_status"] = row["end_status"]
        out["end_message"] = row["end_message"]
    # REQ-CLI-035: the run's recorded Agent Watchdog state; always present,
    # `null` for a run recorded before the column existed or with no watchdog block.
    out["watchdog"] = _decode_watchdog_state(
        row["watchdog_state"] if "watchdog_state" in keys else None
    )
    out.update(resolved_config_fields(row))
    out.update(replay_link_fields(row))
    out.update(continuation_fields(row))
    out.update(entry_plan_fields(row))
    return out


def resolved_config_fields(entry: Any) -> dict:
    """Return `resolved_config` of a run, or `{}` for a run that resolved no config setting (REQ-PIPELINE-141).

    `{pipeline id: {setting id: {"value", "origin"}}}` for every pipeline of the run tree
    that declares config settings; `origin` is `override`, `workspace`, `default` or `engine`. The
    values are stored and returned as plain text, so a pack never maps a secret. A retry budget a
    node takes from a setting (REQ-PIPELINE-145) is returned as `retry_budgets`, `{pipeline id:
    {node id: {"setting", "offset", "value", "max_attempts"}}}`, the number the engine resolved. The
    files a pack's `config_sources` declared are reported as `config_source_files`, `{pack:
    [{"file", "status", "reason"}]}` (and a `scope` when the pack states one, and the `path` and
    `kind` read from for a file the pack declares with `locations`), where `status` is
    `included`, `excluded` (a condition did not hold) or `absent`.
    """
    keys = entry.keys()
    raw = entry["resolved_config"] if "resolved_config" in keys else None
    pipelines: dict = {}
    budgets: dict = {}
    source_files: dict = {}
    if raw:
        try:
            recorded = json.loads(raw)
            pipelines = recorded.get("pipelines") or {}
            budgets = recorded.get("retry_budgets") or {}
            source_files = recorded.get("source_files") or {}
        except (ValueError, AttributeError):
            pipelines, budgets, source_files = {}, {}, {}
    fields: dict = {"resolved_config": pipelines} if pipelines else {}
    if source_files:
        fields["config_source_files"] = source_files
    if budgets:
        fields["retry_budgets"] = budgets
    return fields


def entry_plan_fields(entry: Any) -> dict:
    """Return the entry-plan fields of a run, or `{}` for a run that started from none (REQ-PIPELINE-136).

    A run that started at an entry plan carries `started_from_entry_plan: true` and the
    decoded record: per node the decision, origin, reason, supplied outputs and evidence
    (with its `verified` mark), the probe's result with its contradictions and undecided
    nodes, and the differences between the sources. A run started `fresh` over work the
    probe reported carries `fresh_over_existing_work: true`. Every other run summary and
    push frame keeps its existing shape. The text was redacted and capped when stored.
    """
    keys = entry.keys()
    fields: dict = {}
    started = "started_from_entry_plan" in keys and bool(entry["started_from_entry_plan"])
    fresh = "fresh_over_existing_work" in keys and bool(entry["fresh_over_existing_work"])
    if started:
        fields["started_from_entry_plan"] = True
    if fresh:
        fields["fresh_over_existing_work"] = True
    raw = entry["entry_plan"] if "entry_plan" in keys else None
    if raw and (started or fresh):
        try:
            record = json.loads(raw)
        except ValueError:
            record = {"truncated": True}
        fields["entry_plan"] = record
    return fields


def continuation_fields(entry: Any) -> dict:
    """Return the continuation fields of a run, or `{}` for a run that is not one (REQ-PIPELINE-134).

    `continuation_of` names the source run; `workspace_acceptance` is the decoded
    record of the workspace difference the caller accepted, present only when one
    was accepted. Only a continuation carries the fields, so every other run
    summary and push frame keeps its existing shape.
    """
    keys = entry.keys()
    fields: dict = {}
    if "is_continuation" in keys and entry["is_continuation"]:
        fields["continuation_of"] = entry["parent_run_id"]
        raw_rerun = entry["continuation_rerun"] if "continuation_rerun" in keys else None
        fields["continuation_rerun"] = json.loads(raw_rerun) if raw_rerun else []
        raw_acceptance = entry["workspace_acceptance"] if "workspace_acceptance" in keys else None
        if raw_acceptance:
            fields["workspace_acceptance"] = json.loads(raw_acceptance)
    return fields


def _decode_watchdog_state(raw: str | None) -> dict | None:
    """Parse a stored `runs.watchdog_state` JSON into the wire object, or `None`."""
    decoded = None
    if raw:
        try:
            parsed = json.loads(raw)
        except ValueError:
            parsed = None
        if isinstance(parsed, dict):
            decoded = {
                "enabled": bool(parsed.get("enabled")),
                "active": bool(parsed.get("active")),
                "inactive_reason": parsed.get("inactive_reason"),
            }
    return decoded


def _branch_row_to_dict(row: sqlite3.Row) -> dict:
    return {
        "id": row["id"],
        "pipeline_id": row["pipeline_id"],
        "branch_name": row["branch_name"],
        "max_concurrent_runs": row["max_concurrent_runs"],
        "on_cap_reached": row["on_cap_reached"],
        "created_at": row["created_at"],
    }


_USAGE_TOTAL_TOKEN_FIELDS = (
    "input_tokens",
    "output_tokens",
    "cache_creation_tokens",
    "cache_read_tokens",
    "thinking_tokens",
)

# Maps the ledger's `node_run_usage` column names to the public `usage`
# object's field names (REQ-PIPELINE-082 AC-003/AC-004): the ledger is the
# single source of truth for both the per-node `usage` object and the
# run-level `usage_total`, replacing the old per-node-run-row derivation.
_LEDGER_TO_USAGE_FIELD = {
    "usage_input_tokens": "input_tokens",
    "usage_output_tokens": "output_tokens",
    "usage_cache_creation_tokens": "cache_creation_tokens",
    "usage_cache_read_tokens": "cache_read_tokens",
    "usage_thinking_tokens": "thinking_tokens",
    "reported_cost": "reported_cost",
}


def fetch_invocation_usage_rows(conn: sqlite3.Connection, run_id: str) -> list[dict]:
    """Return every `node_run_usage` ledger row for `run_id`, oldest first.

    Single query shared by every usage-shaping helper below (the per-node
    `usage`/`invocations` objects on `runs.get` and the `node_run_state_changed`
    frame, and the run-level `usage_total`) so a caller fetches the ledger
    once per request rather than once per shape.
    """
    rows = conn.execute(
        "SELECT * FROM node_run_usage WHERE run_id = ? ORDER BY created_at, rowid",
        (run_id,),
    ).fetchall()
    return [dict(row) for row in rows]


def cache_status_for_invocation(
    resumes_session: bool, usage_reported: bool, cache_read_tokens: int | None
) -> str:
    """Classify one invocation's prompt-cache outcome (REQ-PIPELINE-090 AC-005).

    A node that does not resume a shared/fork session opens a new one, so its
    cold cache is expected (`cold_start_expected`). A resumed invocation that
    measured zero cache-read tokens is a `miss`; an unmeasured one is never
    flagged, since absence of a report is not evidence of a miss.
    """
    if not resumes_session:
        return "cold_start_expected"
    if usage_reported and not cache_read_tokens:
        return "miss"
    return "hit"


def _usage_invocation_to_wire(row: sqlite3.Row, node_id: str, resumes_session: bool) -> dict:
    cache_read = row["usage_cache_read_tokens"]
    return {
        "node_id": node_id,
        # REQ-BUG-021: the fan-out branch the call belonged to; `null` outside one.
        "item_key": row["item_key"],
        "attempt": row["attempt_number"],
        "served_model": row["served_model"],
        "input_tokens": row["usage_input_tokens"],
        "output_tokens": row["usage_output_tokens"],
        "cache_write_tokens": row["usage_cache_creation_tokens"],
        "cache_read_tokens": cache_read,
        "cache_status": cache_status_for_invocation(
            resumes_session, bool(row["usage_reported"]), cache_read
        ),
        **partial_marker_from_ledger_rows([dict(row)]),
    }


def _turn_row_to_wire(row: sqlite3.Row) -> dict:
    return {
        "turn_index": row["turn_index"],
        "turn_kind": row["turn_kind"],
        "prompt_source": row["prompt_source"],
        "tool_name": row["tool_name"],
        "cache_read_tokens": row["cache_read_tokens"],
        "cache_write_tokens": row["cache_write_tokens"],
        "input_tokens": row["input_tokens"],
        "output_tokens": row["output_tokens"],
        "sub_agent": sub_agent_marker(row),
    }


_SESSION_USAGE_FIELDS = {
    "session_input_tokens": "input_tokens",
    "session_output_tokens": "output_tokens",
    "session_cache_creation_tokens": "cache_creation_tokens",
    "session_cache_read_tokens": "cache_read_tokens",
    "session_thinking_tokens": "thinking_tokens",
    "session_cost": "reported_cost",
}


def invocation_summary(row: dict) -> dict:
    """Shape one ledger row as a per-attempt `invocations[]` entry (AC-004).

    REQ-PIPELINE-111 adds `reported_cost_scope` (`None` on a legacy row) and
    `session_usage`, the tool's session-cumulative figures for a resumed
    invocation, `None` when none were recorded. Session ids stay store-only.
    """
    session_usage = {
        usage_field: row.get(ledger_field)
        for ledger_field, usage_field in _SESSION_USAGE_FIELDS.items()
    }
    if all(value is None for value in session_usage.values()):
        session_usage = None
    return {
        "attempt_number": row.get("attempt_number"),
        "invocation_kind": row.get("invocation_kind"),
        "outcome_status": row.get("outcome_status"),
        "usage_reported": bool(row.get("usage_reported")),
        "usage": {
            usage_field: row.get(ledger_field)
            for ledger_field, usage_field in _LEDGER_TO_USAGE_FIELD.items()
        },
        "reported_cost_scope": row.get("reported_cost_scope"),
        "session_usage": session_usage,
        "served_model": row.get("served_model"),
        "created_at": row.get("created_at"),
        **partial_marker_from_ledger_rows([row]),
    }


def usage_object_from_ledger_rows(rows: list[dict]) -> dict:
    """Sum a node run's own ledger rows into its nested `usage` object.

    `None` in every field when not a single row has `usage_reported = 1` --
    SQL-`SUM`-equivalent NULL-vs-zero semantics (AC-002), matching
    :meth:`IdentityStore.aggregate_node_usage`. Tokens sum each row's own
    `usage_*` figures; `reported_cost` skips rows whose
    `reported_cost_scope` is `session_cumulative` (REQ-PIPELINE-111 AC-003),
    so a cumulative cost is never added to a node's total.
    """
    totals: dict[str, int | float | None] = {
        usage_field: None for usage_field in _LEDGER_TO_USAGE_FIELD.values()
    }
    for row in rows:
        if not row.get("usage_reported"):
            continue
        for ledger_field, usage_field in _LEDGER_TO_USAGE_FIELD.items():
            value = row.get(ledger_field)
            if value is None:
                continue
            if ledger_field == "reported_cost" and row.get("reported_cost_scope") not in (
                None,
                "own",
            ):
                continue
            totals[usage_field] = (
                value if totals[usage_field] is None else totals[usage_field] + value
            )
    return {**totals, **partial_marker_from_ledger_rows(rows)}


def partial_marker_from_ledger_rows(rows: list[dict]) -> dict:
    """Return the REQ-BUG-034 partial marker for the counted rows, empty when none is partial.

    A row the engine wrote for an agent call it ended is partial and names why. A usage
    object holding at least one such row is itself partial and carries the cause of the
    newest one, so a reader sees the figure is what the agent reported up to the end. The
    keys are absent when no counted row is partial, so a run without one reads as before.
    """
    causes = [row["partial_cause"] for row in rows if _row_is_partial(row)]
    if not causes:
        return {}
    return {"partial": True, "partial_cause": causes[-1]}


def _row_is_partial(row: dict) -> bool:
    return bool(row.get("usage_partial")) and bool(row.get("usage_reported"))


def cache_lapse_from_ledger_rows(rows: list[dict]) -> dict | None:
    """Return the latest `cache_lapse` marker among a node run's ledger rows.

    REQ-PIPELINE-089: a row staged with a lapse carries the predecessor node,
    the idle seconds and the effective TTL; a normal cache write carries none.
    ``None`` when no row recorded a lapse, so a client tells the two apart.
    """
    lapse = None
    for row in rows:
        if row.get("cache_lapse_predecessor") is None:
            continue
        lapse = {
            "predecessor": row["cache_lapse_predecessor"],
            "elapsed_seconds": row.get("cache_lapse_elapsed_seconds"),
            "effective_ttl_seconds": row.get("cache_lapse_ttl_seconds"),
        }
    return lapse


def usage_with_cache_lapse(usage: dict, ledger_rows: list[dict]) -> dict:
    """Attach the node-level `cache_lapse` member to a node run's `usage` object."""
    return {**usage, "cache_lapse": cache_lapse_from_ledger_rows(ledger_rows)}


def usage_object_from_node_run_state(entry: dict, ledger_rows: list[dict] | None = None) -> dict:
    """Build the nested `usage` object for the `node_run_state_changed` frame.

    Derived from this node run's own `node_run_usage` ledger rows
    (REQ-PIPELINE-082) when given -- ``ledger_rows`` should be exactly the
    rows already read for this ``node_run_id``, filtered by the caller. Falls
    back to ``entry``'s own (legacy, cached) ``usage_*`` columns when no
    ledger rows are supplied, for a caller that has not been updated to fetch
    them. Mirrors the `usage` shape :func:`_node_run_row_to_dict` emits on
    `runs.get`, so a client reads the identical structure from either channel
    (AC-002 parity). ``served_model`` is carried as its own top-level frame
    field, matching that same `runs.get` node-run shape.
    """
    if ledger_rows is not None:
        return usage_with_cache_lapse(usage_object_from_ledger_rows(ledger_rows), ledger_rows)
    return {
        "cache_lapse": None,
        "input_tokens": entry.get("usage_input_tokens"),
        "output_tokens": entry.get("usage_output_tokens"),
        "cache_creation_tokens": entry.get("usage_cache_creation_tokens"),
        "cache_read_tokens": entry.get("usage_cache_read_tokens"),
        "thinking_tokens": entry.get("usage_thinking_tokens"),
        "reported_cost": entry.get("reported_cost"),
    }


def _sum_run_usage_from_ledger_rows(rows: list[dict]) -> dict | None:
    """Sum every ledger row for a run into one run-level `usage_total`.

    Returns ``None`` when not a single row reported anything, so a run with
    no observed usage is distinguishable from a run that measured a real
    zero (AC-005's guarantee extended to the run-level total). Replaces the
    old per-node-run-row fold: the ledger (every AI-tool invocation attempt)
    is now the sole source, so a retried node's several attempts are each
    counted once, exactly as recorded.
    """
    totals = usage_object_from_ledger_rows(rows)
    saw_any = any(row.get("usage_reported") for row in rows)
    return totals if saw_any else None


def _sum_run_usage(node_runs: list[dict]) -> dict | None:
    """Legacy fallback: sum node runs' cached `usage` objects (pre-ledger).

    Kept only for a caller that has not been updated to fetch ledger rows
    directly (:func:`_sum_run_usage_from_ledger_rows` is now the primary
    path -- REQ-PIPELINE-082). Returns ``None`` when not a single node
    reported anything.
    """
    totals: dict[str, int | float | None] = {field: None for field in _USAGE_TOTAL_TOKEN_FIELDS}
    totals["reported_cost"] = None
    saw_any = False
    for node_run in node_runs:
        usage = node_run.get("usage") or {}
        for field in _USAGE_TOTAL_TOKEN_FIELDS:
            value = usage.get(field)
            if value is None:
                continue
            saw_any = True
            totals[field] = value if totals[field] is None else totals[field] + value
        cost = usage.get("reported_cost")
        if cost is not None:
            saw_any = True
            totals["reported_cost"] = (
                cost if totals["reported_cost"] is None else totals["reported_cost"] + cost
            )
    return totals if saw_any else None


def recovery_object(row: Mapping[str, Any] | sqlite3.Row) -> dict | None:
    """Return a node run's public Agent Watchdog `recovery` object (REQ-UI-114).

    `{"attempt", "max_attempts", "binding"}` from the `recovery_*` columns,
    or `None` for a node run that never entered recovery. The single builder
    every emitter (`runs.get`, `runs.dag`, `node_run_state_changed`) uses, so
    the three shapes cannot drift. The columns keep their last value after the
    recovery ends; a consumer keys "recovery in progress" on
    `status == "recovering"`, never on this object alone.
    """
    attempt = row["recovery_attempt"]
    if attempt is None:
        return None
    return {
        "attempt": attempt,
        "max_attempts": row["recovery_max_attempts"],
        "binding": row["recovery_binding"],
    }


def recovery_outputs_list(row: Mapping[str, Any] | sqlite3.Row) -> list[dict]:
    """Return a node run's `recovery_outputs`: `[{attempt, output}]`, oldest attempt first."""
    raw = row["recovery_outputs"]
    if not raw:
        return []
    try:
        entries = json.loads(raw)
    except json.JSONDecodeError:
        return []
    return [e for e in entries if isinstance(e, dict) and "attempt" in e]


def recovery_passed_unobserved(
    entry: Mapping[str, Any], previous_status: str | None, *, window_seconds: float
) -> bool:
    """True when a node run went through `recovering` without a frame announcing it.

    REQ-UI-114: the server samples `node_runs` once per poll interval, so an
    Agent Watchdog recovery shorter than one interval ends before any poll sees
    the `recovering` status. The row's persisted recovery counter proves the
    node was recovering, so the poll loop announces that state before the
    terminal one and every subscriber sees `recovering` precede `completed` or
    `failed`. Only a terminal row that ended within `window_seconds` and was
    last seen in another state (or not at all) qualifies.
    """
    if entry.get("recovery") is None or entry["status"] not in _TERMINAL_NODE_RUN_STATUSES:
        return False
    if previous_status == "recovering":
        return False
    seconds_since_end = compute_elapsed_seconds(entry.get("end_timestamp"), None)
    return seconds_since_end is not None and seconds_since_end <= window_seconds


def _batch_submitted_at_entry(row: sqlite3.Row) -> dict:
    """The `batch_submitted_at` member of a node run parked on a batch job, else nothing.

    REQ-PIPELINE-131: a client shows the wait's age from the job's submission time, so the
    member is present only for a node run whose job row was selected alongside it.
    """
    keys = row.keys() if hasattr(row, "keys") else ()
    submitted_at = row["batch_submitted_at"] if "batch_submitted_at" in keys else None
    return {"batch_submitted_at": submitted_at} if submitted_at else {}


def _decoded_prompt_resolution(row: sqlite3.Row) -> dict | None:
    """The decoded `prompt_resolution` of a node run row, `None` when it recorded none (REQ-PIPELINE-143)."""
    raw = row["prompt_resolution"] if "prompt_resolution" in row.keys() else None
    if not raw:
        return None
    try:
        decoded = json.loads(raw)
    except ValueError:
        return None
    return decoded if isinstance(decoded, dict) else None


def _node_run_row_to_dict(row: sqlite3.Row, ledger_rows: list[dict] | None = None) -> dict:
    keys = row.keys() if hasattr(row, "keys") else None
    ledger_rows = ledger_rows or []
    return {
        "id": row["id"],
        "run_id": row["run_id"],
        "node_id": row["node_id"],
        "short_id": row["short_id"] if keys and "short_id" in keys else None,
        # REQ-BUG-021: the fan-out branch's index path (`by_language/1`) for a
        # node executed inside a fan-out branch; `null` for a top-level node.
        "item_key": row["item_key"] if keys and "item_key" in keys else None,
        # The 1-based execution number of the node under a `retry:` block.
        "attempt": row["attempt"] if keys and "attempt" in keys else None,
        **(
            {"reused_from_node_run_id": row["reused_from_node_run_id"]}
            if keys and "reused_from_node_run_id" in keys and row["reused_from_node_run_id"]
            else {}
        ),
        # REQ-PIPELINE-136: a node the entry plan supplied the outputs of ran nothing and
        # was reused from no run.
        **({"assumed": True} if keys and "assumed" in keys and row["assumed"] else {}),
        # REQ-SERVER-039: the `<pack>:<pipeline>/<node_id>` key node_history.* queries by.
        "node_identity": row["node_identity"] if keys and "node_identity" in keys else None,
        "status": row["status"],
        **_batch_submitted_at_entry(row),
        "start_timestamp": row["start_timestamp"],
        "end_timestamp": row["end_timestamp"],
        "failure_reason": row["failure_reason"] if keys and "failure_reason" in keys else None,
        # REQ-UI-114: the Agent Watchdog recovery counter (always present,
        # `null` for a node that never entered recovery).
        "recovery": recovery_object(row) if keys and "recovery_attempt" in keys else None,
        # REQ-UI-116: the final output of each skill-bound recovery attempt, kept apart from
        # the node's own `output` (`[]` for a node that ran no skill recovery).
        "recovery_outputs": recovery_outputs_list(row)
        if keys and "recovery_outputs" in keys
        else [],
        # REQ-PIPELINE-057: per-node execution output + type-specific detail so
        # the run monitor renders real output for completed nodes.
        "output": row["output"] if keys and "output" in keys else None,
        "output_detail": row["output_detail"] if keys and "output_detail" in keys else None,
        # REQ-PIPELINE-030: the run-scoped variable namespace this node's inputs
        # and outputs were written under. Part of the public node-run shape so any
        # API consumer -- not only the first-party client -- can address them for a
        # node on either side of a subpipeline boundary. Every row the current
        # engine writes names its scope explicitly (it equals the run id for a node
        # of the triggered pipeline); NULL is a legacy marker for rows written
        # before the column existed and reads as the bare run id. "Inside a
        # subpipeline" is therefore `variable_scope not in (NULL, run_id)` (bug-011).
        "variable_scope": (row["variable_scope"] if keys and "variable_scope" in keys else None),
        # REQ-PIPELINE-072: the composed failed-node diagnostic payload (JSON
        # blob) -- declared input/output contract beside observed values,
        # granted capabilities. `None` for a successful node run, or a row
        # predating this column. Part of the public node-run shape so any
        # API consumer, not only the first-party UI, reads the same payload.
        "failure_diagnostic": (
            row["failure_diagnostic"] if keys and "failure_diagnostic" in keys else None
        ),
        # REQ-PIPELINE-082: per-node token usage, reported cost and served
        # model, aggregated from this node run's own `node_run_usage` ledger
        # rows -- the ledger is the single source of truth (task-01/task-03),
        # `node_runs.usage_*` is only its derived cache. Always emitted as a
        # nested object with explicit `null` members -- never omitted -- so a
        # client never has to distinguish "row predates this feature" from
        # "the AI tool reported nothing" (AC-005). `invocation_count` and
        # `invocations` (per-attempt usage, oldest first) let a client
        # distinguish a single-shot node from one that retried (AC-004).
        "usage": (
            usage_with_cache_lapse(usage_object_from_ledger_rows(ledger_rows), ledger_rows)
            if ledger_rows
            else {
                "cache_lapse": None,
                "input_tokens": (
                    row["usage_input_tokens"] if keys and "usage_input_tokens" in keys else None
                ),
                "output_tokens": (
                    row["usage_output_tokens"] if keys and "usage_output_tokens" in keys else None
                ),
                "cache_creation_tokens": (
                    row["usage_cache_creation_tokens"]
                    if keys and "usage_cache_creation_tokens" in keys
                    else None
                ),
                "cache_read_tokens": (
                    row["usage_cache_read_tokens"]
                    if keys and "usage_cache_read_tokens" in keys
                    else None
                ),
                "thinking_tokens": (
                    row["usage_thinking_tokens"]
                    if keys and "usage_thinking_tokens" in keys
                    else None
                ),
                "reported_cost": (
                    row["reported_cost"] if keys and "reported_cost" in keys else None
                ),
            }
        ),
        # REQ-PIPELINE-143: which config regions of the node's instruction text were kept or
        # dropped and the value substituted at each `${config.<id>}` site, as the engine
        # resolved them when the node started; `null` when the text carried none. Values
        # are plain text, so a setting that holds a secret must not be referenced.
        "prompt_resolution": _decoded_prompt_resolution(row),
        "invocation_count": len(ledger_rows),
        "invocations": [invocation_summary(r) for r in ledger_rows],
        "served_model": (
            next(
                (r.get("served_model") for r in reversed(ledger_rows) if r.get("usage_reported")),
                None,
            )
            if ledger_rows
            else (row["served_model"] if keys and "served_model" in keys else None)
        ),
    }


# ------------------------------------------------------------------
# Pipeline YAML DAG parser (used at registration time only)
# ------------------------------------------------------------------


def parse_start_node(yaml_path: Path) -> dict | None:
    """Extract the start node's run-lane configuration from a pipeline YAML.

    Returns a `{"run_lane": str, "max_concurrent_runs": int, "on_cap_reached": str,
    "concurrency_key": str | None, "input_defaults": dict}` dict for the first node whose `type` is `start`, or None when the YAML is
    missing / unreadable / has no start node. Callers use this to seed the
    `branches` row (the internal run-lane identity store) when creating a run
    from the trigger path (REQ-SERVER-016).

    Defaults match `pipeline/artalized_pipeline/engine.py`'s start-node config defaults:
    run_lane=`main`, max_concurrent_runs=1, on_cap_reached=`queue`.
    """
    try:
        import yaml

        raw = yaml.safe_load(yaml_path.read_text(encoding="utf-8"))
        cfg = (raw or {}).get("pipeline", {}) or {}
        nodes_map = cfg.get("nodes") or {}
        if not isinstance(nodes_map, dict):
            return None
        for node_id, node_data in nodes_map.items():
            if not isinstance(node_data, dict):
                continue
            if str(node_data.get("type", "")) != "start":
                continue
            run_lane = str(node_data.get("run_lane", "main"))
            max_runs_raw = node_data.get("max_concurrent_runs", 1)
            try:
                max_runs = int(max_runs_raw)
            except (TypeError, ValueError):
                max_runs = 1
            policy = str(node_data.get("on_cap_reached", "queue"))
            if policy not in _VALID_ON_CAP_REACHED:
                policy = "queue"
            concurrency_key = node_data.get("concurrency_key")
            declared_inputs = cfg.get("inputs")
            return {
                "node_id": node_id,
                "run_lane": run_lane,
                "max_concurrent_runs": max_runs,
                "on_cap_reached": policy,
                "concurrency_key": concurrency_key if isinstance(concurrency_key, str) else None,
                "input_defaults": {
                    input_id: declared.get("default")
                    for input_id, declared in (
                        declared_inputs.items() if isinstance(declared_inputs, dict) else ()
                    )
                    if isinstance(declared, dict)
                },
            }
        return None
    except (OSError, Exception):
        return None


def declares_concurrency_key(yaml_path: Path) -> bool:
    """Whether the runs of this pipeline are excluded by a concurrency key (REQ-PIPELINE-140)."""
    start = parse_start_node(yaml_path)
    return start is not None and start["concurrency_key"] is not None


class ScopeNotFoundError(Exception):
    """Raised by ``get_dag_with_states`` when a ``variable_scope`` names no sub-run."""


# Hard cap on how deep registration embeds callee DAGs; also bounds a cyclic
# `pipeline:` reference chain.
_MAX_SUB_DAG_DEPTH = 8

# Key under which a snapshot level's `sub_dags` embeds the DAG of the repair pipeline that level's
# `watchdog.pipeline` binds (REQ-UI-116). `sub_dags` is otherwise keyed by `pipeline` node id; a
# node id never starts with a double underscore, so the key cannot collide with one.
REPAIR_DAG_KEY = "__agent_watchdog_repair__"

# The `kind` every `repair_runs` entry carries, so a client never mistakes a repair run for a
# `pipeline` node's own sub-run.
REPAIR_RUN_KIND = "agent_watchdog_repair"

# Most urgent first (REQ-UI-113 D-2): a human wait beats a failure beats activity.
_URGENCY_BY_NODE_RUN_STATUS = (
    ("hitl_needed", "waiting_for_input"),
    # REQ-PIPELINE-131: a node parked on an open Message Batches job.
    ("waiting_for_batch", "waiting_for_batch"),
    ("failed", "failed"),
    # REQ-UI-114: a node under Agent Watchdog recovery is still activity.
    ("recovering", "running"),
    ("running", "running"),
)


def _node_run_scope(node_run: dict, run_id: str) -> str:
    """Return a node run's variable scope, treating NULL as the bare run id."""
    return node_run.get("variable_scope") or run_id


def _invocation_keys(node_id: str, node_runs_in_scope: list[dict]) -> set[str]:
    """Return the storage keys a pipeline node was invoked under in one scope.

    The key is the node's UUID when it declares one, else its short id; a
    fan-out gives one node run (hence one key) per branch.
    """
    keys = {node_id}
    for node_run in node_runs_in_scope:
        if (node_run.get("short_id") or node_run["node_id"]) == node_id:
            keys.add(node_run["node_id"])
    return keys


def _segment_matches_key(segment: str, keys: set[str]) -> bool:
    """True when a scope segment is an invocation key, optionally attempt-suffixed."""
    return scope_segment_invocation_key(segment) in keys


def _direct_child_scopes(node_id: str, node_runs: list[dict], run_id: str, scope: str) -> list[str]:
    """Return the direct child scopes `<scope>/<key>` of one pipeline node."""
    in_scope = [nr for nr in node_runs if _node_run_scope(nr, run_id) == scope]
    keys = _invocation_keys(node_id, in_scope)
    prefix = f"{scope}/"
    children: list[str] = []
    for node_run in node_runs:
        node_scope = _node_run_scope(node_run, run_id)
        if not node_scope.startswith(prefix):
            continue
        segment = node_scope[len(prefix) :].split("/", 1)[0]
        child = prefix + segment
        if _segment_matches_key(segment, keys) and child not in children:
            children.append(child)
    return children


def _sub_run_urgency(node_runs: list[dict], run_id: str, child_scopes: list[str]) -> str | None:
    """Most urgent state over every node run at or below the given child scopes."""
    statuses = {
        node_run["status"]
        for node_run in node_runs
        if any(
            _node_run_scope(node_run, run_id) == child
            or _node_run_scope(node_run, run_id).startswith(f"{child}/")
            for child in child_scopes
        )
    }
    for status, urgency in _URGENCY_BY_NODE_RUN_STATUS:
        if status in statuses:
            return urgency
    return None


# Most significant first: the aggregate status of one interior node across its
# fan-out items (REQ-BUG-021). A skipped item never outranks an executed one.
_ITEM_STATUS_PRECEDENCE = (
    "failed",
    "hitl_needed",
    "waiting_for_batch",
    "recovering",
    "paused",
    "running",
    "cancelled",
    "completed",
    "skipped",
)


def aggregate_item_status(executions: list[dict]) -> str | None:
    """Fold the per-item statuses of one interior node into its run-view status.

    Failed if any item failed, running if any item is running, completed if
    every executed item completed, skipped only when every item skipped it.
    """
    statuses = {execution["status"] for execution in executions}
    return next((status for status in _ITEM_STATUS_PRECEDENCE if status in statuses), None)


def _sum_elapsed_seconds(executions: list[dict]) -> float | None:
    """Total wall-clock seconds across the executions that have timing."""
    durations = [
        compute_elapsed_seconds(e.get("start_timestamp"), e.get("end_timestamp"))
        for e in executions
        if e["status"] != "skipped"
    ]
    measured = [duration for duration in durations if duration is not None]
    return sum(measured) if measured else None


def _latest_attempt_per_item(executions: list[dict]) -> list[dict]:
    """The last attempt of each fan-out item; an earlier attempt no longer counts for the node.

    `executions` is in start order, so of two rows with the same attempt the later one wins.
    """
    latest: dict[str, dict] = {}
    for execution in executions:
        known = latest.get(execution["item_key"])
        if known is None or _attempt_number(execution) >= _attempt_number(known):
            latest[execution["item_key"]] = execution
    return list(latest.values())


def _attempt_number(node_run: dict) -> int:
    return node_run.get("attempt") or 1


def _item_order(node_run: dict) -> tuple[list[tuple[int, int | str]], int]:
    """Sort key: item order (`regions/2` before `regions/10`), then attempt within an item.

    Concurrent fan-out items start in no fixed order, so the rows' own order would make the
    `item_runs` of a `runs.dag` node change from one read of the same run to the next.
    """
    item_path = [
        (0, int(part)) if part.isdigit() else (1, part)
        for part in re.split(r"(\d+)", node_run["item_key"])
        if part
    ]
    return item_path, _attempt_number(node_run)


def item_run_summary(node_run: dict) -> dict:
    """Shape one interior execution as an `item_runs[]` entry of a `runs.dag` node.

    `node_run_id` addresses the full row in `runs.get` (output, usage), so a
    client opens one item's execution without the DAG payload carrying it.
    """
    return {
        "node_run_id": node_run["id"],
        # The branch-qualified storage key: the id `runs.get` indexes this
        # execution's output and timing by.
        "node_id": node_run["node_id"],
        "item_key": node_run["item_key"],
        "attempt": node_run.get("attempt"),
        "status": node_run["status"],
        "failure_reason": node_run.get("failure_reason"),
        "start_timestamp": node_run.get("start_timestamp"),
        "end_timestamp": node_run.get("end_timestamp"),
        "elapsed_seconds": compute_elapsed_seconds(
            node_run.get("start_timestamp"), node_run.get("end_timestamp")
        ),
    }


def _sub_run_fields(node_id: str, node_runs: list[dict], run_id: str, scope: str) -> dict:
    """The `sub_run_scopes` / `variable_scope` / `sub_run_urgency` trio for a pipeline node."""
    children = _direct_child_scopes(node_id, node_runs, run_id, scope)
    return {
        "sub_run_scopes": children,
        "variable_scope": children[0] if len(children) == 1 else None,
        "sub_run_urgency": _sub_run_urgency(node_runs, run_id, children),
    }


def _repair_runs_by_node(node_runs: list[dict], run_id: str, scope: str) -> dict[str, list[dict]]:
    """Group the Agent Watchdog repair runs started in `scope` by the DAG node they repaired.

    A repair run is a nested run under the synthetic segment
    `<failed storage key>__agent_watchdog_recovery[_N]` of `scope` (REQ-UI-116); it belongs to
    the node run of that storage key in `scope`, whatever the node's type. Each entry names the
    repair run's scope, its attempt number and, for a node inside a fan-out branch, the item key
    of the failed execution. Entries of one node are ordered by attempt.
    """
    node_run_by_storage_key: dict[str, dict] = {}
    for node_run in node_runs:
        if _node_run_scope(node_run, run_id) == scope:
            node_run_by_storage_key.setdefault(node_run["node_id"], node_run)
    prefix = f"{scope}/"
    repair_scopes: set[str] = set()
    by_node: dict[str, list[dict]] = {}
    for node_run in node_runs:
        node_scope = _node_run_scope(node_run, run_id)
        if not node_scope.startswith(prefix):
            continue
        segment = node_scope[len(prefix) :].split("/", 1)[0]
        parsed = parse_watchdog_recovery_segment(segment)
        failed = node_run_by_storage_key.get(parsed[0]) if parsed else None
        repair_scope = prefix + segment
        if parsed is None or failed is None or repair_scope in repair_scopes:
            continue
        repair_scopes.add(repair_scope)
        by_node.setdefault(failed.get("short_id") or failed["node_id"], []).append(
            {
                "kind": REPAIR_RUN_KIND,
                "scope": repair_scope,
                "attempt": parsed[1],
                "item_key": failed.get("item_key"),
                "urgency": _sub_run_urgency(node_runs, run_id, [repair_scope]),
            }
        )
    for entries in by_node.values():
        entries.sort(key=lambda entry: entry["attempt"])
    return by_node


def _resolve_scoped_dag(
    snapshot: dict, node_runs: list[dict], run_id: str, scope: str
) -> tuple[list[dict], list[dict], dict[str, dict]]:
    """Walk a scope path down the snapshot's embedded callee DAGs to its nodes, edges and groups.

    Raises :class:`ScopeNotFoundError` when no node run carries the scope or a
    path segment cannot be matched to a pipeline node with an embedded DAG.
    """
    known = {_node_run_scope(nr, run_id) for nr in node_runs}
    if not any(s == scope or s.startswith(f"{scope}/") for s in known):
        raise ScopeNotFoundError(scope)
    prefix = f"{run_id}/"
    if not scope.startswith(prefix):
        raise ScopeNotFoundError(scope)
    nodes, edges = snapshot["nodes"], snapshot["edges"]
    groups = snapshot.get("groups") or {}
    sub_dags = snapshot.get("sub_dags") or {}
    current = run_id
    for segment in scope[len(prefix) :].split("/"):
        in_scope = [nr for nr in node_runs if _node_run_scope(nr, run_id) == current]
        matched = _repair_dag_for_segment(segment, sub_dags, in_scope)
        if matched is None:
            matched = _callee_dag_for_segment(segment, nodes, sub_dags, in_scope)
        if matched is None:
            raise ScopeNotFoundError(scope)
        nodes, edges = matched["nodes"], matched["edges"]
        groups = matched.get("groups") or {}
        sub_dags = matched.get("sub_dags") or {}
        current = f"{current}/{segment}"
    return nodes, edges, groups


def _pipeline_node_for_segment(
    segment: str, nodes: list[dict], sub_dags: dict[str, dict], node_runs_in_scope: list[dict]
) -> dict | None:
    """The ``pipeline`` node `segment` is an invocation of, when it has an embedded callee DAG."""
    for node in nodes:
        if node.get("type") == "pipeline" and node["id"] in sub_dags:
            if _segment_matches_key(segment, _invocation_keys(node["id"], node_runs_in_scope)):
                return node
    return None


def _callee_dag_for_segment(
    segment: str, nodes: list[dict], sub_dags: dict[str, dict], node_runs_in_scope: list[dict]
) -> dict | None:
    """The embedded callee DAG of the ``pipeline`` node `segment` is an invocation of, or None."""
    node = _pipeline_node_for_segment(segment, nodes, sub_dags, node_runs_in_scope)
    return None if node is None else sub_dags[node["id"]]


def called_pipeline_reference(
    snapshot: dict, node_runs: list[dict], run_id: str, scope: str
) -> str | None:
    """The ``pipeline:`` reference of the pipeline a node run's scope belongs to.

    Walks `scope` down the snapshot's ``pipeline`` nodes with the segment matching
    ``runs.dag`` uses and returns the reference of the last matched node, or None for the
    run's own top-level pipeline (`scope` equals the run id).

    Raises :class:`ScopeNotFoundError` when a segment matches no ``pipeline`` node with an
    embedded DAG (an Agent Watchdog repair segment among them: its DAG records no reference).
    """
    if scope == run_id:
        return None
    prefix = f"{run_id}/"
    if not scope.startswith(prefix):
        raise ScopeNotFoundError(scope)
    nodes = snapshot["nodes"]
    sub_dags = snapshot.get("sub_dags") or {}
    current = run_id
    reference: str | None = None
    for segment in scope[len(prefix) :].split("/"):
        in_scope = [nr for nr in node_runs if _node_run_scope(nr, run_id) == current]
        node = _pipeline_node_for_segment(segment, nodes, sub_dags, in_scope)
        if node is None:
            raise ScopeNotFoundError(scope)
        reference = (node.get("config") or {}).get("pipeline") or None
        callee = sub_dags[node["id"]]
        nodes, sub_dags = callee["nodes"], callee.get("sub_dags") or {}
        current = f"{current}/{segment}"
    if reference is None:
        raise ScopeNotFoundError(scope)
    return reference


def _repair_dag_for_segment(
    segment: str, sub_dags: dict[str, dict], node_runs_in_scope: list[dict]
) -> dict | None:
    """The embedded repair pipeline DAG when `segment` is an Agent Watchdog repair run (REQ-UI-116).

    Only a segment naming a node that ran in the current scope resolves, so a deep link to a
    repair run of a node that never executed still fails with scope not found.
    """
    parsed = parse_watchdog_recovery_segment(segment)
    if parsed is None or REPAIR_DAG_KEY not in sub_dags:
        return None
    if not any(node_run["node_id"] == parsed[0] for node_run in node_runs_in_scope):
        return None
    return sub_dags[REPAIR_DAG_KEY]


def belongs_to_run_scope(node_run: dict, run_id: str) -> bool:
    """Return True when a node run belongs to the invoking run's OWN pipeline.

    REQ-PIPELINE-030 bug-010. A subpipeline's node runs are recorded under the
    invoking run's id — they are part of the same run — but they are NOT part of
    the invoking pipeline's DAG, and a node id may legitimately appear on both
    sides of the boundary (which is why the sub-run's variable namespace had to
    be qualified in the first place, bug-003). ``variable_scope`` is the only
    field that separates them: the invoking pipeline's own nodes name the bare
    ``run_id``, a subpipeline's name the invocation-qualified
    ``<run_id>/<invocation_key>``. This is the predicate AC-010 states as the
    public contract, and the one an add-on client applies too.

    NULL is not classifiable: it carries no side information, so a sub-scoped row
    written before the column existed is indistinguishable from a parent one. The
    ``node_runs`` migration removes the case by backfilling every pre-column row
    with its bare ``run_id`` (safe: the column shipped with subpipeline scoping,
    so no earlier row can be sub-scoped). A NULL that survives that — a row
    written by a writer that did not set the column — is treated as the invoking
    pipeline's own node: the pre-discriminator behaviour, which keeps the node
    visible on the DAG rather than dropping it, at the cost of the mis-attribution
    bug-010 describes if such a row is ever sub-scoped.

    Any caller that maps a DAG node id back to a node run — the DAG state
    overlay, the monitor's live DAG repaint, per-node actions — must apply this
    filter, or a colliding node id silently resolves to the other side of the
    boundary. A caller that addresses a node run BY ITS ID (a `hitl.history`
    conversation, a per-node-run output stream) must not: those rows belong to
    the run and are legitimately addressable.

    Note which side of that split the run-scope PUSH channels sit on: both
    `node_run_state_changed` and `node.output_chunk` are broadcast for every row
    and carry `variable_scope` as a tag, because a single frame serves consumers
    of both kinds. The predicate is applied by each consumer, not by the emitter
    (bug-016). A client-side consumer keyed by DAG node id — the monitor's DAG
    overlay and its live output buffer — applies it; one that has resolved the
    node run it is displaying (the thread view) matches on `node_run_id` instead,
    which is the same rule expressed against an id it already holds (bug-017).
    """
    scope = node_run.get("variable_scope")
    return scope is None or scope == run_id


def compute_elapsed_seconds(
    start_timestamp: str | None,
    end_timestamp: str | None,
) -> float | None:
    """Compute elapsed wall-clock seconds for a node run.

    Uses ``end_timestamp - start_timestamp`` for terminal states and
    ``now - start_timestamp`` for still-running nodes.  Returns ``None``
    when ``start_timestamp`` is absent or unparsable.
    """
    if not start_timestamp:
        return None
    try:
        from datetime import datetime, timezone

        start = datetime.fromisoformat(start_timestamp.replace("Z", "+00:00"))
        if end_timestamp:
            end = datetime.fromisoformat(end_timestamp.replace("Z", "+00:00"))
        else:
            end = datetime.now(tz=timezone.utc)
        delta = (end - start).total_seconds()
        return round(max(delta, 0.0), 1)
    except (ValueError, TypeError):
        return None


def _derive_node_resource(node_type: str, node_data: dict) -> str | None:
    """Derive the resource string for a node's Line 2 card display (REQ-UI-035).

    Returns the resource portion of ``<type> · <resource>`` for the node card,
    or ``None`` when the type has no meaningful resource.
    """
    match current_node_type(node_type):
        # "script_with_context" was removed by REQ-PIPELINE-074; DAG snapshots of
        # runs recorded before that still carry it, and they stay displayable.
        case "script" | "script_with_context":
            return node_data.get("script") or None
        case "agent" | "workflow" | "agent_router":
            # `contract` is the canonical post-rename field; `skill` is the
            # pre-rename alias still present in older configs.
            return (
                node_data.get("contract")
                or node_data.get("skill")
                or node_data.get("prompt_file")
                or None
            )
        case "watch":
            condition = node_data.get("condition")
            if isinstance(condition, dict):
                return condition.get("type") or None
            return None
        case "pipeline":
            return node_data.get("pipeline") or None
        case "start":
            return node_data.get("run_lane") or None
        case "fan-out":
            if node_data.get("dynamic"):
                return "dynamic"
            items = node_data.get("items")
            if isinstance(items, list) and items:
                return ", ".join(str(i) for i in items)
            return None
        case _:
            return None


def _retry_max_attempts(config: dict | None, resolved_budget: dict | None = None) -> int | None:
    """Return a node's declared `retry.max_attempts`, or None without one.

    A budget declared as `{setting, offset}` (REQ-PIPELINE-145) has no number at registration
    time: it reads the run's recorded resolution (`resolved_budget`), and is None without one.

    REQ-EXTENSION-026 AC-001: `config` is the per-node blob `_build_node_config`
    already captured into the DAG snapshot at registration time (which includes
    `retry` verbatim), so this reads it back rather than re-parsing pipeline YAML.

    `bool` is excluded explicitly, because `isinstance(True, int)` is true in
    Python: without the exclusion, `max_attempts: true` reads back here as the
    attempt budget `1`. The engine rejects that value outright at startup
    validation (`engine.py::_validate_retry_config`), so the monitor must not
    present it as a legal budget -- a declaration the engine refuses to run has
    no max_attempts for the monitor to report.
    """
    if not isinstance(config, dict):
        return None
    retry = config.get("retry")
    if not isinstance(retry, dict):
        return None
    max_attempts = retry.get("max_attempts")
    if isinstance(max_attempts, dict):
        max_attempts = (resolved_budget or {}).get("max_attempts")
    if isinstance(max_attempts, bool) or not isinstance(max_attempts, int):
        return None
    return max_attempts


_SESSION_CHAIN_CONTEXTS = ("shared", "fork")


def _build_node_config(node_type: str, node_data: dict) -> dict:
    """Build the per-node configuration blob for the monitor detail panel.

    REQ-UI-036: the node detail panel's Configuration and Source sub-sections
    render type-specific config beyond the Line-2 resource string. Captured at
    registration into the DAG snapshot so the `runs.dag` request path never
    reads pipeline YAML from disk (same guarantee as the rest of the snapshot).
    Only meaningful keys are included so the client renders present fields
    without per-type null checks.
    """
    config: dict[str, object] = {}
    model = node_data.get("model")
    if isinstance(model, str) and model:
        config["model"] = model
    # REQ-PIPELINE-090: the session mode lets `runs.usage` tell a resumed
    # (shared/fork) invocation from the first invocation of a fresh session.
    context = node_data.get("context")
    if context in _SESSION_CHAIN_CONTEXTS:
        config["context"] = context
    condition = node_data.get("condition")
    if isinstance(condition, dict) and condition:
        config["condition"] = condition
    inputs = node_data.get("input")
    if isinstance(inputs, dict) and inputs:
        config["inputs"] = inputs
    outputs = node_data.get("outputs")
    if outputs is not None:
        config["outputs"] = outputs
    # Agent contract / skill file backing the node (Source sub-section).
    contract = node_data.get("contract") or node_data.get("skill")
    if isinstance(contract, str) and contract:
        config["contract"] = contract
    script = node_data.get("script")
    if isinstance(script, str) and script:
        config["script"] = script
    # A file-sourced agent (REQ-PIPELINE-074) names its prompt file; the Source
    # sub-section links it the way it links a script or contract file.
    prompt_file = node_data.get("prompt_file")
    if isinstance(prompt_file, str) and prompt_file:
        config["prompt_file"] = prompt_file
    # The deep audit reads the instruction files a node loads (REQ-PIPELINE-152).
    for field in ("instruction_files", "optional_instruction_files"):
        patterns = node_data.get(field)
        if isinstance(patterns, list) and patterns:
            config[field] = patterns
    pipeline_ref = node_data.get("pipeline")
    if isinstance(pipeline_ref, str) and pipeline_ref:
        config["pipeline"] = pipeline_ref
    # Inline-prompt agents (REQ-PIPELINE-036) carry a `prompt:` instead of a
    # contract file; the Source sub-section renders "(inline prompt)" for them
    # and the Configuration section shows the full prompt text read-only.
    prompt = node_data.get("prompt")
    if prompt:
        config["has_inline_prompt"] = True
        if isinstance(prompt, str):
            config["prompt"] = prompt
    # REQ-EXTENSION-026: a node's bounded-retry declaration, surfaced
    # verbatim so the detail panel can show its ceiling/re-entry point
    # alongside the per-attempt "attempt N of M" derived from node_runs.
    retry = node_data.get("retry")
    if isinstance(retry, dict) and retry:
        config["retry"] = retry
    return config


def read_watchdog_repair_reference(yaml_path: Path) -> str | None:
    """The ``<pack>:<id>`` repair pipeline a pipeline YAML's ``watchdog:`` block binds, or None.

    None when the file cannot be read, the block is absent or disabled, or it binds a skill
    instead of a pipeline (REQ-UI-116: only a pipeline binding starts a repair run).
    """
    try:
        import yaml

        raw = yaml.safe_load(yaml_path.read_text(encoding="utf-8"))
    except Exception:
        return None
    block = ((raw or {}).get("pipeline") or {}).get("watchdog") if isinstance(raw, dict) else None
    if not isinstance(block, dict) or not block.get("enabled", True):
        return None
    reference = str(block.get("pipeline") or "").strip()
    return reference or None


def _normalize_group_name(value: object) -> str | None:
    """The trimmed group name, or None for a value that is not a string or is blank."""
    return (value.strip() or None) if isinstance(value, str) else None


def read_pipeline_groups(yaml_path: Path, nodes: list[dict]) -> dict[str, dict]:
    """Map every group of a pipeline to ``{"parent": <name or None>}``.

    A group exists when one of *nodes* (from :func:`parse_pipeline_dag`), an entry of the
    ``groups:`` block or a ``parent:`` names it. Malformed values are ignored and a parent
    cycle is kept as written: startup validation refuses the run with the reason, and
    registration must not fail because of it.
    """
    try:
        import yaml

        raw = yaml.safe_load(yaml_path.read_text(encoding="utf-8"))
        declared = raw["pipeline"].get("groups")
    except Exception:
        declared = None
    groups: dict[str, dict] = {}
    for raw_name, entry in (declared if isinstance(declared, dict) else {}).items():
        name = _normalize_group_name(raw_name)
        if name is not None:
            parent = entry.get("parent") if isinstance(entry, dict) else None
            groups[name] = {"parent": _normalize_group_name(parent)}
    referenced = [group["parent"] for group in groups.values()]
    referenced.extend(node.get("group") for node in nodes)
    for name in referenced:
        if name is not None:
            groups.setdefault(name, {"parent": None})
    return groups


def _referenced_pipeline_dag(reference: str, workspace_root: Path, depth: int) -> dict | None:
    """Resolve a pipeline reference into ``{nodes, edges, sub_dags, groups}``, or None."""
    from .pack_resolution import resolve_pipeline_reference

    resolution = resolve_pipeline_reference(workspace_root, reference)
    if resolution is None:
        return None
    sub_nodes, sub_edges = parse_pipeline_dag(resolution.path, workspace_root=workspace_root)
    if not sub_nodes:
        return None
    return {
        "nodes": sub_nodes,
        "edges": sub_edges,
        "sub_dags": build_sub_dags(
            sub_nodes,
            workspace_root,
            depth + 1,
            repair_reference=read_watchdog_repair_reference(resolution.path),
        ),
        "groups": read_pipeline_groups(resolution.path, sub_nodes),
    }


def _callee_dag(node: dict, workspace_root: Path, depth: int) -> dict | None:
    """Resolve a pipeline node's callee into ``{nodes, edges, sub_dags, groups}``, or None."""
    reference = node["config"].get("pipeline")
    if not reference:
        return None
    return _referenced_pipeline_dag(reference, workspace_root, depth)


def build_sub_dags(
    nodes: list[dict],
    workspace_root: Path,
    _depth: int = 0,
    repair_reference: str | None = None,
) -> dict[str, dict]:
    """Resolve each ``pipeline`` node's callee DAG, keyed by node id (REQ-UI-113).

    ``repair_reference`` is the repair pipeline this level's ``watchdog:`` block binds, when
    it binds one (:func:`read_watchdog_repair_reference`); its DAG is embedded under
    :data:`REPAIR_DAG_KEY` so a repair run's scope resolves to it (REQ-UI-116).

    Recursion is capped at ``_MAX_SUB_DAG_DEPTH``. A callee that cannot be
    resolved or parsed is skipped and logged; it never affects its siblings or
    the parent's own nodes.
    """
    sub_dags: dict[str, dict] = {}
    if _depth >= _MAX_SUB_DAG_DEPTH:
        return sub_dags
    for node in nodes:
        if node.get("type") != "pipeline":
            continue
        try:
            callee = _callee_dag(node, workspace_root, _depth)
        except Exception:
            _logger.warning("could not embed callee DAG for node %r", node.get("id"), exc_info=True)
            continue
        if callee is not None:
            sub_dags[node["id"]] = callee
    if repair_reference:
        try:
            repair_dag = _referenced_pipeline_dag(repair_reference, workspace_root, _depth)
        except Exception:
            _logger.warning(
                "could not embed repair pipeline DAG %r", repair_reference, exc_info=True
            )
        else:
            if repair_dag is not None:
                sub_dags[REPAIR_DAG_KEY] = repair_dag
    return sub_dags


def resolve_prefab_node_safely(
    workspace_root: Path | None, node_id: str, node_data: dict
) -> dict | None:
    """Resolve a ``prefab:`` node instance into its merged node dict, or None.

    Reuses the engine's resolver so what the snapshot shows is what runs. Any
    resolution failure (missing pack, malformed reference, unreadable file)
    yields None: startup validation reports the broken reference at run time,
    and registration or a pipeline read must never fail because of it.
    """
    if workspace_root is None or "prefab" not in node_data:
        return None
    try:
        from artalized_pipeline.engine import resolve_prefab_node

        return resolve_prefab_node(workspace_root, node_id, node_data)
    except Exception:
        _logger.debug("could not resolve prefab for node %r", node_id, exc_info=True)
        return None


def prefab_types_for(yaml_text: str, workspace_root: Path) -> dict[str, str]:
    """Map each resolvable prefab node id in *yaml_text* to its resolved ``type``.

    Unresolvable prefab nodes are absent from the map; a YAML error yields ``{}``.
    """
    prefab_types: dict[str, str] = {}
    try:
        import yaml

        raw = yaml.safe_load(yaml_text)
        pipeline_cfg = raw.get("pipeline") if isinstance(raw, dict) else None
        nodes_map = pipeline_cfg.get("nodes") if isinstance(pipeline_cfg, dict) else None
        if isinstance(nodes_map, dict):
            for node_id, node_data in nodes_map.items():
                if not isinstance(node_data, dict):
                    continue
                merged = resolve_prefab_node_safely(workspace_root, str(node_id), node_data)
                if merged is not None and merged.get("type"):
                    prefab_types[str(node_id)] = str(merged["type"])
    except Exception:
        _logger.debug("could not compute prefab types", exc_info=True)
    return prefab_types


def _input_entry_reference(entry: Any) -> tuple[str, str | None] | None:
    """The reference text and ``when:`` gate of one ``input:`` map entry, or None.

    An entry is a plain string, or the object form ``{from:, when:, required:}`` whose
    ``from:`` the engine folds into the node's input map.
    """
    if isinstance(entry, str):
        return entry, None
    if not isinstance(entry, dict) or not isinstance(entry.get("from"), str):
        return None
    when = entry.get("when")
    return entry["from"], str(when) if when is not None else None


def _referenced_upstreams(text: str) -> list[str]:
    """The node ids of every ``${nodes.<id>.<key>}`` reference in *text*, in scan order."""
    return [upstream_id for upstream_id, _ in _extract_node_refs({"text": text})]


def _ordering_upstreams(data: dict) -> list[tuple[str, str | None]]:
    """``(upstream id, when gate)`` for each reference the engine orders a node on.

    Mirrors the engine's ``_build_adjacency``: the ``input:`` map (a conditional entry's
    ``from:`` included), ``additional_context``, an agent node's inline ``prompt`` and a
    merge node's ``converge:``. The engine ignores the last two on every other node type.
    """
    node_type = data.get("type")
    upstreams: list[tuple[str, str | None]] = []
    input_map = data.get("input")
    if isinstance(input_map, dict):
        for entry in input_map.values():
            reference = _input_entry_reference(entry)
            if reference is not None:
                text, when = reference
                upstreams.extend((upstream_id, when) for upstream_id in _referenced_upstreams(text))
    text_fields = ["additional_context"]
    if node_type == "agent":
        text_fields.append("prompt")
    for field in text_fields:
        if isinstance(data.get(field), str):
            upstreams.extend(
                (upstream_id, None) for upstream_id in _referenced_upstreams(data[field])
            )
    converge = data.get("converge")
    if node_type == "merge" and isinstance(converge, list):
        for entry in converge:
            if isinstance(entry, str) and "." in entry:
                upstreams.append((entry.split(".")[0].strip(), None))
    return upstreams


def _pipeline_inputs_upstreams(data: dict) -> list[tuple[str, str | None]]:
    """``(upstream id, None)`` for each node a ``type: pipeline`` node's ``inputs:`` map reads.

    The engine resolves ``inputs:`` only when it calls the pipeline and does not order on
    it, but it is a data dependency the run monitor draws all the same.
    """
    inputs_map = data.get("inputs")
    if data.get("type") != "pipeline" or not isinstance(inputs_map, dict):
        return []
    return [
        (upstream_id, None)
        for value in inputs_map.values()
        if isinstance(value, str)
        for upstream_id in _referenced_upstreams(value)
    ]


def _forward_edges(node_id: str, data: dict, known_nodes: Mapping[str, Any]) -> list[dict]:
    """One edge into *node_id* per upstream node, in first-reference order.

    The edge is ``conditional`` and carries the first ``when:`` in declaration order when
    any ``input:`` entry reading that upstream declares one, and ``data`` otherwise. Self
    references and references to nodes the pipeline does not declare draw nothing.
    """
    gate_by_upstream: dict[str, str | None] = {}
    for upstream_id, when in _ordering_upstreams(data) + _pipeline_inputs_upstreams(data):
        if upstream_id == node_id or upstream_id not in known_nodes:
            continue
        if gate_by_upstream.get(upstream_id) is None:
            gate_by_upstream[upstream_id] = when
    edges = []
    for upstream_id, when in gate_by_upstream.items():
        edge: dict = {"source": upstream_id, "target": node_id, "kind": EDGE_KIND_DATA}
        if when is not None:
            edge["kind"] = EDGE_KIND_CONDITIONAL
            edge["when"] = when
        edges.append(edge)
    return edges


def _retry_edge(node_id: str, data: dict, known_nodes: Mapping[str, Any]) -> dict | None:
    """The back-edge of a node's ``retry:`` loop to its ``retry.from`` node, or None.

    ``max_attempts`` is carried as declared: an integer, or a ``{setting, offset}`` mapping
    whose resolved value is the run's ``retry_budgets`` entry.
    """
    retry = data.get("retry")
    if not isinstance(retry, dict):
        return None
    re_entry = retry.get("from")
    if not isinstance(re_entry, str) or re_entry.strip() not in known_nodes:
        return None
    return {
        "source": node_id,
        "target": re_entry.strip(),
        "kind": EDGE_KIND_RETRY,
        "max_attempts": retry.get("max_attempts"),
    }


def parse_pipeline_dag(
    yaml_path: Path, workspace_root: Path | None = None
) -> tuple[list[dict], list[dict]]:
    """Extract nodes and edges from a pipeline YAML file.

    A node carrying ``prefab:`` is resolved through the engine when
    *workspace_root* is given, so its type, label, resource and config come from
    the merged definition; when it cannot be resolved the node keeps type
    ``prefab``.

    Returns a ``(nodes, edges)`` tuple where:
    - ``nodes``: list of ``{id: str, type: str, name: str, resource: str|None,
      group: str|None}``
    - ``edges``: list of ``{source: str, target: str, kind: str}`` (see
      :func:`_forward_edges` and :func:`_retry_edge`)

    A node's forward edges come from every upstream the engine orders it after,
    plus the nodes a ``type: pipeline`` node's ``inputs:`` map reads; its
    ``retry:`` adds one back-edge. A node built from a prefab is read from its
    merged definition, as the engine reads it.

    Callee DAGs of ``type: pipeline`` nodes are resolved separately by
    :func:`build_sub_dags`.

    Returns ``([], [])`` on any parse error so pipeline registration
    succeeds even when the YAML has not been created yet.
    """
    try:
        import yaml  # pyyaml; imported lazily to keep module importable even if

        content = yaml_path.read_text(encoding="utf-8")
        raw = yaml.safe_load(content)
        cfg = (raw or {}).get("pipeline", {}) or {}
        nodes_map: dict = cfg.get("nodes") or {}
        if not isinstance(nodes_map, dict):
            return [], []

        nodes = []
        resolved_nodes: dict[str, dict] = {}
        for node_id, node_data in nodes_map.items():
            if not (isinstance(node_data, dict) or node_data is None):
                continue
            data: dict = node_data or {}
            merged = resolve_prefab_node_safely(workspace_root, str(node_id), data)
            if merged is not None:
                data = merged
            resolved_nodes[node_id] = data
            default_type = "prefab" if "prefab" in data else "workflow"
            node_type = str(data.get("type", default_type))
            nodes.append(
                {
                    "id": node_id,
                    "type": node_type,
                    # REQ-UI-058 bug-002: prefer the configured `label:` over a
                    # generic positional `name:` placeholder ("Script #2") that
                    # editor / snapshot writers auto-inject alongside the label.
                    "name": resolve_node_display_name(data, node_id),
                    "resource": _derive_node_resource(node_type, data),
                    "group": _normalize_group_name(data.get("group")),
                    # REQ-UI-053: interactive nodes (type: script/agent with
                    # interactive: true) drive dialogue via human_input and never
                    # produce an upstream draft.  The UI suppresses the draft panel
                    # and removes draft-gated Accept for these nodes.
                    "interactive": bool(data.get("interactive", False)),
                    # REQ-UI-036: type-specific configuration for the detail panel's
                    # Configuration and Source sub-sections.
                    "config": _build_node_config(node_type, data),
                }
            )

        edges: list[dict] = []
        for node_id, data in resolved_nodes.items():
            edges.extend(_forward_edges(node_id, data, resolved_nodes))
            retry_edge = _retry_edge(node_id, data, resolved_nodes)
            if retry_edge is not None:
                edges.append(retry_edge)

        return nodes, edges
    except Exception:
        return [], []
