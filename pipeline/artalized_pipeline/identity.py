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

"""Pipeline branch and run identity model.

Implements the persistence contract defined by REQ-PIPELINE-008: the
three-level identity (pipeline -> branch -> run) plus node run records,
with UUIDv7 primary keys, ISO 8601 UTC timestamps, atomic per-branch run
numbering, state-machine enforcement, and `parent_run_id` lineage across
mid-pipeline `watch` handoffs.

Engine wire-up (start/watch node activation) is owned by
REQ-PIPELINE-006 and REQ-PIPELINE-007; this module delivers the data
contract only. The API is deliberately shaped around activation calls
the engine will make once those requirements land.
"""

import json
import re
import sqlite3
import sys
import threading
from collections.abc import Callable, Mapping, Sequence
from enum import Enum
from pathlib import Path
from typing import Any, NamedTuple

from artalized_pipeline.cache_lapse import CacheLapse
from artalized_pipeline.concurrency_key import ConcurrencyKeyHeld
from artalized_pipeline.failure_reason import FAILED_NODE_ORDER_BY
from artalized_pipeline.history_blobs import (
    blob_root_for,
    ensure_blob_refs_table,
    record_blob_reference,
    resolve_blob_fields,
    store_if_large,
)
from artalized_pipeline.history_config import load_history_settings_or_defaults
from artalized_pipeline.ids import (
    new_batch_job_id,
    new_branch_id,
    new_node_run_id,
    new_output_chunk_id,
    new_run_id,
    new_usage_id,
)
from artalized_pipeline.replay_snapshot import (
    SnapshotSeed,
    capture_parts,
    ensure_snapshot_table,
)
from artalized_pipeline.run_chain import earlier_attempts
from artalized_pipeline.timestamps import now_iso8601
from artalized_pipeline.usage_rollup import query_call_node_usage

# arch-003: how long a writer waits for the SQLite WAL lock before raising
# sqlite3.OperationalError ("database is locked"), matching the convention
# already used by pipeline/artalized_pipeline/state.py and server/artalized_server/store.py -- all three
# write to the same physical state.db file (bug-023).
_BUSY_TIMEOUT_SECONDS = 30.0


# ---------------------------------------------------------------------------
# Exceptions
# ---------------------------------------------------------------------------


class InvalidStateTransition(ValueError):
    """Raised when a run or node run transition violates the state machine."""


class EntityNotFound(LookupError):
    """Raised when a referenced branch, run, or node run does not exist."""


# ---------------------------------------------------------------------------
# Enums (REQ-PIPELINE-008 Resolved Design Decisions D4, D5)
# ---------------------------------------------------------------------------


class RunStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    PAUSED = "paused"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"
    # REQ-PIPELINE-112: every node ran without an error, but the node the
    # pipeline declares as deciding delivery reported that the work did not
    # meet its bar. Terminal, and distinct from `completed` (delivered) and
    # `failed` (a node errored). Reachable only from `running`.
    INCOMPLETE = "incomplete"
    # REQ-PIPELINE-131: every runnable node of the run is waiting on a Message
    # Batches job. The run holds no worker and no lane slot; it leaves `waiting`
    # when a job ends (back to `running`), or when it is cancelled or fails.
    WAITING = "waiting"


class RunFailureKind(str, Enum):
    """Machine-readable classification of why a run reached `failed`.

    REQ-PIPELINE-056 AC-003: the failure message alone forces consumers to
    string-match to tell a pipeline that refused to start from one whose node
    failed at runtime. The classification is recorded alongside the message so
    they do not have to.
    """

    # The engine refused to start: startup validation rejected the config.
    CONFIGURATION_ERROR = "configuration_error"
    # A node failed during execution; the message names the node and its reason.
    NODE_FAILURE = "node_failure"
    # The runner killed the run for exceeding its execution time budget. No node
    # reported a failure, so this is deliberately distinct from NODE_FAILURE.
    TIMEOUT = "timeout"
    # A genuine subprocess crash that produced no captured reason (AC-002).
    SUBPROCESS_DIED = "subprocess_died"
    # REQ-PIPELINE-112: the pipeline's deciding node reported a failing
    # verdict. Recorded on a running run by the engine; the supervisor's
    # `completed` write then settles the run as `incomplete`.
    VERDICT_FAILED = "verdict_failed"
    # REQ-PIPELINE-126 AC-004: a node ended the run `halted` -- a deliberate stop
    # that delivers nothing. Recorded on a running run by the engine; the
    # supervisor's `completed` write then settles the run as `incomplete`.
    HALTED = "halted"


class NodeRunStatus(str, Enum):
    RUNNING = "running"
    HITL_NEEDED = "hitl_needed"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"
    # REQ-PIPELINE-021: a node whose ``when`` gate evaluated falsy, or a
    # transitive downstream descendant of such a node. A skipped node never
    # enters ``running`` -- its row is created directly in this terminal state
    # (no handler is invoked) via ``create_skipped_node_run``.
    SKIPPED = "skipped"
    # A distinct, debug-mode suspension: the node's OS subprocess is frozen
    # via SIGSTOP by an external pause_node request. Unlike HITL_NEEDED (a
    # node awaiting a human response, driven by the engine's own dialog
    # channel), PAUSED is driven entirely by the server -- the engine never
    # transitions a node run into or out of this state itself, it only keeps
    # awaiting the (now frozen) subprocess exactly as it would for any slow
    # extension.
    PAUSED = "paused"
    # REQ-UI-114: the node already failed and an Agent Watchdog recovery cycle
    # is working on it. Unlike PAUSED this state is engine-owned: the engine
    # writes it (with the recovery attempt counter) before each recovery cycle
    # via `record_node_run_recovery`, and the single terminal write that ends
    # the recovery (`completed` or `failed`) replaces it.
    RECOVERING = "recovering"
    # REQ-PIPELINE-131: the node's request is submitted to a Message Batches job
    # and the engine has parked it. Non-terminal and server-owned like PAUSED: a
    # restart leaves it untouched, because the job keeps running at the provider.
    WAITING_FOR_BATCH = "waiting_for_batch"


class TriggerSource(str, Enum):
    API = "api"
    SCHEDULER = "scheduler"
    WATCH_EVENT = "watch_event"
    EDGE = "edge"


class OnCapReached(str, Enum):
    # REQ-PIPELINE-006 owns the policy semantics; the CHECK constraint
    # below enumerates the values this requirement recognises today.
    # Future policies extend both this enum and the schema CHECK.
    QUEUE = "queue"
    DROP = "drop"
    CANCEL_OLDEST = "cancel_oldest"


_TERMINAL_RUN_STATUSES: frozenset[RunStatus] = frozenset(
    {
        RunStatus.COMPLETED,
        RunStatus.FAILED,
        RunStatus.CANCELLED,
        RunStatus.INCOMPLETE,
    }
)


_TERMINAL_NODE_RUN_STATUSES: frozenset[NodeRunStatus] = frozenset(
    {
        NodeRunStatus.COMPLETED,
        NodeRunStatus.FAILED,
        NodeRunStatus.CANCELLED,
        NodeRunStatus.SKIPPED,
    }
)

_NON_TERMINAL_NODE_RUN_STATUSES: frozenset[NodeRunStatus] = frozenset(
    {
        NodeRunStatus.RUNNING,
        NodeRunStatus.HITL_NEEDED,
        NodeRunStatus.PAUSED,
        NodeRunStatus.RECOVERING,
    }
)

# REQ-UI-114: the binding kinds a recovery cycle can run under, mirroring
# `WatchdogConfig` (a `skill` binding, or a bound repair `pipeline`).
RECOVERY_BINDINGS: frozenset[str] = frozenset({"skill", "pipeline"})


# State machine per AC-003.
_VALID_RUN_TRANSITIONS: dict[RunStatus, frozenset[RunStatus]] = {
    RunStatus.PENDING: frozenset({RunStatus.RUNNING, RunStatus.CANCELLED}),
    RunStatus.RUNNING: frozenset(
        {
            RunStatus.PAUSED,
            RunStatus.WAITING,
            RunStatus.COMPLETED,
            RunStatus.FAILED,
            RunStatus.CANCELLED,
            RunStatus.INCOMPLETE,
        }
    ),
    RunStatus.PAUSED: frozenset({RunStatus.RUNNING, RunStatus.CANCELLED}),
    RunStatus.WAITING: frozenset({RunStatus.RUNNING, RunStatus.CANCELLED, RunStatus.FAILED}),
    RunStatus.COMPLETED: frozenset(),
    RunStatus.FAILED: frozenset(),
    RunStatus.CANCELLED: frozenset(),
    RunStatus.INCOMPLETE: frozenset(),
}


# Node-run state machine (REQ-PIPELINE-008 D5 / REQ-PIPELINE-027 AC-004):
# no `pending`, no `blocked` -- absence of a row still represents "not
# executed". HITL_NEEDED is a legitimate non-terminal state for interactive
# nodes paused awaiting a human response. SKIPPED (REQ-PIPELINE-021) is a
# terminal state reached at row creation, never via a transition, so it has no
# inbound edges here -- a skipped node never ran and so was never RUNNING.
# PAUSED (REQ-PIPELINE-073) is written only by the server, via its own
# unconstrained SQL UPDATE rather than through this method -- the entries
# below exist so the model stays complete and internally consistent (and so
# any future engine-side code that validates against this table sees a
# correct picture), not because the engine itself ever performs these
# transitions. PAUSED -> COMPLETED and PAUSED -> FAILED are the exception: a
# step can end just before the pause stops its process, and its result counts.
# RECOVERING (REQ-UI-114) is entered only from RUNNING, when the first Agent
# Watchdog recovery cycle for a failed node starts, and leaves only for a
# terminal state: it cannot be paused, and a recovered node reaches COMPLETED
# through the single `recovering -> completed` transition.
# HITL_NEEDED -> CANCELLED (REQ-PIPELINE-138) ends a concurrent fan-out branch
# that is parked on a gate or dialogue when a sibling fails under fail_fast.
# WAITING_FOR_BATCH (REQ-PIPELINE-131) is entered from RUNNING when the engine
# parks a batch node; it leaves for RUNNING when the run resumes and re-enters the
# node to read its result, or for a terminal state when the job's outcome is
# recorded or the run is cancelled.
_VALID_NODE_RUN_TRANSITIONS: dict[NodeRunStatus, frozenset[NodeRunStatus]] = {
    NodeRunStatus.RUNNING: frozenset(
        {
            NodeRunStatus.HITL_NEEDED,
            NodeRunStatus.PAUSED,
            NodeRunStatus.RECOVERING,
            NodeRunStatus.WAITING_FOR_BATCH,
            NodeRunStatus.COMPLETED,
            NodeRunStatus.FAILED,
            NodeRunStatus.CANCELLED,
        }
    ),
    NodeRunStatus.WAITING_FOR_BATCH: frozenset(
        {
            NodeRunStatus.RUNNING,
            NodeRunStatus.COMPLETED,
            NodeRunStatus.FAILED,
            NodeRunStatus.CANCELLED,
        }
    ),
    NodeRunStatus.RECOVERING: frozenset(
        {
            NodeRunStatus.COMPLETED,
            NodeRunStatus.FAILED,
            NodeRunStatus.CANCELLED,
        }
    ),
    NodeRunStatus.HITL_NEEDED: frozenset({NodeRunStatus.RUNNING, NodeRunStatus.CANCELLED}),
    NodeRunStatus.PAUSED: frozenset(
        {
            NodeRunStatus.RUNNING,
            NodeRunStatus.COMPLETED,
            NodeRunStatus.FAILED,
            NodeRunStatus.CANCELLED,
        }
    ),
    NodeRunStatus.COMPLETED: frozenset(),
    NodeRunStatus.FAILED: frozenset(),
    NodeRunStatus.CANCELLED: frozenset(),
    NodeRunStatus.SKIPPED: frozenset(),
}


# ---------------------------------------------------------------------------
# Failure message sanitization (bug-006)
# ---------------------------------------------------------------------------
#
# This block is a byte-for-byte duplicate of `server/src/runner.py`'s
# `_sanitize_failure_message` (+ `_SECRET_PATTERN` / `_redact_secret_match` /
# `_MAX_FAILURE_MESSAGE_LEN` / `_TRUNCATION_MARKER`). It cannot be imported
# instead of duplicated: `pipeline/src` and `server/src` are separate
# deployable packages that both use the top-level `src` namespace, so a
# cross-package `from server.src...` import collides in the deployed venv
# (see `server/src/api.py:_scan_binding_profiles` for the same constraint
# and the established duplication convention).
#
# `transition_node_run` below is the single choke point every
# `node_runs.failure_reason` write passes through -- the three
# `pipeline/src/engine.py` call sites (nested PIPELINE-type node failure,
# script/agent node execution failure, output-validation failure) all call
# `str(exc)`/`error_detail` straight into this method with no sanitization
# of their own. Applying the sanitizer here, before the COALESCE write,
# guarantees every current and future caller is covered by construction
# with no per-call-site opt-in required. The server's own sanitized
# `fail_node_runs_for_run` path writes directly via SQL (not through this
# method) so it is unaffected; re-sanitizing an already-redacted/truncated
# message here is idempotent (redacted fragments no longer match the
# secret pattern, and an already-bounded message is left untouched by the
# length check).
#
# Keep any change to the redaction/truncation behaviour in sync between
# both copies.
_MAX_FAILURE_MESSAGE_LEN = 4000

_TRUNCATION_MARKER = "... [truncated]"

_SECRET_PATTERN = re.compile(
    r"(?i)"
    r"(?:"
    r"(?P<auth_key>[a-z0-9_]*authorization[a-z0-9_]*)(?P<auth_sep>\s*[:=]\s*)(?P<auth_val>.+)"
    r"|"
    r"(?P<key>[a-z0-9_]*(?:api[_-]?key|token|secret|password|passwd"
    r"|credential)[a-z0-9_]*)(?P<sep>\s*[:=]\s*)(?P<val>\S+)"
    r")"
)


def _redact_secret_match(match: re.Match[str]) -> str:
    """Rebuild a `_SECRET_PATTERN` match with its value replaced by `<redacted>`.

    Mirrors `server/src/runner.py:_redact_secret_match` -- see the module-level
    comment above for why this is duplicated rather than imported.
    """
    if match.group("auth_key") is not None:
        return f"{match.group('auth_key')}{match.group('auth_sep')}<redacted>"
    return f"{match.group('key')}{match.group('sep')}<redacted>"


def _sanitize_failure_message(message: str) -> str:
    """Redact secret-shaped fragments and cap `message` to a bounded length.

    Mirrors `server/src/runner.py:_sanitize_failure_message` -- see the
    module-level comment above for why this is duplicated rather than
    imported.
    """
    redacted = _SECRET_PATTERN.sub(_redact_secret_match, message)
    if len(redacted) <= _MAX_FAILURE_MESSAGE_LEN:
        return redacted
    keep = _MAX_FAILURE_MESSAGE_LEN - len(_TRUNCATION_MARKER)
    return redacted[:keep] + _TRUNCATION_MARKER


# The serialized entry-plan record of a run is capped like a failure reason, per
# text, and as a whole: a run row is read by every monitor, so a probe's evidence
# cannot grow it without bound (REQ-PIPELINE-136 AC-008).
_MAX_ENTRY_PLAN_RECORD_LEN = 65536


def _redact_entry_plan_value(value: Any) -> Any:
    if isinstance(value, str):
        # Cut before redacting: the redaction pattern is not meant for megabyte texts.
        return _sanitize_failure_message(value[: _MAX_FAILURE_MESSAGE_LEN + 1])
    if isinstance(value, Mapping):
        return {str(key): _redact_entry_plan_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_redact_entry_plan_value(item) for item in value]
    return value


def encode_entry_plan_record(record: Mapping[str, Any]) -> str:
    """Serialize an entry-plan record for display, every text redacted and capped.

    This is the audit and display copy only: the plan the engine executes is kept
    unredacted by `encode_executable_entry_plan` in its own column. A record whose
    JSON still exceeds the cap is replaced by one that keeps the plan's nodes and
    says it was truncated; the cut is structural, never a slice of the JSON text,
    so the stored value always decodes.
    """
    redacted = _redact_entry_plan_value(record)
    encoded = json.dumps(redacted, sort_keys=True)
    if len(encoded) > _MAX_ENTRY_PLAN_RECORD_LEN:
        slim = {
            key: value
            for key, value in redacted.items()
            if key not in ("probe_result", "probe_results", "decisions", "plan")
        }
        slim["truncated"] = True
        slim["decisions"] = [
            {name: entry.get(name) for name in ("node_id", "decision", "origin", "reason")}
            for entry in redacted.get("decisions") or ()
        ]
        slim["plan"] = {
            "entry_nodes": (redacted.get("plan") or {}).get("entry_nodes", []),
            "origin": (redacted.get("plan") or {}).get("origin"),
        }
        encoded = json.dumps(slim, sort_keys=True)
        if len(encoded) > _MAX_ENTRY_PLAN_RECORD_LEN:
            encoded = json.dumps({"truncated": True, "plan": slim["plan"]}, sort_keys=True)
    return encoded


def encode_executable_entry_plan(record: Mapping[str, Any]) -> str | None:
    """Serialize the plan of *record* exactly as the engine executes it.

    Unredacted and uncapped: the values an entry plan supplies for the nodes it
    assumes are what downstream nodes read, so they must be the ones the validator
    approved. The column is never projected onto a run summary, a listing or a
    broadcast (REQ-PIPELINE-136 AC-008).
    """
    plan = record.get("plan")
    return json.dumps(plan, sort_keys=True) if plan else None


# ---------------------------------------------------------------------------
# Store
# ---------------------------------------------------------------------------


_SCHEMA_DDL: str = """
    PRAGMA journal_mode = WAL;

    CREATE TABLE IF NOT EXISTS branches (
        id                  TEXT PRIMARY KEY,
        pipeline_id         TEXT NOT NULL,
        branch_name         TEXT NOT NULL,
        max_concurrent_runs INTEGER NOT NULL CHECK (max_concurrent_runs > 0),
        on_cap_reached      TEXT NOT NULL CHECK (on_cap_reached IN ('queue', 'drop', 'cancel_oldest')),
        created_at          TEXT NOT NULL,
        UNIQUE (pipeline_id, branch_name)
    );

    CREATE INDEX IF NOT EXISTS idx_branches_pipeline ON branches (pipeline_id);

    CREATE TABLE IF NOT EXISTS runs (
        id               TEXT PRIMARY KEY,
        pipeline_id      TEXT NOT NULL,
        branch_id        TEXT NOT NULL REFERENCES branches (id),
        run_number       INTEGER NOT NULL,
        trigger_source   TEXT NOT NULL CHECK (
            trigger_source IN ('api', 'scheduler', 'watch_event', 'edge')
        ),
        trigger_metadata TEXT,
        dag_snapshot_id  TEXT NOT NULL,
        parent_run_id    TEXT REFERENCES runs (id),
        status           TEXT NOT NULL CHECK (
            status IN ('pending', 'running', 'paused', 'completed', 'failed', 'cancelled', 'incomplete', 'waiting')
        ),
        start_timestamp  TEXT NOT NULL,
        end_timestamp    TEXT,
        failure_reason   TEXT,
        failure_kind     TEXT,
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

    CREATE INDEX IF NOT EXISTS idx_runs_branch ON runs (branch_id);
    CREATE INDEX IF NOT EXISTS idx_runs_pipeline ON runs (pipeline_id);
    CREATE INDEX IF NOT EXISTS idx_runs_parent ON runs (parent_run_id);
    CREATE INDEX IF NOT EXISTS idx_runs_status ON runs (status);
    CREATE INDEX IF NOT EXISTS idx_runs_start_ts ON runs (start_timestamp);

    CREATE TABLE IF NOT EXISTS node_runs (
        id              TEXT PRIMARY KEY,
        run_id          TEXT NOT NULL REFERENCES runs (id),
        node_id         TEXT NOT NULL,
        short_id        TEXT,
        status          TEXT NOT NULL CHECK (
            status IN ('running', 'hitl_needed', 'completed', 'failed', 'cancelled', 'skipped', 'paused', 'recovering', 'waiting_for_batch')
        ),
        start_timestamp TEXT NOT NULL,
        end_timestamp   TEXT,
        failure_reason  TEXT,
        output          TEXT,
        output_detail   TEXT,
        variable_scope  TEXT,
        failure_diagnostic TEXT,
        pack_revision   TEXT,
        pid             INTEGER,
        attempt         INTEGER NOT NULL DEFAULT 1,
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
        prompt_resolution           TEXT,
        workspace_root              TEXT,
        workspace_files_changed     INTEGER,
        workspace_commits_made      INTEGER,
        workspace_change_attribution TEXT
    );

    -- REQ-PIPELINE-131: one Message Batches job per batch node of a run. Every
    -- branch invocation of the node shares the job; `node_runs.batch_job_id`
    -- links each request's node run, whose id is the request's custom_id.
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

    CREATE INDEX IF NOT EXISTS idx_node_runs_run ON node_runs (run_id);
    CREATE INDEX IF NOT EXISTS idx_node_runs_status ON node_runs (status);

    CREATE TABLE IF NOT EXISTS node_run_output_chunks (
        id           TEXT PRIMARY KEY,
        node_run_id  TEXT NOT NULL REFERENCES node_runs (id),
        run_id       TEXT NOT NULL REFERENCES runs (id),
        seq          INTEGER NOT NULL,
        stream       TEXT NOT NULL CHECK (stream IN ('stdout', 'stderr', 'headline')),
        content      TEXT NOT NULL,
        created_at   TEXT NOT NULL,
        UNIQUE (node_run_id, seq)
    );

    CREATE INDEX IF NOT EXISTS idx_output_chunks_node_run
        ON node_run_output_chunks (node_run_id, seq);
    CREATE INDEX IF NOT EXISTS idx_output_chunks_run
        ON node_run_output_chunks (run_id, seq);

    -- REQ-PIPELINE-073: debug-mode pause/restart state. Declared here per the
    -- two-writer convention (see the failure-reason migration comment below)
    -- so an engine-first DB already has the table -- but the engine itself
    -- never reads or writes a row in it; ``pause_node`` / `inspect_paused_node`
    -- / `patch_and_resume` are entirely server-owned operations that act on
    -- the node's OS pid directly. ``schema_version`` is this record shape's
    -- own version, independent of the platform release version, so future
    -- pause-state schema changes are self-describing (AC-005).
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

    -- REQ-PLATFORM-030: Autonomous Pipeline Monitor pending-patch queue for a
    -- not-yet-started TARGET node (autonomous mode). Declared here per the
    -- two-writer convention (mirrored in `server/artalized_server/run_monitor.py`)
    -- so a server-first DB already has the table before the engine ever reads
    -- it. Writer: the server's `propose_or_apply_node_amendment` MCP tool
    -- handler. Reader+deleter: this package's own `run_pipeline` dispatch
    -- loop, which consumes (reads then deletes) at most one row per
    -- `(run_id, node_id)` immediately before executing that node -- unlike
    -- `paused_nodes`, the engine DOES read this table, because it is the
    -- mechanism by which "patched immediately before execution" takes
    -- effect for a node the engine has not dispatched yet.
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

    -- REQ-PIPELINE-082: append-only invocation ledger. One row per AI-tool
    -- invocation attempt within a node run (a node run may retry, so several
    -- rows can share `node_run_id` with distinct `attempt_number`). This is
    -- the single source of truth for usage; `node_runs.usage_*` columns
    -- (REQ-PIPELINE-076) become a derived cache recomputed from this table
    -- by `refresh_node_run_usage_cache`. `usage_reported` distinguishes "the
    -- AI tool reported no usage at all" (0, all token columns NULL) from "it
    -- reported and the true value happened to be zero" (1, token columns
    -- hold measured integers, possibly 0) per AC-002. The `toplevel_*`
    -- columns hold the run's own top-level usage figures (when the
    -- invocation kind surfaces them) purely as a cross-check value; they are
    -- never summed into aggregates. Mirrors the same schema in
    -- `server/artalized_server/run_monitor.py` per the two-writer convention.
    -- 'script_with_context_node' is no longer written (REQ-PIPELINE-074 removed
    -- that node type); it stays allowed because rows of old runs carry it. The
    -- same holds for 'logic_node', written as 'agent_router_node' since
    -- REQ-PIPELINE-132.
    CREATE TABLE IF NOT EXISTS node_run_usage (
        id                          TEXT PRIMARY KEY,
        run_id                      TEXT NOT NULL REFERENCES runs (id),
        node_run_id                 TEXT NOT NULL REFERENCES node_runs (id),
        node_id                     TEXT NOT NULL,
        attempt_number              INTEGER NOT NULL,
        invocation_kind             TEXT NOT NULL CHECK (
            invocation_kind IN (
                'agent_node', 'agent_router_node', 'logic_node', 'script_with_context_node',
                'output_schema_retry', 'review_reject_rerun',
                'watchdog_recovery'
            )
        ),
        outcome_status              TEXT NOT NULL,
        usage_reported               INTEGER NOT NULL CHECK (usage_reported IN (0, 1)),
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

    -- Append-only guarantee (AC-001): the ledger is written once per
    -- invocation and never revised. Any attempted UPDATE aborts the
    -- statement outright rather than silently allowing a rewrite of
    -- history.
    CREATE TRIGGER IF NOT EXISTS trg_node_run_usage_append_only
    BEFORE UPDATE ON node_run_usage
    BEGIN
        SELECT RAISE(ABORT, 'node_run_usage is append-only; updates are not permitted');
    END;

    -- REQ-PIPELINE-090: per-turn interaction ledger (one row per agent turn of an
    -- invocation attempt). Mirrored in `server/artalized_server/run_monitor.py`.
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

    -- REQ-PLATFORM-062: offered-context report per invocation attempt. Mirrored in
    -- `server/artalized_server/run_monitor.py`; NULL columns mean "unknown".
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

    -- REQ-PIPELINE-111: redacted invocation transcript per ledger row. Mirrored in
    -- `server/artalized_server/run_monitor.py`; large text is stored by blob reference.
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

    -- REQ-PIPELINE-101: message history of an in-process assistant session (the gemma backend),
    -- keyed by session id. Engine-only: the server never reads it, so it is not mirrored in
    -- `server/artalized_server/run_monitor.py`.
    CREATE TABLE IF NOT EXISTS assistant_session_messages (
        session_id TEXT NOT NULL,
        seq        INTEGER NOT NULL,
        role       TEXT NOT NULL,
        content    TEXT NOT NULL,
        PRIMARY KEY (session_id, seq)
    );
"""


def _migrate_failure_reason_columns(conn: sqlite3.Connection) -> None:
    """Add the `failure_reason` column to `runs` / `node_runs` when missing.

    REQ-SERVER-016 added the column to both tables. `CREATE TABLE IF NOT
    EXISTS` is a no-op against pre-existing databases, so DBs created by
    earlier artalized versions never receive the new column. Mirrors the
    same migration in `server/artalized_server/run_monitor.py` per the two-writer
    convention.
    """
    for table in ("runs", "node_runs"):
        columns = {row["name"] for row in conn.execute(f"PRAGMA table_info({table})")}
        if "failure_reason" not in columns:
            conn.execute(f"ALTER TABLE {table} ADD COLUMN failure_reason TEXT")


def _migrate_runs_failure_kind(conn: sqlite3.Connection) -> None:
    """Add the `failure_kind` column to `runs` when missing.

    REQ-PIPELINE-056 records a machine-readable classification alongside the
    failure message. `CREATE TABLE IF NOT EXISTS` is a no-op against
    pre-existing databases, so DBs created by earlier artalized versions never
    receive the new column. Mirrors the same migration in
    `server/artalized_server/run_monitor.py` per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    if "failure_kind" not in columns:
        conn.execute("ALTER TABLE runs ADD COLUMN failure_kind TEXT")


def _migrate_runs_validation_errors(conn: sqlite3.Connection) -> None:
    """Add the `validation_errors` column to `runs` when missing.

    REQ-PLATFORM-075 persists a startup refusal's structured issues (a JSON
    array of `{"reason", "remedy"}`) next to the joined `failure_reason`, so a
    consumer never has to parse the prose. Mirrors the same migration in
    `server/artalized_server/run_monitor.py` per the two-writer convention; an
    absent column reads as "no structured issues".
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    if "validation_errors" not in columns:
        conn.execute("ALTER TABLE runs ADD COLUMN validation_errors TEXT")


def _migrate_runs_invocation_context(conn: sqlite3.Connection) -> None:
    """Add the `invocation_context` column to `runs` when missing.

    REQ-CLI-018 attaches a versioned invocation-context contract to
    terminal-triggered runs (the caller's cwd / branch / worktree / repo root
    plus the server-resolved execution cwd). `CREATE TABLE IF NOT EXISTS` is a
    no-op against pre-existing databases, so DBs created by earlier artalized
    versions never receive the new column; an absent column reads as "no
    context". Mirrors the same migration in `server/artalized_server/run_monitor.py` per the
    two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    if "invocation_context" not in columns:
        conn.execute("ALTER TABLE runs ADD COLUMN invocation_context TEXT")


def _migrate_runs_result(conn: sqlite3.Connection) -> None:
    """Add the `result` column to `runs` when missing.

    The run result is the output of the result-marked node run(s) actually
    traversed (falling back to traversed sinks), resolved by the engine at run
    completion so clients render it without re-deriving the DAG traversal.
    `CREATE TABLE IF NOT EXISTS` is a no-op against pre-existing databases, so
    DBs created by earlier artalized versions never receive the new column; an
    absent value reads as "no result recorded". Mirrors the same migration in
    `server/artalized_server/run_monitor.py` per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    if "result" not in columns:
        conn.execute("ALTER TABLE runs ADD COLUMN result TEXT")


def _migrate_runs_run_level_controls(conn: sqlite3.Connection) -> None:
    """Add the `max_retries` and `timeout_seconds` columns to `runs` when missing.

    REQ-CLI-028 AC-002: the server records the run-level retry limit and compute
    timeout a trigger chose. The engine never writes them; it carries the columns
    so a database it creates matches the server's schema. Mirror of
    `server/artalized_server/run_monitor.py:_migrate_runs_run_level_controls`
    per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    if "max_retries" not in columns:
        conn.execute("ALTER TABLE runs ADD COLUMN max_retries INTEGER")
    if "timeout_seconds" not in columns:
        conn.execute("ALTER TABLE runs ADD COLUMN timeout_seconds INTEGER")


def _migrate_runs_audit_option(conn: sqlite3.Connection) -> None:
    """Add the `audit_option` column to `runs` when missing (REQ-PIPELINE-107).

    JSON of the option (scopes and agent sample) a run of the removed per-run
    audit was started with; NULL means it had none. The engine never reads or
    writes it; it carries the column so a database it creates matches the
    server's schema. Mirror of
    `server/artalized_server/run_monitor.py:_migrate_runs_audit_option` per the
    two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    if "audit_option" not in columns:
        conn.execute("ALTER TABLE runs ADD COLUMN audit_option TEXT")


def _migrate_runs_spend_cap(conn: sqlite3.Connection) -> None:
    """Add the `spend_cap_tokens` column to `runs` when missing (REQ-PIPELINE-152).

    The run-level cap on measured tokens the engine enforces before each agent
    session of a fan-out branch; NULL means no cap. Mirror of
    `server/artalized_server/run_monitor.py:_migrate_runs_spend_cap` per the
    two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    if "spend_cap_tokens" not in columns:
        conn.execute("ALTER TABLE runs ADD COLUMN spend_cap_tokens INTEGER")


def _migrate_runs_binding_profile(conn: sqlite3.Connection) -> None:
    """Add the `binding_profile` column to `runs` when missing.

    REQ-UI-064 AC-004: persists the binding profile a run was actually
    triggered with. `CREATE TABLE IF NOT EXISTS` is a no-op against
    pre-existing databases, so DBs created by earlier artalized versions never
    receive the new column; an absent value reads as unknown/absent rather
    than a wrong one. Mirrors the same migration in
    `server/artalized_server/run_monitor.py` per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    if "binding_profile" not in columns:
        conn.execute("ALTER TABLE runs ADD COLUMN binding_profile TEXT")


def _migrate_runs_applied_overlays(conn: sqlite3.Connection) -> None:
    """Add the `applied_overlays` column to `runs` when missing (REQ-PIPELINE-120).

    JSON list of the project overlays a run applied, one `{file, content_hash,
    changed_node_ids, pack, pipeline, field_changes}` entry per overlaid pipeline in the run tree
    (`field_changes` is the REQ-UI-119 per-node marker data; a row recorded before it has no such
    key); NULL means
    no overlay applied. Mirrors the same migration in
    `server/artalized_server/run_monitor.py` per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    if "applied_overlays" not in columns:
        conn.execute("ALTER TABLE runs ADD COLUMN applied_overlays TEXT")


def _migrate_runs_agent_context_sources(conn: sqlite3.Connection) -> None:
    """Add the `agent_context_sources` column to `runs` when missing (REQ-PIPELINE-124).

    JSON object `{pipeline id: {node id: {field: {value, level}}}}` of each
    isolated node's effective `context_sources` / `instruction_files` and the
    level each came from; NULL means none recorded. Mirrors the same migration
    in `server/artalized_server/run_monitor.py` per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    if "agent_context_sources" not in columns:
        conn.execute("ALTER TABLE runs ADD COLUMN agent_context_sources TEXT")


def _migrate_runs_resolved_config(conn: sqlite3.Connection) -> None:
    """Add the `resolved_config` column to `runs` when missing (REQ-PIPELINE-141).

    JSON object `{"sources": {pack: {setting id: workspace value}}, "source_files":
    {pack: [{file, status, reason}]}, "pipelines":
    {pipeline id: {setting id: {value, origin}}}}`: the snapshot of the workspace
    configuration values a pack's `config_sources` maps, taken once per run tree, and each
    pipeline's resolved settings with the origin (`override`, `workspace` or `default`) of
    each value. NULL means none recorded. Mirrors the same migration in
    `server/artalized_server/run_monitor.py` per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    if "resolved_config" not in columns:
        conn.execute("ALTER TABLE runs ADD COLUMN resolved_config TEXT")


def _migrate_runs_run_control(conn: sqlite3.Connection) -> None:
    """Add the run-level control columns to `runs` when missing (REQ-PIPELINE-126).

    `non_interactive` records that the run has no human (a gate takes the outcome
    it declares instead of asking); `end_status` and `end_message` record the
    status (`completed`, `halted` or `failed`) and message a node ended the run
    with. Mirrors the same migration in `server/artalized_server/run_monitor.py`
    per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    for column, declared_type in (
        ("non_interactive", "INTEGER"),
        ("end_status", "TEXT"),
        ("end_message", "TEXT"),
    ):
        if column not in columns:
            conn.execute(f"ALTER TABLE runs ADD COLUMN {column} {declared_type}")


def _migrate_runs_watchdog_state(conn: sqlite3.Connection) -> None:
    """Add the `watchdog_state` column to `runs` when missing (REQ-CLI-035).

    JSON object `{"enabled", "active", "inactive_reason"}` the engine records
    once per run after startup validation decides whether the run's Agent
    Watchdog is in force; NULL means the pipeline declares no watchdog or the
    run predates the column. Mirrors the same migration in
    `server/artalized_server/run_monitor.py` per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    if "watchdog_state" not in columns:
        conn.execute("ALTER TABLE runs ADD COLUMN watchdog_state TEXT")


def _migrate_runs_replay_columns(conn: sqlite3.Connection) -> None:
    """Add the replay link columns to `runs` when missing (REQ-PIPELINE-108).

    `replay_of_node_run_id` marks a run as a replay of that recorded node
    execution, which keeps it out of node history and analytics by default;
    `replay_comparison_id` points at the stored comparison the run produced.
    Mirrors the same migration in `server/artalized_server/run_monitor.py` per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    for name in ("replay_of_node_run_id", "replay_comparison_id"):
        if name not in columns:
            conn.execute(f"ALTER TABLE runs ADD COLUMN {name} TEXT")


def _migrate_runs_origin_url(conn: sqlite3.Connection) -> None:
    """Add the `origin_url` column to `runs` when missing (REQ-SECURITY-012).

    The workspace origin URL captured when the run started, which the git
    publish broker is pinned to for every node of the run; an empty string
    records that the workspace had no origin, NULL that nothing was captured
    yet. Mirrors the same migration in `server/artalized_server/run_monitor.py`
    per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    if "origin_url" not in columns:
        conn.execute("ALTER TABLE runs ADD COLUMN origin_url TEXT")


def _migrate_runs_continuation_columns(conn: sqlite3.Connection) -> None:
    """Add the continuation columns to `runs` when missing (REQ-PIPELINE-134).

    `is_continuation` marks a run created by `runs.continue` (`parent_run_id`
    alone cannot: a run-level retry row, a watch child and an edge child set it
    too); `continuation_rerun` is the JSON list of node ids the request named for
    a rerun; `workspace_state` is the JSON record of every working directory
    taken when the run ended `failed` or `cancelled`; `workspace_acceptance` is
    the JSON record of an accepted workspace difference. NULL/0 on rows
    predating them. Mirrors the same migration in
    `server/artalized_server/run_monitor.py` per the two-writer convention.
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

    `entry_plan` is the JSON record of the plan a run started from (the plan, the
    decision and origin of every node, the probe's result and the differences with
    the caller's plan), redacted and capped for display; `entry_plan_executable` is the
    plan itself, unredacted, which the engine executes; `started_from_entry_plan` marks such a
    run; `fresh_over_existing_work` marks a run that `fresh: true` started over work
    a state probe reported. NULL/0 on rows predating them. Mirrors the same
    migration in `server/artalized_server/run_monitor.py` per the two-writer convention.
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


def _migrate_node_runs_assumed(conn: sqlite3.Connection) -> None:
    """Add the `assumed` column to `node_runs` when missing (REQ-PIPELINE-136).

    1 marks a completed node run that executed nothing because an entry plan
    supplied its outputs. Mirrors the same migration in
    `server/artalized_server/run_monitor.py` per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    if "assumed" not in columns:
        conn.execute("ALTER TABLE node_runs ADD COLUMN assumed INTEGER NOT NULL DEFAULT 0")


def _migrate_node_runs_reused_from(conn: sqlite3.Connection) -> None:
    """Add the `reused_from_node_run_id` column to `node_runs` when missing (REQ-PIPELINE-134).

    A node run a continuation took over from its source run records the source
    node run here; NULL for every node run that executed. Mirrors the same
    migration in `server/artalized_server/run_monitor.py` per the two-writer
    convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    if "reused_from_node_run_id" not in columns:
        conn.execute("ALTER TABLE node_runs ADD COLUMN reused_from_node_run_id TEXT")


def _migrate_runs_incomplete_status(conn: sqlite3.Connection) -> None:
    """Extend the runs status CHECK constraint to include 'incomplete'.

    REQ-PIPELINE-112 adds INCOMPLETE as a terminal run status: every node ran
    without an error, but the pipeline's declared deciding node reported that
    the work did not meet its bar. SQLite does not support ALTER COLUMN, so
    this migration recreates `runs` with the widened constraint and copies
    every row, the same table-rebuild procedure
    `_migrate_node_runs_paused_status` follows (see that function for the
    foreign-key rationale). The replacement table is derived from the stored
    definition of the existing one, so every column a prior migration added is
    carried across without this function listing them. A database the server
    created has no CHECK on `status` at all and is left alone, as is a freshly
    created one whose DDL already lists 'incomplete'.
    """
    schema_row = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='runs'"
    ).fetchone()
    if schema_row is None or "CHECK" not in schema_row[0] or "incomplete" in schema_row[0]:
        return
    widened_sql = re.sub(
        r"'cancelled'(\s*)\)", r"'cancelled', 'incomplete'\1)", schema_row[0], count=1
    )
    replacement_sql = re.sub(
        r"^CREATE TABLE (IF NOT EXISTS )?\"?runs\"?", "CREATE TABLE runs_new", widened_sql
    )
    row_count_before = conn.execute("SELECT COUNT(*) FROM runs").fetchone()[0]
    conn.commit()
    conn.execute("PRAGMA foreign_keys = OFF")
    try:
        conn.executescript(
            f"""
            BEGIN;
            DROP TABLE IF EXISTS runs_new;
            {replacement_sql};
            INSERT INTO runs_new SELECT * FROM runs;
            DROP TABLE runs;
            ALTER TABLE runs_new RENAME TO runs;
            CREATE INDEX IF NOT EXISTS idx_runs_branch ON runs (branch_id);
            CREATE INDEX IF NOT EXISTS idx_runs_pipeline ON runs (pipeline_id);
            CREATE INDEX IF NOT EXISTS idx_runs_parent ON runs (parent_run_id);
            CREATE INDEX IF NOT EXISTS idx_runs_status ON runs (status);
            CREATE INDEX IF NOT EXISTS idx_runs_start_ts ON runs (start_timestamp);
            COMMIT;
            """
        )
        row_count_after = conn.execute("SELECT COUNT(*) FROM runs").fetchone()[0]
        if row_count_after != row_count_before:
            raise sqlite3.IntegrityError(
                f"runs incomplete-status migration copied {row_count_after} of {row_count_before} rows"
            )
    finally:
        conn.execute("PRAGMA foreign_keys = ON")


def _migrate_node_runs_hitl_needed(conn: sqlite3.Connection) -> None:
    """Extend the node_runs status CHECK constraint to include 'hitl_needed'.

    REQ-PIPELINE-027 adds HITL_NEEDED as a legitimate non-terminal state
    for interactive script/agent nodes paused awaiting a human response.
    SQLite does not support ALTER COLUMN, so this migration recreates
    node_runs with the updated constraint and copies all existing rows.

    Runs after `_migrate_node_runs_output_columns` and
    `_migrate_node_runs_variable_scope` (bug-002): those columns already
    exist on the pre-recreate table by the time this fires, so they are
    carried straight across here rather than left for a later ALTER step to
    re-add. A later step re-adding a column the recreate just dropped is
    exactly the gap that let a concurrent reader on the same on-disk
    database (the server, per the two-writer convention) observe a
    momentarily columnless `node_runs` and fail with "no such column".
    """
    schema_row = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='node_runs'"
    ).fetchone()
    if schema_row is None or "hitl_needed" in schema_row[0]:
        return
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS node_runs_new (
            id              TEXT PRIMARY KEY,
            run_id          TEXT NOT NULL REFERENCES runs (id),
            node_id         TEXT NOT NULL,
            short_id        TEXT,
            status          TEXT NOT NULL CHECK (
                status IN ('running', 'hitl_needed', 'completed', 'failed', 'cancelled')
            ),
            start_timestamp TEXT NOT NULL,
            end_timestamp   TEXT,
            failure_reason  TEXT,
            output          TEXT,
            output_detail   TEXT,
            variable_scope  TEXT
        );
        INSERT INTO node_runs_new
            SELECT id, run_id, node_id, short_id, status,
                   start_timestamp, end_timestamp, failure_reason,
                   output, output_detail, variable_scope
            FROM node_runs;
        DROP TABLE node_runs;
        ALTER TABLE node_runs_new RENAME TO node_runs;
        CREATE INDEX IF NOT EXISTS idx_node_runs_run ON node_runs (run_id);
        CREATE INDEX IF NOT EXISTS idx_node_runs_status ON node_runs (status);
    """)


def _migrate_node_runs_short_id_column(conn: sqlite3.Connection) -> None:
    """Add the `short_id` column to `node_runs` when missing (REQ-PIPELINE-029).

    REQ-PIPELINE-029 flipped the engine's storage key from author-typed short
    IDs to UUIDs (when a `uuid:` sibling is declared). To keep server-side
    reads — DAG state overlays and `node_run_state_changed` event payloads —
    able to match a node_run row back to its short ID, the engine now writes
    `short_id` alongside `node_id` (the UUID storage key). Pre-REQ-PIPELINE-029
    rows have `short_id IS NULL`; readers fall back to `node_id` in that case
    because legacy rows used the short ID AS the storage key. Mirrors the same
    migration in `server/artalized_server/run_monitor.py` per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    if "short_id" not in columns:
        conn.execute("ALTER TABLE node_runs ADD COLUMN short_id TEXT")


def _migrate_node_runs_output_columns(conn: sqlite3.Connection) -> None:
    """Add the `output` / `output_detail` columns to `node_runs` when missing.

    REQ-PIPELINE-057 captures each node's execution output per run so the
    run monitor can render real output (script stdout/stderr, agent
    transcript, agent_router selected channel + rationale) instead of generic
    placeholders. `output` holds the human-readable text; `output_detail`
    holds a small JSON blob carrying type-specific extras (agent_router
    rationale/criteria, stdout/stderr split). DBs created by earlier
    artalized versions never receive these via `CREATE TABLE IF NOT EXISTS`,
    so this PRAGMA-guarded migration adds them. Mirrors the same migration in
    `server/artalized_server/run_monitor.py` per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    if "output" not in columns:
        conn.execute("ALTER TABLE node_runs ADD COLUMN output TEXT")
    if "output_detail" not in columns:
        conn.execute("ALTER TABLE node_runs ADD COLUMN output_detail TEXT")


def _migrate_node_runs_skipped(conn: sqlite3.Connection) -> None:
    """Extend the node_runs status CHECK constraint to include 'skipped'.

    REQ-PIPELINE-021 adds SKIPPED as a terminal node-run status for nodes
    pruned by a falsy `when` gate. SQLite does not support ALTER COLUMN, so
    this migration recreates node_runs with the updated constraint and copies
    all existing rows. Runs after `_migrate_node_runs_output_columns` and
    `_migrate_node_runs_variable_scope` so the `output` / `output_detail` /
    `variable_scope` columns already exist and are carried straight across the
    copy (bug-002) rather than left for a later ALTER step to re-add -- the
    gap that let a concurrent reader on the same on-disk database (the
    server, per the two-writer convention) observe a momentarily columnless
    `node_runs` and fail with "no such column: variable_scope". No-op on
    a freshly created DB (the current DDL already lists 'skipped').

    Follows SQLite's prescribed table-rebuild procedure: foreign-key enforcement
    is disabled for the duration. `node_run_output_chunks` references
    `node_runs (id)`, so dropping the parent while those child rows exist raises
    "FOREIGN KEY constraint failed" on any DB that has recorded a run. SQLite
    ignores the pragma inside a transaction, so any open one is committed first,
    and enforcement is restored afterwards.

    Correctness is asserted by comparing the row count carried across the copy
    rather than by `PRAGMA foreign_key_check`: the bare pragma scans the whole
    database and would abort startup over pre-existing, unrelated legacy
    inconsistencies that this migration neither caused nor can repair.
    """
    schema_row = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='node_runs'"
    ).fetchone()
    if schema_row is None or "skipped" in schema_row[0]:
        return
    row_count_before = conn.execute("SELECT COUNT(*) FROM node_runs").fetchone()[0]
    conn.commit()
    conn.execute("PRAGMA foreign_keys = OFF")
    try:
        conn.executescript("""
            BEGIN;
            CREATE TABLE IF NOT EXISTS node_runs_new (
                id              TEXT PRIMARY KEY,
                run_id          TEXT NOT NULL REFERENCES runs (id),
                node_id         TEXT NOT NULL,
                short_id        TEXT,
                status          TEXT NOT NULL CHECK (
                    status IN ('running', 'hitl_needed', 'completed', 'failed', 'cancelled', 'skipped')
                ),
                start_timestamp TEXT NOT NULL,
                end_timestamp   TEXT,
                failure_reason  TEXT,
                output          TEXT,
                output_detail   TEXT,
                variable_scope  TEXT
            );
            INSERT INTO node_runs_new
                SELECT id, run_id, node_id, short_id, status,
                       start_timestamp, end_timestamp, failure_reason,
                       output, output_detail, variable_scope
                FROM node_runs;
            DROP TABLE node_runs;
            ALTER TABLE node_runs_new RENAME TO node_runs;
            CREATE INDEX IF NOT EXISTS idx_node_runs_run ON node_runs (run_id);
            CREATE INDEX IF NOT EXISTS idx_node_runs_status ON node_runs (status);
            COMMIT;
        """)
        row_count_after = conn.execute("SELECT COUNT(*) FROM node_runs").fetchone()[0]
        if row_count_after != row_count_before:
            raise sqlite3.IntegrityError(
                "node_runs skipped-status migration copied "
                f"{row_count_after} of {row_count_before} rows"
            )
    finally:
        conn.execute("PRAGMA foreign_keys = ON")


def _migrate_node_runs_variable_scope(conn: sqlite3.Connection) -> None:
    """Add the `variable_scope` column to `node_runs` when missing and backfill it.

    REQ-PIPELINE-030 (arch-002): a node run's inputs and outputs are persisted in
    the run-scoped variable store, but a sub-run writes them under a namespace
    qualified by the invoking node (`<run_id>/<invocation_key>`) while its rows
    are recorded under the parent's bare `run_id` -- they belong to the same run.
    A consumer of the public API cannot reconstruct that qualifier from a row
    (nothing else records which invocation a node run belongs to, and nesting
    composes the qualifier per level), so the scope is persisted here and read
    back as the addressing key for the node's variables.

    The column is also the boundary-membership discriminator (AC-010, arch-004),
    and a NULL carries no side information -- a subpipeline node run written
    before the column existed would read as a node of the invoking pipeline's own
    DAG. Adding the column therefore backfills every existing row with its bare
    `run_id`: the column was introduced together with subpipeline variable
    scoping, so no row predating it can be sub-scoped. The backfill runs only on
    the ALTER branch, so it can never overwrite a scope a later run wrote.
    Mirrors the same migration in `server/artalized_server/run_monitor.py` per
    the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    if "variable_scope" not in columns:
        conn.execute("ALTER TABLE node_runs ADD COLUMN variable_scope TEXT")
        conn.execute("UPDATE node_runs SET variable_scope = run_id WHERE variable_scope IS NULL")


def _migrate_node_runs_failure_diagnostic(conn: sqlite3.Connection) -> None:
    """Add the `failure_diagnostic` column to `node_runs` when missing.

    REQ-PIPELINE-072: a terminally failed node's composed diagnostic payload
    (declared input/output contract beside observed values, granted
    capabilities) is persisted as a JSON blob in its own column, distinct
    from `output_detail` (whose JSON shape is keyed by `kind` for a
    *completed* node and by ad-hoc per-exception-type envelopes for a failed
    one -- overloading that channel further would collide with both).
    `NULL` on every row this column predates, and on any successful node run,
    which never composes one. Mirrors the same migration in
    `server/artalized_server/run_monitor.py` per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    if "failure_diagnostic" not in columns:
        conn.execute("ALTER TABLE node_runs ADD COLUMN failure_diagnostic TEXT")


def _migrate_node_runs_pack_revision(conn: sqlite3.Connection) -> None:
    """Add the `pack_revision` column to `node_runs` when missing.

    REQ-PLATFORM-037 AC-005: the content-addressed identity of the node's own
    pack (`pack_resolution.resolve_pack_revision`), resolved fresh at the
    moment this node *attempt* was created -- one row per attempt, so a pack
    edit applied mid-run never changes what an already-written row records,
    and only the next attempt (a retry, or the next run) picks it up. `NULL`
    on every row this column predates, and on any row for a node that belongs
    to no pack (a workspace-owned node, or the pack could not be resolved).
    Mirrors the same migration in `server/artalized_server/run_monitor.py` per
    the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    if "pack_revision" not in columns:
        conn.execute("ALTER TABLE node_runs ADD COLUMN pack_revision TEXT")


def _migrate_node_runs_history_columns(conn: sqlite3.Connection) -> None:
    """Add the node-history columns and index to `node_runs` when missing (REQ-SERVER-039).

    `node_identity` (`<pack>:<pipeline>/<node_id>`), `definition_hash`
    (SHA-256 of the node definition), `execution_root_commit` (git HEAD of the
    run's execution cwd), `sub_run_depth`, `detail_pruned` (set by the
    size-cap pruner) and `binding_profile` (the profile the attempt actually
    resolved, declared or overridden -- `runs.binding_profile` holds only an
    explicit override, NULL for a run on its declared profile) and `node_type`
    (the node's `type:` value, REQ-PIPELINE-107, so the deep audit can classify an
    execution without re-parsing DAG snapshots) and `stall_terminated_at` (when the engine
    ended an agent process that idled after its final result, REQ-PIPELINE-121). NULL/0 on rows predating them. Mirrors the same
    migration in `server/artalized_server/run_monitor.py` per the two-writer
    convention.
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


def _migrate_node_runs_attempt(conn: sqlite3.Connection) -> None:
    """Add the `attempt` column to `node_runs` when missing.

    REQ-EXTENSION-026 AC-001: a bounded retry re-executes a node more than
    once per run, and each attempt gets its own `node_runs` row (unlike the
    single-row-reused `_execute_node_with_output_retry` AC-008 loop). This
    column is the machine-readable discriminator; `short_id` also carries the
    attempt number for human-readable surfaces, mirroring the review-retry
    precedent. `CREATE TABLE IF NOT EXISTS` is a no-op against pre-existing
    databases, so a DB created before this requirement never receives the new
    column; every pre-existing row is a first (and only) attempt, so it
    defaults to `1` rather than reading as unknown. Mirrors the same
    migration in `server/artalized_server/run_monitor.py` per the two-writer
    convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    if "attempt" not in columns:
        conn.execute("ALTER TABLE node_runs ADD COLUMN attempt INTEGER NOT NULL DEFAULT 1")


def _migrate_node_runs_pid_column(conn: sqlite3.Connection) -> None:
    """Add the `pid` column to `node_runs` when missing (REQ-PIPELINE-073).

    Records the OS process id of the node's own subprocess at the moment it
    is spawned (see `_record_node_run_pid` in `runner.py`), so an external
    `pause_node` request can locate the exact process to signal without the
    engine cooperating at request time. `NULL` on every row this column
    predates, and on any node run whose executor never spawns a real OS
    subprocess. Mirrors the same migration in
    `server/artalized_server/run_monitor.py` per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    if "pid" not in columns:
        conn.execute("ALTER TABLE node_runs ADD COLUMN pid INTEGER")


def _migrate_node_runs_usage_columns(conn: sqlite3.Connection) -> None:
    """Add per-node usage/cost/served-model columns to `node_runs` when missing.

    REQ-PIPELINE-076: captures the AI tool's reported token usage, verbatim
    cost figure, and served model per node run. All seven columns are
    nullable with no default -- `NULL` is the distinguishable "the AI tool
    reported no usage" sentinel required by AC-005, and a measured zero is
    stored as `0`; never `COALESCE(..., 0)` on the write path. `reported_cost`
    is persisted exactly as the AI tool reported it, with no derived or
    recomputed pricing logic. Mirrors the same migration in
    `server/artalized_server/run_monitor.py` per the two-writer convention.

    Must run after every other simple node_runs column-add migration and
    before `_migrate_node_runs_paused_status`, whose table-rebuild carries
    these columns forward on an old DB that predates them.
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


def _migrate_node_runs_paused_status(conn: sqlite3.Connection) -> None:
    """Extend the node_runs status CHECK constraint to include 'paused'.

    REQ-PIPELINE-073 adds PAUSED as a non-terminal node-run status for a node
    whose subprocess an external `pause_node` request has suspended. SQLite
    does not support ALTER COLUMN, so this migration recreates node_runs with
    the updated constraint and copies all existing rows -- the same
    table-rebuild procedure `_migrate_node_runs_skipped` follows (see that
    function's docstring for the foreign-key and row-count-assertion
    rationale, which applies unchanged here). Runs after every other
    node_runs column-add migration so the recreate carries every column
    forward. No-op on a freshly created DB (the current DDL already lists
    'paused'). Its CHECK also lists 'recovering' (REQ-UI-114), so a
    pre-'paused' database reaches the final status set in this one recreate
    and `_migrate_node_runs_recovering_status` then has nothing to do.

    Every column added by a migration above must be listed both in
    `node_runs_new` and in the `INSERT ... SELECT` below, or this recreate
    silently drops it again and the next `create_node_run` fails with
    "no such column". A DB already damaged that way heals on the next open:
    `_migrate_node_runs_attempt` runs first and re-adds the column by
    `ALTER TABLE`, after which this migration short-circuits on the
    already-widened CHECK.
    """
    schema_row = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='node_runs'"
    ).fetchone()
    if schema_row is None or "paused" in schema_row[0]:
        return
    row_count_before = conn.execute("SELECT COUNT(*) FROM node_runs").fetchone()[0]
    conn.commit()
    conn.execute("PRAGMA foreign_keys = OFF")
    try:
        conn.executescript("""
            BEGIN;
            CREATE TABLE IF NOT EXISTS node_runs_new (
                id              TEXT PRIMARY KEY,
                run_id          TEXT NOT NULL REFERENCES runs (id),
                node_id         TEXT NOT NULL,
                short_id        TEXT,
                status          TEXT NOT NULL CHECK (
                    status IN ('running', 'hitl_needed', 'completed', 'failed', 'cancelled', 'skipped', 'paused', 'recovering')
                ),
                start_timestamp TEXT NOT NULL,
                end_timestamp   TEXT,
                failure_reason  TEXT,
                output          TEXT,
                output_detail   TEXT,
                variable_scope  TEXT,
                failure_diagnostic TEXT,
                pack_revision   TEXT,
                pid             INTEGER,
                attempt         INTEGER NOT NULL DEFAULT 1,
                usage_input_tokens          INTEGER,
                usage_output_tokens         INTEGER,
                usage_cache_creation_tokens INTEGER,
                usage_cache_read_tokens     INTEGER,
                usage_thinking_tokens       INTEGER,
                reported_cost               REAL,
                served_model                TEXT
            );
            INSERT INTO node_runs_new
                SELECT id, run_id, node_id, short_id, status,
                       start_timestamp, end_timestamp, failure_reason,
                       output, output_detail, variable_scope,
                       failure_diagnostic, pack_revision, pid, attempt,
                       usage_input_tokens, usage_output_tokens,
                       usage_cache_creation_tokens, usage_cache_read_tokens,
                       usage_thinking_tokens, reported_cost, served_model
                FROM node_runs;
            DROP TABLE node_runs;
            ALTER TABLE node_runs_new RENAME TO node_runs;
            CREATE INDEX IF NOT EXISTS idx_node_runs_run ON node_runs (run_id);
            CREATE INDEX IF NOT EXISTS idx_node_runs_status ON node_runs (status);
            COMMIT;
        """)
        row_count_after = conn.execute("SELECT COUNT(*) FROM node_runs").fetchone()[0]
        if row_count_after != row_count_before:
            raise sqlite3.IntegrityError(
                "node_runs paused-status migration copied "
                f"{row_count_after} of {row_count_before} rows"
            )
    finally:
        conn.execute("PRAGMA foreign_keys = ON")


def _migrate_node_runs_recovery_columns(conn: sqlite3.Connection) -> None:
    """Add the Agent Watchdog recovery counter columns to `node_runs` (REQ-UI-114).

    `recovery_attempt` / `recovery_max_attempts` / `recovery_binding` carry the
    attempt counter and binding kind (`skill` or `pipeline`) of the recovery
    cycle working on a `recovering` node. They keep their last value after the
    recovery ends, as a record of how many attempts were made; consumers key
    the in-progress rendering on `status == 'recovering'`, never on the
    columns alone. NULL on every row whose node never entered recovery.
    Deliberately not named `attempt` / `max_attempts`: those already carry the
    REQ-EXTENSION-026 retry attempt. Mirrors the same migration in
    `server/artalized_server/run_monitor.py` per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    for column, column_type in (
        ("recovery_attempt", "INTEGER"),
        ("recovery_max_attempts", "INTEGER"),
        ("recovery_binding", "TEXT"),
    ):
        if column not in columns:
            conn.execute(f"ALTER TABLE node_runs ADD COLUMN {column} {column_type}")


def _migrate_node_runs_item_key(conn: sqlite3.Connection) -> None:
    """Add the `item_key` column to `node_runs` when missing (REQ-BUG-021).

    A node inside a fan-out branch records one row per branch execution;
    `item_key` is that branch's index path, outer to inner (for example
    `by_language/1`, nested `outer/0/inner/2`). NULL on every top-level row.
    Mirrors the same migration in `server/artalized_server/run_monitor.py` per
    the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    if "item_key" not in columns:
        conn.execute("ALTER TABLE node_runs ADD COLUMN item_key TEXT")


# The most characters of one recovery attempt's final output kept on the node run; the rest is
# dropped with a marker so a runaway recovery invocation cannot bloat every `runs.get` reply.
RECOVERY_OUTPUT_LIMIT = 100_000


def _migrate_node_runs_recovery_outputs(conn: sqlite3.Connection) -> None:
    """Add the `recovery_outputs` column to `node_runs` when missing (REQ-UI-116).

    A JSON array of `{attempt, output}` entries: the final output of each skill-bound Agent
    Watchdog recovery attempt, kept apart from the node's own `output`. NULL on every row whose
    node never ran a skill recovery. Mirrors the same migration in
    `server/artalized_server/run_monitor.py` per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    if "recovery_outputs" not in columns:
        conn.execute("ALTER TABLE node_runs ADD COLUMN recovery_outputs TEXT")


def _migrate_node_runs_served_by(conn: sqlite3.Connection) -> None:
    """Add the `served_by` column to `node_runs` when missing (REQ-FEATURE-004).

    `messages_api` or `claude_code_fallback` for a `single_shot` node run, NULL on every
    other node run. Mirrors the same migration in `server/artalized_server/run_monitor.py`
    per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    if "served_by" not in columns:
        conn.execute("ALTER TABLE node_runs ADD COLUMN served_by TEXT")


_PAUSED_STATUS_CHECK_TAIL = "'paused')"
_RECOVERING_STATUS_CHECK_TAIL = "'paused', 'recovering')"


def _migrate_node_runs_recovering_status(conn: sqlite3.Connection) -> None:
    """Extend the node_runs status CHECK constraint to include 'recovering'.

    REQ-UI-114 adds RECOVERING as a non-terminal node-run status. SQLite has
    no ALTER COLUMN, so this rebuilds `node_runs` the same way
    `_migrate_node_runs_paused_status` does (foreign keys off, one
    transaction, row-count assertion) -- but derives the new table from the
    table's own current SQL and column list rather than a hard-coded copy, so
    every column any earlier migration added is carried forward and no later
    column-add migration can be dropped by it. Indexes on the table are
    recreated from their own stored SQL.

    Runs after every other node_runs migration. No-op on a freshly created DB
    (the current DDL already lists 'recovering') and on a table without the
    status CHECK at all (a server-created table, which admits any status).
    """
    schema_row = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='node_runs'"
    ).fetchone()
    if schema_row is None:
        return
    table_sql = schema_row[0]
    if "'recovering'" in table_sql or _PAUSED_STATUS_CHECK_TAIL not in table_sql:
        return
    new_table_sql = re.sub(
        r"^CREATE TABLE\s+(?:IF NOT EXISTS\s+)?[\"`]?node_runs[\"`]?",
        "CREATE TABLE node_runs_new",
        table_sql,
        count=1,
    ).replace(_PAUSED_STATUS_CHECK_TAIL, _RECOVERING_STATUS_CHECK_TAIL, 1)
    column_list = ", ".join(row["name"] for row in conn.execute("PRAGMA table_info(node_runs)"))
    index_sqls = [
        row[0]
        for row in conn.execute(
            "SELECT sql FROM sqlite_master "
            "WHERE type='index' AND tbl_name='node_runs' AND sql IS NOT NULL"
        )
    ]
    row_count_before = conn.execute("SELECT COUNT(*) FROM node_runs").fetchone()[0]
    conn.commit()
    conn.execute("PRAGMA foreign_keys = OFF")
    try:
        conn.executescript(
            "BEGIN;\n"
            f"{new_table_sql};\n"
            f"INSERT INTO node_runs_new ({column_list}) SELECT {column_list} FROM node_runs;\n"
            "DROP TABLE node_runs;\n"
            "ALTER TABLE node_runs_new RENAME TO node_runs;\n"
            + "".join(f"{index_sql};\n" for index_sql in index_sqls)
            + "COMMIT;"
        )
        row_count_after = conn.execute("SELECT COUNT(*) FROM node_runs").fetchone()[0]
        if row_count_after != row_count_before:
            raise sqlite3.IntegrityError(
                "node_runs recovering-status migration copied "
                f"{row_count_after} of {row_count_before} rows"
            )
    finally:
        conn.execute("PRAGMA foreign_keys = ON")


_RECOVERING_STATUS_CHECK_SUFFIX = "'recovering')"
_WAITING_FOR_BATCH_STATUS_CHECK_SUFFIX = "'recovering', 'waiting_for_batch')"


def _migrate_node_runs_waiting_for_batch_status(conn: sqlite3.Connection) -> None:
    """Extend the node_runs status CHECK constraint to include 'waiting_for_batch'.

    REQ-PIPELINE-131 adds WAITING_FOR_BATCH as a non-terminal node-run status.
    Rebuilds `node_runs` from its own current SQL exactly as
    `_migrate_node_runs_recovering_status` does, so every column an earlier
    migration added is carried forward. Runs after that migration, whose
    'recovering' tail it widens. No-op on a current database and on a table
    without the status CHECK (a server-created table admits any status).
    """
    schema_row = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='node_runs'"
    ).fetchone()
    if schema_row is None:
        return
    table_sql = schema_row[0]
    if "'waiting_for_batch'" in table_sql or _RECOVERING_STATUS_CHECK_SUFFIX not in table_sql:
        return
    new_table_sql = re.sub(
        r"^CREATE TABLE\s+(?:IF NOT EXISTS\s+)?[\"`]?node_runs[\"`]?",
        "CREATE TABLE node_runs_new",
        table_sql,
        count=1,
    ).replace(_RECOVERING_STATUS_CHECK_SUFFIX, _WAITING_FOR_BATCH_STATUS_CHECK_SUFFIX, 1)
    column_list = ", ".join(row["name"] for row in conn.execute("PRAGMA table_info(node_runs)"))
    index_sqls = [
        row[0]
        for row in conn.execute(
            "SELECT sql FROM sqlite_master "
            "WHERE type='index' AND tbl_name='node_runs' AND sql IS NOT NULL"
        )
    ]
    row_count_before = conn.execute("SELECT COUNT(*) FROM node_runs").fetchone()[0]
    conn.commit()
    conn.execute("PRAGMA foreign_keys = OFF")
    try:
        conn.executescript(
            "BEGIN;\n"
            f"{new_table_sql};\n"
            f"INSERT INTO node_runs_new ({column_list}) SELECT {column_list} FROM node_runs;\n"
            "DROP TABLE node_runs;\n"
            "ALTER TABLE node_runs_new RENAME TO node_runs;\n"
            + "".join(f"{index_sql};\n" for index_sql in index_sqls)
            + "COMMIT;"
        )
        row_count_after = conn.execute("SELECT COUNT(*) FROM node_runs").fetchone()[0]
        if row_count_after != row_count_before:
            raise sqlite3.IntegrityError(
                "node_runs waiting-for-batch-status migration copied "
                f"{row_count_after} of {row_count_before} rows"
            )
    finally:
        conn.execute("PRAGMA foreign_keys = ON")


def _migrate_runs_waiting_status(conn: sqlite3.Connection) -> None:
    """Extend the runs status CHECK constraint to include 'waiting'.

    REQ-PIPELINE-131 adds WAITING as a non-terminal run status. Rebuilds `runs`
    from its own current SQL the way `_migrate_runs_incomplete_status` does. A
    database the server created has no CHECK on `status` and is left alone, as
    is a current one whose constraint already lists 'waiting'.
    """
    schema_row = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='runs'"
    ).fetchone()
    if schema_row is None or "CHECK" not in schema_row[0] or "'waiting'" in schema_row[0]:
        return
    widened_sql = re.sub(
        r"'incomplete'(\s*)\)", r"'incomplete', 'waiting'\1)", schema_row[0], count=1
    )
    replacement_sql = re.sub(
        r"^CREATE TABLE (IF NOT EXISTS )?\"?runs\"?", "CREATE TABLE runs_new", widened_sql
    )
    column_list = ", ".join(row["name"] for row in conn.execute("PRAGMA table_info(runs)"))
    row_count_before = conn.execute("SELECT COUNT(*) FROM runs").fetchone()[0]
    conn.commit()
    conn.execute("PRAGMA foreign_keys = OFF")
    try:
        conn.executescript(
            f"""
            BEGIN;
            DROP TABLE IF EXISTS runs_new;
            {replacement_sql};
            INSERT INTO runs_new ({column_list}) SELECT {column_list} FROM runs;
            DROP TABLE runs;
            ALTER TABLE runs_new RENAME TO runs;
            CREATE INDEX IF NOT EXISTS idx_runs_branch ON runs (branch_id);
            CREATE INDEX IF NOT EXISTS idx_runs_pipeline ON runs (pipeline_id);
            CREATE INDEX IF NOT EXISTS idx_runs_parent ON runs (parent_run_id);
            CREATE INDEX IF NOT EXISTS idx_runs_status ON runs (status);
            CREATE INDEX IF NOT EXISTS idx_runs_start_ts ON runs (start_timestamp);
            COMMIT;
            """
        )
        row_count_after = conn.execute("SELECT COUNT(*) FROM runs").fetchone()[0]
        if row_count_after != row_count_before:
            raise sqlite3.IntegrityError(
                f"runs waiting-status migration copied {row_count_after} of {row_count_before} rows"
            )
    finally:
        conn.execute("PRAGMA foreign_keys = ON")


def _migrate_node_runs_prompt_resolution(conn: sqlite3.Connection) -> None:
    """Add the `prompt_resolution` column to `node_runs` when missing (REQ-PIPELINE-143).

    The JSON record of the config regions kept and dropped and the values substituted in an
    agent node's instruction text; NULL for a node run whose text carried none. Mirrors the
    same migration in `server/artalized_server/run_monitor.py` per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    if "prompt_resolution" not in columns:
        conn.execute("ALTER TABLE node_runs ADD COLUMN prompt_resolution TEXT")


def _migrate_node_runs_workspace_change(conn: sqlite3.Connection) -> None:
    """Add the workspace-change columns to `node_runs` when missing (REQ-PIPELINE-151).

    `workspace_root` is the canonical workspace the execution ran in; the two counts are the
    files changed and commits made, recorded only when the change is attributed;
    `workspace_change_attribution` is `attributed`, `not_attributable` or `unknown`. NULL on a
    row predating the migration reads as unknown. Mirrors the same migration in
    `server/artalized_server/run_monitor.py` per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    for name, declared_type in (
        ("workspace_root", "TEXT"),
        ("workspace_files_changed", "INTEGER"),
        ("workspace_commits_made", "INTEGER"),
        ("workspace_change_attribution", "TEXT"),
    ):
        if name not in columns:
            conn.execute(f"ALTER TABLE node_runs ADD COLUMN {name} {declared_type}")


def _migrate_node_runs_batch_job_id(conn: sqlite3.Connection) -> None:
    """Add the `batch_job_id` column to `node_runs` when missing (REQ-PIPELINE-131).

    Mirrors the same migration in `server/artalized_server/run_monitor.py` per
    the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")}
    if "batch_job_id" not in columns:
        conn.execute("ALTER TABLE node_runs ADD COLUMN batch_job_id TEXT")


def _migrate_batch_jobs_table(conn: sqlite3.Connection) -> None:
    """Create the `batch_jobs` table when missing (REQ-PIPELINE-131).

    Mirrors the same migration in `server/artalized_server/run_monitor.py` per
    the two-writer convention; the engine writes the row, the server's poller
    reads it and records the job's end.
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


def _migrate_paused_nodes_table(conn: sqlite3.Connection) -> None:
    """Create the `paused_nodes` table when missing (REQ-PIPELINE-073).

    DBs created by earlier artalized versions never receive the table via
    `CREATE TABLE IF NOT EXISTS` in a script that already ran, so this
    idempotent migration adds it. Mirrors the same migration in
    `server/artalized_server/run_monitor.py` per the two-writer convention --
    see the `_SCHEMA_DDL` comment above the table's declaration for who
    actually reads/writes it.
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

    Stores incremental agent reasoning/tool-call events as ordered rows so a
    run opened after completion replays the full stream, and the server poll
    loop can broadcast new chunks over the run-monitor websocket. `seq` is a
    monotonic per-node-run ordinal that also serves as the poll-loop
    high-water mark. DBs created by earlier artalized versions never receive
    the table via `CREATE TABLE IF NOT EXISTS` in a script that already ran, so
    this idempotent migration adds it. Mirrors the same migration in
    `server/artalized_server/run_monitor.py` per the two-writer convention.
    """
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS node_run_output_chunks (
            id           TEXT PRIMARY KEY,
            node_run_id  TEXT NOT NULL REFERENCES node_runs (id),
            run_id       TEXT NOT NULL REFERENCES runs (id),
            seq          INTEGER NOT NULL,
            stream       TEXT NOT NULL CHECK (stream IN ('stdout', 'stderr', 'headline')),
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


def _migrate_output_chunks_headline_stream(conn: sqlite3.Connection) -> None:
    """Extend the output-chunk stream CHECK constraint to include 'headline'.

    The headline stream carries concise per-node progress lines on the same
    ordered, replayable chunk channel as stdout/stderr. SQLite cannot alter a
    CHECK constraint, so DBs created before the third stream value existed are
    rebuilt with the widened constraint and all rows copied across. No-op on a
    freshly created DB (the current DDL already lists 'headline'). The table
    has no child tables, so no foreign-key gymnastics are needed; correctness
    is asserted by comparing the row count carried across the copy.
    """
    schema_row = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='node_run_output_chunks'"
    ).fetchone()
    if schema_row is None or "headline" in schema_row[0]:
        return
    row_count_before = conn.execute("SELECT COUNT(*) FROM node_run_output_chunks").fetchone()[0]
    conn.executescript(
        """
        BEGIN;
        CREATE TABLE node_run_output_chunks_new (
            id           TEXT PRIMARY KEY,
            node_run_id  TEXT NOT NULL REFERENCES node_runs (id),
            run_id       TEXT NOT NULL REFERENCES runs (id),
            seq          INTEGER NOT NULL,
            stream       TEXT NOT NULL CHECK (stream IN ('stdout', 'stderr', 'headline')),
            content      TEXT NOT NULL,
            created_at   TEXT NOT NULL,
            UNIQUE (node_run_id, seq)
        );
        INSERT INTO node_run_output_chunks_new
            SELECT id, node_run_id, run_id, seq, stream, content, created_at
            FROM node_run_output_chunks;
        DROP TABLE node_run_output_chunks;
        ALTER TABLE node_run_output_chunks_new RENAME TO node_run_output_chunks;
        CREATE INDEX IF NOT EXISTS idx_output_chunks_node_run
            ON node_run_output_chunks (node_run_id, seq);
        CREATE INDEX IF NOT EXISTS idx_output_chunks_run
            ON node_run_output_chunks (run_id, seq);
        COMMIT;
        """
    )
    row_count_after = conn.execute("SELECT COUNT(*) FROM node_run_output_chunks").fetchone()[0]
    if row_count_after != row_count_before:
        raise sqlite3.IntegrityError(
            "output-chunk headline-stream migration copied "
            f"{row_count_after} of {row_count_before} rows"
        )


def _migrate_node_run_usage_table(conn: sqlite3.Connection) -> None:
    """Create the `node_run_usage` ledger and its append-only trigger.

    REQ-PIPELINE-082: DBs created by earlier artalized versions never
    receive the table via `CREATE TABLE IF NOT EXISTS` in a script that
    already ran, so this idempotent migration adds it. Mirrors the same
    migration in `server/artalized_server/run_monitor.py` per the
    two-writer convention.
    """
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS node_run_usage (
            id                          TEXT PRIMARY KEY,
            run_id                      TEXT NOT NULL REFERENCES runs (id),
            node_run_id                 TEXT NOT NULL REFERENCES node_runs (id),
            node_id                     TEXT NOT NULL,
            attempt_number              INTEGER NOT NULL,
            invocation_kind             TEXT NOT NULL CHECK (
                invocation_kind IN (
                    'agent_node', 'agent_router_node', 'logic_node', 'script_with_context_node',
                    'output_schema_retry', 'review_reject_rerun',
                    'watchdog_recovery'
                )
            ),
            outcome_status              TEXT NOT NULL,
            usage_reported               INTEGER NOT NULL CHECK (usage_reported IN (0, 1)),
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


def _migrate_node_run_usage_cache_lapse_columns(conn: sqlite3.Connection) -> None:
    """Add the REQ-PIPELINE-089 `cache_lapse_*` columns to `node_run_usage`.

    Idempotent; mirrors the same migration in
    `server/artalized_server/run_monitor.py` per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_run_usage)")}
    for name, column_type in (
        ("cache_lapse_predecessor", "TEXT"),
        ("cache_lapse_elapsed_seconds", "REAL"),
        ("cache_lapse_ttl_seconds", "INTEGER"),
    ):
        if name not in columns:
            conn.execute(f"ALTER TABLE node_run_usage ADD COLUMN {name} {column_type}")


def _migrate_node_run_turns_table(conn: sqlite3.Connection) -> None:
    """Create the REQ-PIPELINE-090 `node_run_turns` ledger (idempotent).

    Mirrors the same migration in `server/artalized_server/run_monitor.py`
    per the two-writer convention.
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


def _migrate_node_run_offered_context_table(conn: sqlite3.Connection) -> None:
    """Create the REQ-PLATFORM-062 `node_run_offered_context` table (idempotent).

    Mirrors the same migration in `server/artalized_server/run_monitor.py`
    per the two-writer convention.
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


def _decode_prefix_derivation(stored: str | None) -> dict[str, str] | None:
    """Decode a stored `prefix_derivation`: a JSON object, or a legacy plain label.

    A legacy row stored the single method label of the total only; it decodes
    as `{"total": <label>}` so readers see one shape.
    """
    result: dict[str, str] | None = None
    if stored is not None:
        try:
            parsed = json.loads(stored)
        except ValueError:
            parsed = None
        result = parsed if isinstance(parsed, dict) else {"total": stored}
    return result


def _migrate_node_run_usage_session_scope_columns(conn: sqlite3.Connection) -> None:
    """Add the REQ-PIPELINE-111 session-scope columns to `node_run_usage`.

    Idempotent; mirrors the same migration in
    `server/artalized_server/run_monitor.py` per the two-writer convention.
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


def _migrate_node_run_usage_partial_columns(conn: sqlite3.Connection) -> None:
    """Add the REQ-BUG-034 partial-usage columns to `node_run_usage` (idempotent).

    `usage_partial` marks a row the engine wrote for an agent call it ended, and
    `partial_cause` names why (one of :data:`PARTIAL_USAGE_CAUSES`). `partial_cause`
    carries no CHECK (SQLite cannot add one with ADD COLUMN); the writer validates
    it. Mirrors the same migration in `server/artalized_server/run_monitor.py` per
    the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(node_run_usage)")}
    for name, ddl in (
        ("usage_partial", "INTEGER NOT NULL DEFAULT 0"),
        ("partial_cause", "TEXT"),
    ):
        if name not in columns:
            conn.execute(f"ALTER TABLE node_run_usage ADD COLUMN {name} {ddl}")


def _node_run_usage_sql_without_router_kind(conn: sqlite3.Connection) -> str | None:
    """Return the ledger's CREATE SQL when its CHECK predates 'agent_router_node', else None."""
    schema_row = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='node_run_usage'"
    ).fetchone()
    table_sql = schema_row[0] if schema_row is not None else ""
    needs_rebuild = "'agent_router_node'" not in table_sql and "'logic_node'" in table_sql
    return table_sql if needs_rebuild else None


def _migrate_node_run_usage_agent_router_kind(conn: sqlite3.Connection) -> None:
    """Extend the ledger's `invocation_kind` CHECK to include 'agent_router_node'.

    REQ-PIPELINE-132 renamed the kind new runs write. Rebuilds `node_run_usage`
    from its own current SQL, so every column an earlier migration added is
    carried forward; the indexes and the append-only trigger are recreated from
    their stored SQL. No-op on a current database and on a table without the
    CHECK (a server-created table admits any kind).

    The server and other engine processes append to this table, so the write lock
    is taken before anything is read: the schema check, the copy, the row count
    comparison and the swap see one state, and a mismatch rolls back with the
    original table intact.
    """
    if _node_run_usage_sql_without_router_kind(conn) is None:
        return
    conn.commit()
    # A no-op inside a transaction, so it precedes BEGIN.
    conn.execute("PRAGMA foreign_keys = OFF")
    try:
        conn.execute("BEGIN IMMEDIATE")
        # Another process may have rebuilt the table while this one waited for the lock.
        table_sql = _node_run_usage_sql_without_router_kind(conn)
        if table_sql is not None:
            _rebuild_node_run_usage_with_router_kind(conn, table_sql)
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    finally:
        conn.execute("PRAGMA foreign_keys = ON")


def _rebuild_node_run_usage_with_router_kind(conn: sqlite3.Connection, table_sql: str) -> None:
    """Copy the ledger into a table with the widened CHECK and swap it in.

    Runs inside the caller's write transaction and raises before the original
    table is dropped when the copy is incomplete.
    """
    new_table_sql = re.sub(
        r"^CREATE TABLE\s+(?:IF NOT EXISTS\s+)?[\"`]?node_run_usage[\"`]?",
        "CREATE TABLE node_run_usage_new",
        table_sql,
        count=1,
    ).replace("'logic_node'", "'agent_router_node', 'logic_node'", 1)
    column_list = ", ".join(
        row["name"] for row in conn.execute("PRAGMA table_info(node_run_usage)")
    )
    dependent_sqls = [
        row[0]
        for row in conn.execute(
            "SELECT sql FROM sqlite_master WHERE type IN ('index', 'trigger') "
            "AND tbl_name='node_run_usage' AND sql IS NOT NULL"
        )
    ]
    conn.execute(new_table_sql)
    conn.execute(
        f"INSERT INTO node_run_usage_new ({column_list}) "
        f"SELECT {column_list} FROM node_run_usage ORDER BY rowid"
    )
    row_count, copied_count = conn.execute(
        "SELECT (SELECT COUNT(*) FROM node_run_usage), (SELECT COUNT(*) FROM node_run_usage_new)"
    ).fetchone()
    if copied_count != row_count:
        raise sqlite3.IntegrityError(
            f"node_run_usage agent-router-kind migration copied {copied_count} of {row_count} rows"
        )
    conn.execute("DROP TABLE node_run_usage")
    conn.execute("ALTER TABLE node_run_usage_new RENAME TO node_run_usage")
    for dependent_sql in dependent_sqls:
        conn.execute(dependent_sql)


def _migrate_runs_termination_cause(conn: sqlite3.Connection) -> None:
    """Add the `termination_cause` column to `runs` when missing (REQ-BUG-034).

    The server writes the cause of an end it is about to request (`run_timeout`)
    before it signals the engine worker, so the worker can tell it from a cancel
    (the run row is already `cancelled`) and from a signal nobody explained. NULL
    otherwise. Mirrors the same migration in `server/artalized_server/run_monitor.py`
    per the two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    if "termination_cause" not in columns:
        conn.execute("ALTER TABLE runs ADD COLUMN termination_cause TEXT")


def _migrate_runs_concurrency_key(conn: sqlite3.Connection) -> None:
    """Add the `concurrency_key` column to `runs` when missing (REQ-PIPELINE-140).

    The key a keyed start node resolved for the run; NULL for every other run.
    Mirrors the same migration in `server/artalized_server/run_monitor.py` per the
    two-writer convention.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
    if "concurrency_key" not in columns:
        conn.execute("ALTER TABLE runs ADD COLUMN concurrency_key TEXT")


def _migrate_node_run_offered_context_prefix_components(conn: sqlite3.Connection) -> None:
    """Add the REQ-PIPELINE-111 per-component prefix columns (idempotent).

    NULL means "unknown", never zero. Mirrors the same migration in
    `server/artalized_server/run_monitor.py` per the two-writer convention.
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

    Mirrors the same migration in `server/artalized_server/run_monitor.py`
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


def _migrate_node_created_links_table(conn: sqlite3.Connection) -> None:
    """Create the REQ-PIPELINE-154 `node_created_links` table (idempotent).

    It is keyed by workspace and link path and carries no foreign key to a run, so a link a node
    left behind in an earlier run still never counts as an owner link in a later one.
    """
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS node_created_links (
            workspace   TEXT NOT NULL,
            link_path   TEXT NOT NULL,
            run_id      TEXT,
            node_id     TEXT NOT NULL,
            recorded_at TEXT NOT NULL,
            PRIMARY KEY (workspace, link_path)
        );
        """
    )


REPORTED_COST_SCOPES = frozenset({"own", "session_cumulative"})

# REQ-BUG-034: the cause of an end the server requests and records before it signals the worker.
SERVER_REQUESTED_TERMINATION_CAUSES = frozenset({"run_timeout"})

# REQ-BUG-034: why the engine ended an agent call whose ledger row is partial.
PARTIAL_USAGE_CAUSES = frozenset(
    {
        "wall_clock",
        "cpu",
        "memory",
        "cancel",
        "run_timeout",
        "worker_death",
        "engine_terminated",
    }
)

# SQL filter keeping a session-cumulative cost out of every own-figure sum.
_OWN_COST_SUM = (
    "SUM(CASE WHEN reported_cost_scope IS NULL OR reported_cost_scope = 'own' "
    "THEN reported_cost END)"
)


def _merged_prompt_resolution(existing_json: str | None, addition: dict, source: str) -> dict:
    """The record in *existing_json* with the entries of *source* replaced by those of *addition*."""
    try:
        existing = json.loads(existing_json) if existing_json else {}
    except ValueError:
        existing = {}
    if not isinstance(existing, dict):
        existing = {}
    merged: dict = {}
    for key in ("regions", "substitutions"):
        kept = [entry for entry in existing.get(key, []) if entry.get("source") != source]
        merged[key] = kept + list(addition.get(key, []))
    prefix = f"{source}: "
    kept_warnings = [w for w in existing.get("warnings", []) if not w.startswith(prefix)]
    merged["warnings"] = kept_warnings + list(addition.get("warnings", []))
    return merged


WORKSPACE_CHANGE_ATTRIBUTIONS = frozenset({"attributed", "not_attributable", "unknown"})


class MeasuredTokenUsage(NamedTuple):
    """What the invocations of some node runs spent, as a spend cap counts it."""

    #: The sum of what was reported; None when no invocation reported a token count.
    tokens: int | None
    #: Whether there is an invocation, and each one reported its count and was not cut off.
    whole: bool
    #: How many of the node runs have an invocation at all.
    node_runs: int


def measured_token_usage(
    conn: sqlite3.Connection, node_run_ids: Sequence[str]
) -> MeasuredTokenUsage:
    """Sum the usage ledger over the node runs: the one rule for what counts toward a spend cap."""
    columns = (
        "usage_input_tokens",
        "usage_output_tokens",
        "usage_cache_creation_tokens",
        "usage_cache_read_tokens",
        "usage_thinking_tokens",
    )
    total = " + ".join(f"COALESCE({column}, 0)" for column in columns)
    reported = f"usage_reported = 1 AND COALESCE({', '.join(columns)}) IS NOT NULL"
    placeholders = ", ".join("?" for _ in node_run_ids)
    measured, whole, node_runs = conn.execute(
        f"SELECT SUM(CASE WHEN {reported} THEN {total} END), "
        f"COALESCE(MIN({reported} AND usage_partial = 0), 0), COUNT(DISTINCT node_run_id) "
        f"FROM node_run_usage WHERE node_run_id IN ({placeholders})",
        tuple(node_run_ids),
    ).fetchone()
    return MeasuredTokenUsage(measured, bool(whole), node_runs)


class IdentityStore:
    """SQLite-backed persistence for the REQ-PIPELINE-008 identity model.

    Concurrency model: a per-instance lock serialises application-level
    writers, and SQLite's own `BEGIN IMMEDIATE` transactions serialise
    writers at the database level. Reads run under WAL mode and do not
    take the process lock.
    """

    def __init__(self, db_path: Path, blob_threshold_bytes: int | None = None) -> None:
        """Open the store (REQ-SERVER-039 blob store always on).

        Node-run output and output_detail at or above the threshold are stored
        by reference. The threshold defaults to `[server]
        history_blob_threshold_bytes` of ~/.artalized/config.toml.
        """
        if blob_threshold_bytes is None:
            blob_threshold_bytes = load_history_settings_or_defaults().blob_threshold_bytes
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self._db_path = db_path
        self._blob_threshold_bytes = blob_threshold_bytes
        self._blob_root = blob_root_for(db_path)
        self._lock = threading.Lock()
        self._terminal_node_run_listeners: list[Callable[[dict], None]] = []
        self._init_schema()

    def add_terminal_node_run_listener(self, listener: Callable[[dict], None]) -> None:
        """Call *listener* with the updated row after every terminal node-run transition.

        A listener's failure is logged to stderr and never fails the transition.
        """
        self._terminal_node_run_listeners.append(listener)

    def _notify_terminal_node_run(self, updated: dict) -> None:
        for listener in list(self._terminal_node_run_listeners):
            try:
                listener(updated)
            except Exception as error:  # a listener must never fail the node
                print(f"warning: node-run terminal listener failed: {error}", file=sys.stderr)

    @property
    def db_path(self) -> Path:
        """Path of the SQLite database this store reads and writes."""
        return self._db_path

    # ------------------------------------------------------------------
    # Connection helper
    # ------------------------------------------------------------------

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self._db_path, check_same_thread=False, timeout=_BUSY_TIMEOUT_SECONDS
        )
        conn.row_factory = sqlite3.Row
        # Must be set per connection in SQLite.
        conn.execute("PRAGMA foreign_keys = ON")
        return conn

    # ------------------------------------------------------------------
    # Schema
    # ------------------------------------------------------------------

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
            _migrate_runs_incomplete_status(conn)
            _migrate_runs_waiting_status(conn)
            _migrate_runs_termination_cause(conn)
            _migrate_runs_concurrency_key(conn)
            _migrate_node_runs_short_id_column(conn)
            # bug-002: the column-add migrations run BEFORE the table-recreate
            # migrations below, so a concurrent reader (the server's own
            # connection, sharing this same on-disk database per the
            # two-writer convention) can never observe an intermediate,
            # already-recreated `node_runs` table that is momentarily missing
            # `output` / `output_detail` / `variable_scope`. Each recreate
            # copies these columns straight across instead of relying on a
            # later step to re-add them, so no committed intermediate state is
            # ever missing a column a reader could query mid-migration.
            _migrate_node_runs_output_columns(conn)
            _migrate_node_runs_variable_scope(conn)
            _migrate_node_runs_failure_diagnostic(conn)
            _migrate_node_runs_pack_revision(conn)
            _migrate_node_runs_pid_column(conn)
            _migrate_node_runs_attempt(conn)
            _migrate_node_runs_usage_columns(conn)
            _migrate_node_runs_reused_from(conn)
            # Must run after every simple column-add migration above so the
            # recreate carries every column forward onto the final shape.
            # Supersedes the older, now-unreachable `_migrate_node_runs_hitl_needed`
            # / `_migrate_node_runs_skipped` recreates: this migration's own
            # unconditional CHECK constraint already includes 'hitl_needed' and
            # 'skipped' alongside 'paused', so a pre-'paused' database jumps
            # straight to the final status set in this single recreate.
            _migrate_node_runs_paused_status(conn)
            # After the recreate above, whose explicit column list would drop
            # these columns on a pre-'paused' database.
            _migrate_node_runs_history_columns(conn)
            _migrate_node_runs_recovery_columns(conn)
            _migrate_node_runs_item_key(conn)
            _migrate_node_runs_recovery_outputs(conn)
            # After every node_runs column-add and recreate above: it rebuilds
            # the table from its own current shape, so it must see the final
            # column set.
            _migrate_node_runs_recovering_status(conn)
            _migrate_node_runs_waiting_for_batch_status(conn)
            # After the last node_runs recreate, so no rebuild can drop the column.
            _migrate_node_runs_assumed(conn)
            _migrate_node_runs_served_by(conn)
            _migrate_node_runs_batch_job_id(conn)
            _migrate_node_runs_prompt_resolution(conn)
            _migrate_node_runs_workspace_change(conn)
            _migrate_runs_entry_plan_columns(conn)
            ensure_blob_refs_table(conn)
            _migrate_paused_nodes_table(conn)
            _migrate_batch_jobs_table(conn)
            _migrate_node_run_output_chunks(conn)
            # Must run after the chunk-table-create migration so pre-headline
            # DBs get the widened stream CHECK on the existing table.
            _migrate_output_chunks_headline_stream(conn)
            _migrate_node_run_usage_table(conn)
            _migrate_node_run_usage_cache_lapse_columns(conn)
            _migrate_node_run_turns_table(conn)
            _migrate_node_run_offered_context_table(conn)
            _migrate_node_run_usage_session_scope_columns(conn)
            _migrate_node_run_usage_partial_columns(conn)
            # After every node_run_usage column-add, so the rebuild carries them all.
            _migrate_node_run_usage_agent_router_kind(conn)
            _migrate_node_run_offered_context_prefix_components(conn)
            _migrate_node_run_transcripts_table(conn)
            _migrate_node_created_links_table(conn)
            ensure_snapshot_table(conn)

    # ------------------------------------------------------------------
    # Branches (REQ-PIPELINE-008 D1)
    # ------------------------------------------------------------------

    def create_branch(
        self,
        pipeline_id: str,
        branch_name: str,
        max_concurrent_runs: int = 1,
        on_cap_reached: OnCapReached = OnCapReached.QUEUE,
    ) -> dict:
        """Create a new branch record.

        Raises:
            ValueError: if `on_cap_reached` is not a recognised enum value.
            sqlite3.IntegrityError: if `(pipeline_id, branch_name)` is not unique
                or if `max_concurrent_runs <= 0`.
        """
        policy = OnCapReached(on_cap_reached).value
        branch_id = new_branch_id()
        created_at = now_iso8601()
        with self._lock, self._connect() as conn:
            conn.execute(
                "INSERT INTO branches "
                "(id, pipeline_id, branch_name, max_concurrent_runs, on_cap_reached, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (branch_id, pipeline_id, branch_name, max_concurrent_runs, policy, created_at),
            )
        return {
            "id": branch_id,
            "pipeline_id": pipeline_id,
            "branch_name": branch_name,
            "max_concurrent_runs": max_concurrent_runs,
            "on_cap_reached": policy,
            "created_at": created_at,
        }

    def get_branch(self, pipeline_id: str, branch_name: str) -> dict | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM branches WHERE pipeline_id = ? AND branch_name = ?",
                (pipeline_id, branch_name),
            ).fetchone()
        return dict(row) if row is not None else None

    def get_branch_by_id(self, branch_id: str) -> dict | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM branches WHERE id = ?",
                (branch_id,),
            ).fetchone()
        return dict(row) if row is not None else None

    def get_or_create_branch(
        self,
        pipeline_id: str,
        branch_name: str,
        max_concurrent_runs: int = 1,
        on_cap_reached: OnCapReached = OnCapReached.QUEUE,
    ) -> dict:
        """Return existing branch or create one; idempotent on concurrent creation."""
        existing = self.get_branch(pipeline_id, branch_name)
        if existing is not None:
            return existing
        try:
            return self.create_branch(pipeline_id, branch_name, max_concurrent_runs, on_cap_reached)
        except sqlite3.IntegrityError:
            # Another process created the branch between the read and the insert.
            existing = self.get_branch(pipeline_id, branch_name)
            if existing is None:
                raise
            return existing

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
                "SELECT * FROM runs WHERE branch_id = ? AND status IN ('running', 'paused') "
                "ORDER BY start_timestamp ASC LIMIT 1",
                (branch_id,),
            ).fetchone()
        return dict(row) if row is not None else None

    # ------------------------------------------------------------------
    # Runs (REQ-PIPELINE-008 AC-001, AC-002, AC-007, AC-008, AC-009)
    # ------------------------------------------------------------------

    def create_run(
        self,
        pipeline_id: str,
        branch_id: str,
        trigger_source: TriggerSource | str,
        dag_snapshot_id: str,
        parent_run_id: str | None = None,
        trigger_metadata: str | None = None,
        invocation_context: str | None = None,
        binding_profile: str | None = None,
        non_interactive: bool = False,
        is_continuation: bool = False,
        continuation_rerun: Sequence[str] | None = None,
    ) -> dict:
        """Create a new run on a branch.

        REQ-PIPELINE-134: `is_continuation` marks the run as the continuation of
        the failed or cancelled run named by `parent_run_id`; `continuation_rerun`
        lists the node ids the request named for a rerun.

        Assigns `run_number` atomically per `pipeline_id` via a
        `BEGIN IMMEDIATE` transaction guarded by the process-level lock.
        Branch is NOT part of the assignment key (REQ-SERVER-016 OQ-001):
        the counter is a single per-pipeline sequence so logs, URLs, and
        UI rendering can use a stable per-pipeline number across branches.
        `status` starts as `pending` (AC-003 entry); `end_timestamp` is
        NULL until the run reaches a terminal state.

        Raises:
            ValueError: if `trigger_source` is not a recognised enum value.
            sqlite3.IntegrityError: if `branch_id` or `parent_run_id` do not exist.
        """
        trigger_value = TriggerSource(trigger_source).value
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                run = self._insert_run_row(
                    conn,
                    RunStatus.PENDING,
                    pipeline_id=pipeline_id,
                    branch_id=branch_id,
                    trigger_source=trigger_value,
                    dag_snapshot_id=dag_snapshot_id,
                    parent_run_id=parent_run_id,
                    trigger_metadata=trigger_metadata,
                    invocation_context=invocation_context,
                    binding_profile=binding_profile,
                    non_interactive=non_interactive,
                    is_continuation=is_continuation,
                    continuation_rerun=continuation_rerun,
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()
        return run

    def activate_run(
        self,
        *,
        pipeline_id: str,
        branch_id: str,
        max_concurrent_runs: int,
        on_cap_reached: OnCapReached,
        trigger_source: TriggerSource | str,
        dag_snapshot_id: str,
        trigger_metadata: str | None = None,
        concurrency_key: str | None = None,
    ) -> dict | None:
        """Apply the lane's cap and create the run row in one transaction.

        The cap counts the active runs of the branch, restricted to those of
        *concurrency_key* when the run has one (REQ-PIPELINE-140). Returns a
        ``running`` run; a ``pending`` one when the policy queues it; ``None``
        when it drops an unkeyed activation.

        Raises:
            ConcurrencyKeyHeld: the policy drops a keyed activation.
        """
        trigger_value = TriggerSource(trigger_source).value
        scope = "branch_id = ? AND status IN ('running', 'paused')"
        parameters: tuple[str, ...] = (branch_id,)
        if concurrency_key is not None:
            scope += " AND concurrency_key = ?"
            parameters += (concurrency_key,)
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                active = conn.execute(
                    f"SELECT id FROM runs WHERE {scope} ORDER BY start_timestamp ASC", parameters
                ).fetchall()
                status: RunStatus | None = RunStatus.RUNNING
                if len(active) >= max_concurrent_runs:
                    if on_cap_reached == OnCapReached.DROP:
                        status = None
                    elif on_cap_reached == OnCapReached.QUEUE:
                        status = RunStatus.PENDING
                    else:
                        conn.execute(
                            "UPDATE runs SET status = ?, end_timestamp = ? WHERE id = ?",
                            (RunStatus.CANCELLED.value, now_iso8601(), active[0]["id"]),
                        )
                run = None
                if status is not None:
                    run = self._insert_run_row(
                        conn,
                        status,
                        pipeline_id=pipeline_id,
                        branch_id=branch_id,
                        trigger_source=trigger_value,
                        dag_snapshot_id=dag_snapshot_id,
                        trigger_metadata=trigger_metadata,
                        concurrency_key=concurrency_key,
                    )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()
        if run is None and concurrency_key is not None:
            raise ConcurrencyKeyHeld(concurrency_key, active[0]["id"])
        return run

    def _insert_run_row(
        self,
        conn: sqlite3.Connection,
        status: RunStatus,
        *,
        pipeline_id: str,
        branch_id: str,
        trigger_source: str,
        dag_snapshot_id: str,
        parent_run_id: str | None = None,
        trigger_metadata: str | None = None,
        invocation_context: str | None = None,
        binding_profile: str | None = None,
        non_interactive: bool = False,
        is_continuation: bool = False,
        continuation_rerun: Sequence[str] | None = None,
        concurrency_key: str | None = None,
    ) -> dict:
        """Insert a `runs` row on *conn*, inside the caller's open transaction."""
        run_id = new_run_id()
        started_at = now_iso8601()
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
            "invocation_context, binding_profile, non_interactive, "
            "is_continuation, continuation_rerun, concurrency_key) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                run_id,
                pipeline_id,
                branch_id,
                next_number,
                trigger_source,
                trigger_metadata,
                dag_snapshot_id,
                parent_run_id,
                status.value,
                started_at,
                None,
                None,
                invocation_context,
                binding_profile,
                1 if non_interactive else 0,
                1 if is_continuation else 0,
                json.dumps(list(continuation_rerun)) if continuation_rerun else None,
                concurrency_key,
            ),
        )
        return {
            "id": run_id,
            "pipeline_id": pipeline_id,
            "branch_id": branch_id,
            "run_number": next_number,
            "trigger_source": trigger_source,
            "trigger_metadata": trigger_metadata,
            "dag_snapshot_id": dag_snapshot_id,
            "parent_run_id": parent_run_id,
            "status": status.value,
            "start_timestamp": started_at,
            "end_timestamp": None,
            "failure_reason": None,
            "invocation_context": invocation_context,
            "binding_profile": binding_profile,
            "non_interactive": 1 if non_interactive else 0,
            "is_continuation": 1 if is_continuation else 0,
            "end_status": None,
            "end_message": None,
        }

    def get_run(self, run_id: str) -> dict | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM runs WHERE id = ?",
                (run_id,),
            ).fetchone()
        return dict(row) if row is not None else None

    def run_spend_cap_tokens(self, run_id: str) -> int | None:
        """Return the run's cap on measured tokens, or None for an uncapped run (REQ-PIPELINE-152)."""
        with self._connect() as conn:
            row = conn.execute(
                "SELECT spend_cap_tokens FROM runs WHERE id = ?", (run_id,)
            ).fetchone()
        return row["spend_cap_tokens"] if row is not None else None

    def run_measured_tokens(self, run_id: str) -> int:
        """Return the tokens the run and its earlier attempts reported so far (REQ-PIPELINE-152).

        The total of input, output, cache-creation, cache-read and thinking tokens of
        every reported `node_run_usage` entry. A retry and a continuation spend under the cap
        of the run they follow, so the attempts `run_chain` puts before this one count too.
        """
        with self._connect() as conn:

            def fetch_run(attempt_id: str) -> sqlite3.Row | None:
                return conn.execute(
                    "SELECT id, parent_run_id, pipeline_id, trigger_source, is_continuation "
                    "FROM runs WHERE id = ?",
                    (attempt_id,),
                ).fetchone()

            run = fetch_run(run_id)
            attempts = earlier_attempts(run, fetch_run) if run is not None else []
            chain_ids = [run_id, *(attempt["id"] for attempt in attempts)]
            placeholders = ",".join("?" for _ in chain_ids)
            row = conn.execute(
                "SELECT COALESCE(SUM(COALESCE(usage_input_tokens, 0) "
                "+ COALESCE(usage_output_tokens, 0) "
                "+ COALESCE(usage_cache_creation_tokens, 0) "
                "+ COALESCE(usage_cache_read_tokens, 0) "
                "+ COALESCE(usage_thinking_tokens, 0)), 0) AS total "
                f"FROM node_run_usage WHERE run_id IN ({placeholders}) AND usage_reported = 1",
                chain_ids,
            ).fetchone()
        return int(row["total"])

    def session_measured_tokens(
        self, run_id: str, node_id: str, variable_scope: str, attempt: int
    ) -> tuple[int, bool]:
        """Return the tokens one attempt of a node measured, and whether that is its whole spend.

        The spend is whole only when there is an invocation, and every one of them reported a
        token count and was not ended by the engine. Otherwise the ledger holds only what was
        seen (REQ-PIPELINE-152).
        """
        with self._connect() as conn:
            node_runs = conn.execute(
                "SELECT id FROM node_runs WHERE run_id = ? AND node_id = ? "
                "AND variable_scope = ? AND attempt = ?",
                (run_id, node_id, variable_scope, attempt),
            ).fetchall()
            usage = measured_token_usage(conn, [row["id"] for row in node_runs])
        return usage.tokens or 0, usage.whole

    def record_run_termination_cause(self, run_id: str, cause: str) -> None:
        """Record why the server is about to end the run's engine worker (REQ-BUG-034).

        Written before the SIGTERM so the worker, which is signalled the same way for
        a cancel and for a run timeout, can name the cause of the usage it records.
        Only the causes the server itself knows are accepted.
        """
        if cause not in SERVER_REQUESTED_TERMINATION_CAUSES:
            raise ValueError(
                f"termination cause must be one of {sorted(SERVER_REQUESTED_TERMINATION_CAUSES)}, "
                f"got {cause!r}"
            )
        with self._connect() as conn:
            conn.execute("UPDATE runs SET termination_cause = ? WHERE id = ?", (cause, run_id))

    def list_runs_for_branch(self, branch_id: str) -> list[dict]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM runs WHERE branch_id = ? ORDER BY run_number ASC",
                (branch_id,),
            ).fetchall()
        return [dict(row) for row in rows]

    def list_descendant_runs(self, run_id: str) -> list[dict]:
        """Return the direct children of a run via `parent_run_id` (AC-009).

        A mid-pipeline `watch` handoff terminates the upstream run and
        spawns a new run on the watched branch with `parent_run_id` set
        to the upstream run's id; this query surfaces those children.
        Transitive lineage traversal (walking multiple hops) is left to
        callers.
        """
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM runs WHERE parent_run_id = ? ORDER BY start_timestamp ASC",
                (run_id,),
            ).fetchall()
        return [dict(row) for row in rows]

    def transition_run(
        self,
        run_id: str,
        new_status: RunStatus | str,
        end_timestamp: str | None = None,
        failure_reason: str | None = None,
        failure_kind: "RunFailureKind | str | None" = None,
        validation_errors: Sequence[Mapping[str, str]] | None = None,
    ) -> dict:
        """Transition a run's status, enforcing the AC-003 state machine.

        Terminal transitions (`completed`, `failed`, `cancelled`, `incomplete`) auto-set
        `end_timestamp` to now if the caller did not supply one. Leaving a
        terminal state is forbidden and raises `InvalidStateTransition`.
        Passing an explicit `end_timestamp` on a non-terminal transition
        is rejected with `ValueError` to keep AC-003's "nullable until
        terminal" invariant clean for downstream consumers.

        REQ-PIPELINE-056: `failure_reason` and `failure_kind` record why the run
        failed. Before this, the method took no failure arguments at all, so the
        CLI-direct path could only stamp `failed` with an empty reason. The
        reason is sanitized at this write point exactly like
        `transition_node_run` does (bug-006), so an unbounded or secret-bearing
        stderr never lands in an operator-facing field. Both are rejected on a
        completed or cancelled target: a completed run carries no failure.

        REQ-PLATFORM-075: `validation_errors` is the structured form of a
        startup refusal, a list of `{"reason", "remedy"}`. It is only valid with
        `failure_kind == configuration_error`, and each reason and remedy is
        sanitized like `failure_reason` before it is stored.

        REQ-PIPELINE-112: a `completed` request settles as `incomplete` when the
        run row carries a verdict the engine recorded with
        `record_run_verdict` as failing. The supervisor that observes a clean
        engine exit therefore needs no knowledge of the verdict; the store
        applies it at the one place every supervisor's completion passes
        through.

        Raises:
            InvalidStateTransition: if the transition violates AC-003.
            ValueError: if `end_timestamp` is provided for a non-terminal target,
                or if a failure argument is provided for a non-failed target.
            EntityNotFound: if `run_id` does not exist.
        """
        target = RunStatus(new_status)
        if target not in _TERMINAL_RUN_STATUSES and end_timestamp is not None:
            raise ValueError(
                f"end_timestamp may only be set on terminal transitions (got target={target.value})"
            )
        if target not in (RunStatus.FAILED, RunStatus.INCOMPLETE) and (
            failure_reason is not None or failure_kind is not None
        ):
            raise ValueError(
                f"failure_reason/failure_kind may only be set when transitioning "
                f"to failed or incomplete (got target={target.value})"
            )
        effective_reason = (
            _sanitize_failure_message(failure_reason) if failure_reason is not None else None
        )
        effective_kind = RunFailureKind(failure_kind).value if failure_kind is not None else None
        if validation_errors is not None and effective_kind != (
            RunFailureKind.CONFIGURATION_ERROR.value
        ):
            raise ValueError(
                "validation_errors may only be set together with failure_kind=configuration_error"
            )
        effective_validation_errors = (
            json.dumps(
                [
                    {
                        "reason": _sanitize_failure_message(str(entry["reason"])),
                        "remedy": _sanitize_failure_message(str(entry["remedy"])),
                    }
                    for entry in validation_errors
                ]
            )
            if validation_errors is not None
            else None
        )
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT * FROM runs WHERE id = ?",
                    (run_id,),
                ).fetchone()
                if row is None:
                    raise EntityNotFound(f"run not found: {run_id}")
                current = RunStatus(row["status"])
                if target is RunStatus.COMPLETED and row["failure_kind"] in (
                    RunFailureKind.VERDICT_FAILED.value,
                    RunFailureKind.HALTED.value,
                ):
                    target = RunStatus.INCOMPLETE
                if target not in _VALID_RUN_TRANSITIONS[current]:
                    raise InvalidStateTransition(
                        f"run {run_id}: {current.value} -> {target.value} is not permitted"
                    )
                effective_end = end_timestamp
                if target in _TERMINAL_RUN_STATUSES and effective_end is None:
                    effective_end = now_iso8601()
                conn.execute(
                    "UPDATE runs SET status = ?, "
                    "end_timestamp = COALESCE(?, end_timestamp), "
                    "failure_reason = COALESCE(?, failure_reason), "
                    "failure_kind = COALESCE(?, failure_kind), "
                    "validation_errors = COALESCE(?, validation_errors) "
                    "WHERE id = ?",
                    (
                        target.value,
                        effective_end,
                        effective_reason,
                        effective_kind,
                        effective_validation_errors,
                        run_id,
                    ),
                )
                conn.commit()
                updated = dict(row)
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()
        updated["status"] = target.value
        if effective_end is not None:
            updated["end_timestamp"] = effective_end
        if effective_reason is not None:
            updated["failure_reason"] = effective_reason
        if effective_kind is not None:
            updated["failure_kind"] = effective_kind
        return updated

    def record_run_verdict(self, run_id: str, failing_reason: str | None) -> None:
        """Record the outcome of the pipeline's deciding node on a running run.

        REQ-PIPELINE-112: written by the engine once the DAG has drained.
        `failing_reason` is "<node>: <reason>" for a failing verdict, which is
        stored in `failure_reason` with kind `verdict_failed` so that the
        supervisor's later `completed` transition settles the run as
        `incomplete` (see `transition_run`). A passing verdict (`None`) clears a
        failing one an earlier attempt of the same run recorded, so a re-run
        that now passes ends `completed`.
        """
        reason = _sanitize_failure_message(failing_reason) if failing_reason is not None else None
        kind = RunFailureKind.VERDICT_FAILED.value if failing_reason is not None else None
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute("SELECT status FROM runs WHERE id = ?", (run_id,)).fetchone()
                if row is None:
                    raise EntityNotFound(f"run not found: {run_id}")
                if reason is not None:
                    conn.execute(
                        "UPDATE runs SET failure_reason = ?, failure_kind = ? WHERE id = ?",
                        (reason, kind, run_id),
                    )
                else:
                    conn.execute(
                        "UPDATE runs SET failure_reason = NULL, failure_kind = NULL "
                        "WHERE id = ? AND failure_kind = ?",
                        (run_id, RunFailureKind.VERDICT_FAILED.value),
                    )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def record_run_ending(self, run_id: str, status: str, message: str) -> None:
        """Record the ending a node declared for the run (REQ-PIPELINE-126 AC-004).

        `status` is `completed`, `halted` or `failed`; the run row carries it with
        the node's `message`. A `halted` ending also records the message as the
        failure reason with kind `halted`, so the supervisor's later `completed`
        transition settles the run as `incomplete` (see `transition_run`) -- the
        existing terminal status for a deliberate non-delivery. A `failed` ending
        is settled by the failure the engine then raises, carrying the same message.
        """
        if status not in ("completed", "halted", "failed"):
            raise ValueError(f"unknown run ending status '{status}'")
        reason = _sanitize_failure_message(message)
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute("SELECT status FROM runs WHERE id = ?", (run_id,)).fetchone()
                if row is None:
                    raise EntityNotFound(f"run not found: {run_id}")
                conn.execute(
                    "UPDATE runs SET end_status = ?, end_message = ? WHERE id = ?",
                    (status, reason, run_id),
                )
                if status == "halted":
                    conn.execute(
                        "UPDATE runs SET failure_reason = ?, failure_kind = ? WHERE id = ?",
                        (reason, RunFailureKind.HALTED.value, run_id),
                    )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def mark_run_non_interactive(self, run_id: str) -> None:
        """Record that the run has no human, for a run row a launcher created without the flag."""
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("UPDATE runs SET non_interactive = 1 WHERE id = ?", (run_id,))
                conn.commit()
            finally:
                conn.close()

    def run_is_non_interactive(self, run_id: str) -> bool:
        """Whether the run was started non-interactive (REQ-PIPELINE-126 AC-003)."""
        run = self.get_run(run_id)
        return run is not None and bool(run.get("non_interactive"))

    def record_run_overlays(self, run_id: str, overlays: list[dict]) -> None:
        """Record the project overlays a pipeline of this run applied (REQ-PIPELINE-120).

        Each entry is `{file, content_hash, changed_node_ids, pack, pipeline,
        field_changes}`. A run tree
        shares one run row, so entries accumulate across the run's pipelines; an
        entry for a file already recorded is replaced, which keeps a resumed run
        from listing the same overlay twice.
        """
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT applied_overlays FROM runs WHERE id = ?", (run_id,)
                ).fetchone()
                if row is None:
                    raise ValueError(f"run '{run_id}' does not exist")
                recorded = {
                    entry["file"]: entry for entry in json.loads(row["applied_overlays"] or "[]")
                }
                recorded.update({entry["file"]: entry for entry in overlays})
                conn.execute(
                    "UPDATE runs SET applied_overlays = ? WHERE id = ?",
                    (json.dumps(list(recorded.values()), sort_keys=True), run_id),
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def record_run_agent_context_sources(self, run_id: str, by_pipeline: dict[str, dict]) -> None:
        """Record each node's effective agent-context sources and levels (REQ-PIPELINE-124).

        `by_pipeline` maps a pipeline id to `{node id: {field: {value, level}}}`.
        A run tree shares one run row, so pipelines merge into it; a pipeline
        already recorded (a resumed run) has its entry replaced.
        """
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT agent_context_sources FROM runs WHERE id = ?", (run_id,)
                ).fetchone()
                if row is None:
                    raise ValueError(f"run '{run_id}' does not exist")
                recorded = json.loads(row["agent_context_sources"] or "{}")
                recorded.update(by_pipeline)
                conn.execute(
                    "UPDATE runs SET agent_context_sources = ? WHERE id = ?",
                    (json.dumps(recorded, sort_keys=True), run_id),
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def get_run_config_record(self, run_id: str) -> dict:
        """The decoded `runs.resolved_config` of *run_id*: `{"sources", "source_files", "pipelines", "retry_budgets", "repositories", "repositories_refused"}`.

        Empty sections when nothing is recorded or the run does not exist. `repositories` is
        None until the run records its declared-repository snapshot (REQ-PIPELINE-153), and
        `repositories_refused` None until the run records a refusal of the declaration
        (REQ-PIPELINE-156).
        """
        row = self.get_run(run_id) or {}
        recorded = json.loads(row.get("resolved_config") or "{}")
        return {
            "sources": recorded.get("sources") or {},
            "source_files": recorded.get("source_files") or {},
            "pipelines": recorded.get("pipelines") or {},
            "retry_budgets": recorded.get("retry_budgets") or {},
            "repositories": recorded.get("repositories"),
            "repositories_refused": recorded.get("repositories_refused"),
            "owner_links": recorded.get("owner_links"),
        }

    def record_owner_links(self, run_id: str, owner_links: list[dict]) -> None:
        """Record the owner links the run discovered at its start (REQ-PIPELINE-154).

        The first recorded set wins, so a resume or a nested pipeline never widens what the run
        may reach.

        Raises:
            ValueError: When the run does not exist.
        """
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT resolved_config FROM runs WHERE id = ?", (run_id,)
                ).fetchone()
                if row is None:
                    raise ValueError(f"run '{run_id}' does not exist")
                recorded = json.loads(row["resolved_config"] or "{}")
                recorded.setdefault("owner_links", owner_links)
                conn.execute(
                    "UPDATE runs SET resolved_config = ? WHERE id = ?",
                    (json.dumps(recorded, sort_keys=True), run_id),
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def record_node_created_links(
        self, workspace: str, link_paths: list[str], run_id: str | None, node_id: str
    ) -> None:
        """Record symlinks a node left behind in *workspace*; a link recorded earlier keeps its first record (REQ-PIPELINE-154)."""
        recorded_at = now_iso8601()
        with self._lock:
            conn = self._connect()
            try:
                conn.executemany(
                    "INSERT OR IGNORE INTO node_created_links "
                    "(workspace, link_path, run_id, node_id, recorded_at) VALUES (?, ?, ?, ?, ?)",
                    [(workspace, path, run_id, node_id, recorded_at) for path in link_paths],
                )
                conn.commit()
            finally:
                conn.close()

    def node_created_links(self, workspace: str) -> list[str]:
        """The symlink paths nodes left behind in *workspace*, across every run (REQ-PIPELINE-154)."""
        with self._lock:
            conn = self._connect()
            try:
                rows = conn.execute(
                    "SELECT link_path FROM node_created_links WHERE workspace = ?", (workspace,)
                ).fetchall()
            finally:
                conn.close()
        return [row["link_path"] for row in rows]

    def get_run_resolved_config(
        self, run_id: str, pipeline_id: str | None = None
    ) -> dict[str, dict[str, str]]:
        """The settings *run_id* resolved, each as `{"value", "origin"}`; the run's immutable record.

        With *pipeline_id*, that pipeline's settings keyed by setting id; without it, every
        pipeline of the run tree keyed by pipeline id. Empty when the run recorded none.
        """
        pipelines = self.get_run_config_record(run_id)["pipelines"]
        return dict(pipelines.get(pipeline_id, {})) if pipeline_id is not None else pipelines

    def record_run_config(
        self,
        run_id: str,
        pipeline_id: str,
        settings: dict[str, dict[str, str]],
        source_snapshot: dict[str, dict[str, object]] | None = None,
        retry_budgets: dict[str, dict] | None = None,
        source_files: dict[str, list[dict[str, str]]] | None = None,
        repositories: dict[str, dict[str, object]] | None = None,
        repositories_refused: str | None = None,
    ) -> None:
        """Record a pipeline's resolved settings, any new source snapshot and its retry budgets (REQ-PIPELINE-141, REQ-PIPELINE-145).

        *source_files* is the per-file report of each pack's snapshot (which declared files were
        included or excluded and why); it is kept with the snapshot, so a pack already snapshotted
        keeps its report.

        A run tree shares one run row: pipelines merge into it, and a pack already
        snapshotted keeps its snapshot, so a nested pipeline or a resume never replaces what
        the root run read. Settings are keyed by the pipeline's own id and merge per setting,
        the first recorded value winning, so two invocations of one pipeline in a tree share
        one entry. A retry budget a node takes from a setting is recorded under
        `retry_budgets`, keyed by the pipeline's id and the node's id, the same way.

        *repositories* is the declared repository snapshot the run read at its start
        (REQ-PIPELINE-153); the first recorded snapshot wins, so a resume or a nested
        pipeline never widens what the run may reach. *repositories_refused* is the reason the
        declaration was refused at run start (REQ-PIPELINE-156); the first recorded refusal wins
        and is never cleared, so a later record cannot turn a refused declaration into a grant.
        """
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT resolved_config FROM runs WHERE id = ?", (run_id,)
                ).fetchone()
                if row is None:
                    raise ValueError(f"run '{run_id}' does not exist")
                recorded = json.loads(row["resolved_config"] or "{}")
                if repositories is not None:
                    recorded.setdefault("repositories", repositories)
                if repositories_refused is not None:
                    recorded.setdefault("repositories_refused", repositories_refused)
                sources = recorded.setdefault("sources", {})
                for pack, values in (source_snapshot or {}).items():
                    sources.setdefault(pack, values)
                files = recorded.setdefault("source_files", {})
                for pack, report in (source_files or {}).items():
                    files.setdefault(pack, report)
                recorded_settings = recorded.setdefault("pipelines", {}).setdefault(pipeline_id, {})
                for setting_id, resolved in settings.items():
                    recorded_settings.setdefault(setting_id, resolved)
                if retry_budgets:
                    recorded_budgets = recorded.setdefault("retry_budgets", {}).setdefault(
                        pipeline_id, {}
                    )
                    for node_id, budget in retry_budgets.items():
                        recorded_budgets.setdefault(node_id, budget)
                conn.execute(
                    "UPDATE runs SET resolved_config = ? WHERE id = ?",
                    (json.dumps(recorded, sort_keys=True), run_id),
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def record_run_watchdog_state(self, run_id: str, state: dict) -> None:
        """Record whether the run's Agent Watchdog is enabled and active (REQ-CLI-035).

        `state` is `{"enabled": bool, "active": bool, "inactive_reason": str | None}`.
        Recorded once per run by the outermost pipeline; a resumed run records
        the same decision again.
        """
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                updated = conn.execute(
                    "UPDATE runs SET watchdog_state = ? WHERE id = ?",
                    (json.dumps(state, sort_keys=True), run_id),
                )
                if updated.rowcount == 0:
                    raise ValueError(f"run '{run_id}' does not exist")
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def record_workspace_state(self, run_id: str, workspace_state: str) -> None:
        """Record the JSON workspace record of ``run_id`` taken when it ended (REQ-PIPELINE-134).

        Written once by the engine when a run ends `failed` or `cancelled`, so
        `runs.continue` can compare it with the present state. The column
        belongs to no status transition: it is metadata of the run's ending,
        and a later write replaces an earlier one.
        """
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    "UPDATE runs SET workspace_state = ? WHERE id = ?", (workspace_state, run_id)
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def capture_run_origin(self, run_id: str, origin_url: str | None) -> None:
        """Record the workspace origin of ``run_id`` once.

        First write wins: a sub-run or a resumed run shares the run row and
        must keep the value read before the run's first node started, so a
        later capture never replaces it. ``None`` is recorded as an empty
        string so a workspace without an origin is not re-read either.
        """
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute("SELECT origin_url FROM runs WHERE id = ?", (run_id,)).fetchone()
                if row is None:
                    raise ValueError(f"run '{run_id}' does not exist")
                if row["origin_url"] is None:
                    conn.execute(
                        "UPDATE runs SET origin_url = ? WHERE id = ?", (origin_url or "", run_id)
                    )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def get_run_origin_url(self, run_id: str) -> str | None:
        """Return the workspace origin captured for ``run_id``, or ``None``.

        ``None`` means the run has no origin to reach: an unknown run, or a run
        whose workspace had none. A database fault is not hidden behind ``None``;
        it raises, so the caller can tell a missing origin from a broken store.
        """
        conn = self._connect()
        try:
            row = conn.execute("SELECT origin_url FROM runs WHERE id = ?", (run_id,)).fetchone()
        finally:
            conn.close()
        return (row["origin_url"] or None) if row is not None else None

    def set_run_result(self, run_id: str, result: str) -> None:
        """Persist the resolved run result on the run row.

        Written by the engine at successful run completion: the output of the
        result-marked node run(s) actually traversed, else the traversed sink
        node runs in completion order. Clients (CLI result block, UI) read it
        back instead of re-deriving the DAG traversal.
        """
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                cursor = conn.execute(
                    "UPDATE runs SET result = ? WHERE id = ?",
                    (result, run_id),
                )
                if cursor.rowcount == 0:
                    raise ValueError(f"run '{run_id}' does not exist")
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    # ------------------------------------------------------------------
    # Node runs (REQ-PIPELINE-008 AC-004, AC-005)
    # ------------------------------------------------------------------

    def create_node_run(
        self,
        run_id: str,
        node_id: str,
        short_id: str | None = None,
        variable_scope: str | None = None,
        pack_revision: str | None = None,
        attempt: int = 1,
        node_identity: str | None = None,
        definition_hash: str | None = None,
        execution_root_commit: str | None = None,
        sub_run_depth: int = 0,
        binding_profile: str | None = None,
        node_type: str | None = None,
        replay_seed: SnapshotSeed | None = None,
        item_key: str | None = None,
    ) -> dict:
        """Create a node run record under the given run.

        REQ-BUG-021: `item_key` is the fan-out branch's index path for a node
        executed inside a fan-out branch (for example `by_language/1`), and
        `None` for every top-level node.

        REQ-PIPELINE-108: a `replay_seed` records the node run's replay snapshot
        row (with the workspace diff captured at node start) right after the row
        is created; capture is best-effort and never fails node creation.

        REQ-SERVER-039: `node_identity`, `definition_hash`,
        `execution_root_commit`, `sub_run_depth` and `node_type` are the node-history
        stamp, resolved by the engine per attempt and never re-read.

        A node run starts in `running`; there is no `pending` state at the
        node level (REQ-PIPELINE-008 D5). Concurrent creation from multiple
        threads produces independent rows under the same `run_id`; writes
        serialise through the process lock and SQLite's writer lock, so
        sibling updates never corrupt each other's rows (AC-005).

        REQ-PIPELINE-029: `node_id` is the engine's storage key (UUID when the
        YAML node declared a `uuid:` sibling, otherwise the YAML dict key).
        `short_id` is the author-facing dict-key alias, persisted alongside so
        server-side reads can map the row back to the DAG snapshot's short-ID
        key without re-parsing YAML. Leave `short_id` unset when storage_key
        already IS the short ID (i.e. no `uuid:` sibling); readers fall back
        to `node_id` in that case.

        REQ-PIPELINE-030 (arch-002): `variable_scope` is the run-scoped variable
        store namespace this node's inputs and outputs are written under. It
        equals `run_id` for a node of the triggered pipeline, and the invoking
        node's qualified namespace for a node inside a subpipeline. Always pass
        it — every call site does, so a row's scope is never inferred. Leaving it
        unset writes NULL, which readers treat as the bare `run_id` purely so
        rows written before the column existed remain readable (bug-011).

        REQ-PLATFORM-037 AC-005: `pack_revision` is the content-addressed
        identity of the node's own pack, resolved by the caller (via
        `pack_resolution.resolve_pack_revision`) at the moment this *attempt*
        is created -- not read back later. This row's attempt is what "no
        earlier than the next node attempt" is measured against: a pack edit
        made after this row was written can never change what it records,
        because nothing here re-resolves it. `None` for a node that belongs to
        no pack.

        REQ-EXTENSION-026 AC-001: `attempt` is the 1-indexed bounded-retry
        attempt number this row records. Every existing call site omits it
        and gets the default `1`, so a node with no `retry:` block is
        unaffected. A retried node's caller passes the current attempt number
        so each attempt gets its own row rather than the single-row-reused
        AC-008 agent-output-retry loop.

        Raises:
            sqlite3.IntegrityError: if `run_id` does not exist.
        """
        node_run_id = new_node_run_id()
        started_at = now_iso8601()
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    "INSERT INTO node_runs "
                    "(id, run_id, node_id, short_id, status, start_timestamp, "
                    "end_timestamp, variable_scope, pack_revision, attempt, "
                    "node_identity, definition_hash, execution_root_commit, "
                    "sub_run_depth, binding_profile, node_type, item_key) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        node_run_id,
                        run_id,
                        node_id,
                        short_id,
                        NodeRunStatus.RUNNING.value,
                        started_at,
                        None,
                        variable_scope,
                        pack_revision,
                        attempt,
                        node_identity,
                        definition_hash,
                        execution_root_commit,
                        sub_run_depth,
                        binding_profile,
                        node_type,
                        item_key,
                    ),
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()
        if replay_seed is not None:
            self.record_replay_snapshot(node_run_id, workspace_diff=replay_seed.workspace_diff)
        return {
            "id": node_run_id,
            "run_id": run_id,
            "node_id": node_id,
            "short_id": short_id,
            "status": NodeRunStatus.RUNNING.value,
            "start_timestamp": started_at,
            "end_timestamp": None,
            "output": None,
            "output_detail": None,
            "variable_scope": variable_scope,
            "pack_revision": pack_revision,
            "attempt": attempt,
            "node_identity": node_identity,
            "definition_hash": definition_hash,
            "execution_root_commit": execution_root_commit,
            "sub_run_depth": sub_run_depth,
            "binding_profile": binding_profile,
            "node_type": node_type,
            "item_key": item_key,
        }

    def create_skipped_node_run(
        self,
        run_id: str,
        node_id: str,
        short_id: str | None = None,
        variable_scope: str | None = None,
        attempt: int = 1,
        pack_revision: str | None = None,
        node_identity: str | None = None,
        definition_hash: str | None = None,
        execution_root_commit: str | None = None,
        sub_run_depth: int = 0,
        binding_profile: str | None = None,
        node_type: str | None = None,
        item_key: str | None = None,
        skip_reason: str | None = None,
    ) -> dict:
        """Create a node run already in the terminal `skipped` state (REQ-PIPELINE-021).

        `item_key` carries the same meaning as in :meth:`create_node_run`
        (REQ-BUG-021): a node its edge condition skips inside a fan-out branch
        records its skip under that branch's key.

        Unlike :meth:`create_node_run`, a skipped node never enters `running`:
        its `when` gate (or an upstream node's gate) evaluated falsy at startup,
        so no handler runs. The row is written directly as `skipped` with
        `start_timestamp` == `end_timestamp` (the node consumed no wall time),
        which the server's poll loop broadcasts as a `node_run_state_changed`
        event with status `skipped` (AC-004).

        `variable_scope` carries the same meaning as in :meth:`create_node_run`.
        `attempt` carries the same meaning too (REQ-EXTENSION-026); every
        existing call site omits it and gets the default `1`.

        `skip_reason` says why the engine refused to start the node (a spend cap) and
        is stored in the row's `failure_reason`, never in `output`: a skipped node
        produced nothing. An ordinary skip carries none.

        The node-history stamp (`pack_revision` through `node_type`) is
        the one :meth:`create_node_run` takes (REQ-SERVER-039), so a skipped
        execution is listed under its node identity like any other.

        Raises:
            sqlite3.IntegrityError: if `run_id` does not exist.
        """
        node_run_id = new_node_run_id()
        timestamp = now_iso8601()
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    "INSERT INTO node_runs "
                    "(id, run_id, node_id, short_id, status, start_timestamp, "
                    "end_timestamp, variable_scope, attempt, pack_revision, "
                    "node_identity, definition_hash, execution_root_commit, "
                    "sub_run_depth, binding_profile, node_type, item_key, failure_reason) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        node_run_id,
                        run_id,
                        node_id,
                        short_id,
                        NodeRunStatus.SKIPPED.value,
                        timestamp,
                        timestamp,
                        variable_scope,
                        attempt,
                        pack_revision,
                        node_identity,
                        definition_hash,
                        execution_root_commit,
                        sub_run_depth,
                        binding_profile,
                        node_type,
                        item_key,
                        skip_reason,
                    ),
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()
        return {
            "id": node_run_id,
            "run_id": run_id,
            "node_id": node_id,
            "short_id": short_id,
            "status": NodeRunStatus.SKIPPED.value,
            "start_timestamp": timestamp,
            "end_timestamp": timestamp,
            "output": None,
            "output_detail": None,
            "failure_reason": skip_reason,
            "variable_scope": variable_scope,
            "attempt": attempt,
            "pack_revision": pack_revision,
            "node_identity": node_identity,
            "definition_hash": definition_hash,
            "execution_root_commit": execution_root_commit,
            "sub_run_depth": sub_run_depth,
            "binding_profile": binding_profile,
            "node_type": node_type,
            "item_key": item_key,
        }

    def create_reused_node_run(
        self, run_id: str, source_node_run: dict, variable_scope: str | None = None
    ) -> dict:
        """Create a completed node run that takes over *source_node_run* (REQ-PIPELINE-134).

        A continuation executes nothing for a reused node: the row carries the
        source row's recorded result, node-history stamp and prompt resolution (REQ-PIPELINE-143), the source node
        run id in `reused_from_node_run_id`, and no usage row. The source row
        is never modified. A source row an entry plan assumed (REQ-PIPELINE-136)
        stays marked `assumed`, so a later continuation treats it as it treats a
        reused node and the monitor still tells it from a node that ran. `variable_scope` is the scope the continuation holds
        the node's variables under.

        Raises:
            sqlite3.IntegrityError: if `run_id` does not exist.
        """
        node_run_id = new_node_run_id()
        timestamp = now_iso8601()
        copied = {
            name: source_node_run.get(name)
            for name in (
                "node_id",
                "short_id",
                "pack_revision",
                "node_identity",
                "definition_hash",
                "execution_root_commit",
                "binding_profile",
                "node_type",
                "item_key",
                "output",
                "output_detail",
                "prompt_resolution",
            )
        }
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    "INSERT INTO node_runs "
                    "(id, run_id, node_id, short_id, status, start_timestamp, "
                    "end_timestamp, variable_scope, pack_revision, attempt, "
                    "node_identity, definition_hash, execution_root_commit, "
                    "sub_run_depth, binding_profile, node_type, item_key, "
                    "output, output_detail, reused_from_node_run_id, assumed, prompt_resolution) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        node_run_id,
                        run_id,
                        copied["node_id"],
                        copied["short_id"],
                        NodeRunStatus.COMPLETED.value,
                        timestamp,
                        timestamp,
                        variable_scope,
                        copied["pack_revision"],
                        source_node_run.get("attempt") or 1,
                        copied["node_identity"],
                        copied["definition_hash"],
                        copied["execution_root_commit"],
                        (variable_scope or "").count("/"),
                        copied["binding_profile"],
                        copied["node_type"],
                        copied["item_key"],
                        copied["output"],
                        copied["output_detail"],
                        source_node_run["id"],
                        1 if source_node_run.get("assumed") else 0,
                        copied["prompt_resolution"],
                    ),
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()
        return self._inserted_node_run(node_run_id)

    def create_assumed_node_run(
        self,
        run_id: str,
        node_id: str,
        *,
        short_id: str | None = None,
        variable_scope: str | None = None,
        output: str | None = None,
        **stamp: object,
    ) -> dict:
        """Create a completed node run for a node an entry plan assumed (REQ-PIPELINE-136).

        The node executed nothing: the row is `completed` with `assumed = 1`, the
        output the plan supplied, the definition stamp the engine took (so a later
        continuation reuses it as it reuses a reused node), no source node run in
        `reused_from_node_run_id` and no usage row.

        Raises:
            sqlite3.IntegrityError: if `run_id` does not exist.
        """
        node_run_id = new_node_run_id()
        timestamp = now_iso8601()
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    "INSERT INTO node_runs "
                    "(id, run_id, node_id, short_id, status, start_timestamp, end_timestamp, "
                    "variable_scope, pack_revision, attempt, node_identity, definition_hash, "
                    "execution_root_commit, sub_run_depth, binding_profile, node_type, output, "
                    "assumed) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?, 1)",
                    (
                        node_run_id,
                        run_id,
                        node_id,
                        short_id,
                        NodeRunStatus.COMPLETED.value,
                        timestamp,
                        timestamp,
                        variable_scope,
                        stamp.get("pack_revision"),
                        stamp.get("node_identity"),
                        stamp.get("definition_hash"),
                        stamp.get("execution_root_commit"),
                        stamp.get("sub_run_depth", (variable_scope or "").count("/")),
                        stamp.get("binding_profile"),
                        stamp.get("node_type"),
                        output,
                    ),
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()
        return self._inserted_node_run(node_run_id)

    def record_entry_plan(
        self,
        run_id: str,
        record: Mapping[str, Any],
        *,
        started_from_entry_plan: bool = True,
        fresh_over_existing_work: bool = False,
    ) -> None:
        """Record the entry plan of ``run_id`` and mark the run (REQ-PIPELINE-136).

        `started_from_entry_plan` marks a run that starts at an entry plan;
        `fresh_over_existing_work` marks one `fresh: true` started at the first node
        although a state probe reported work.

        Secret-shaped fragments of every text in *record* are redacted and the
        serialized record is capped as `failure_reason` is, for display; the plan the
        engine executes is kept unredacted in `entry_plan_executable`. The rows of the
        source run are never touched.
        """
        encoded = encode_entry_plan_record(record)
        # A run that only records the work its probe reported (`fresh: true`) executes
        # no plan: it starts at the first node.
        executable = encode_executable_entry_plan(record) if started_from_entry_plan else None
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    "UPDATE runs SET entry_plan = ?, entry_plan_executable = ?, "
                    "started_from_entry_plan = ?, fresh_over_existing_work = ? WHERE id = ?",
                    (
                        encoded,
                        executable,
                        1 if started_from_entry_plan else 0,
                        1 if fresh_over_existing_work else 0,
                        run_id,
                    ),
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def get_entry_plan_record(self, run_id: str) -> dict | None:
        """Return the decoded entry-plan record of ``run_id``, or `None` when it has none."""
        run = self.get_run(run_id) or {}
        raw = run.get("entry_plan")
        if not raw:
            return None
        try:
            return json.loads(raw)
        except ValueError:
            return {"truncated": True}

    def get_executable_entry_plan(self, run_id: str) -> dict | None:
        """Return the plan ``run_id`` executes, exactly as recorded, or `None` when it has none."""
        run = self.get_run(run_id) or {}
        raw = run.get("entry_plan_executable")
        return json.loads(raw) if raw else None

    def _inserted_node_run(self, node_run_id: str) -> dict:
        """The node run this store just inserted and committed."""
        node_run = self.get_node_run(node_run_id)
        if node_run is None:
            raise LookupError(f"node run {node_run_id!r} is missing right after its insert")
        return node_run

    def get_node_run(self, node_run_id: str) -> dict | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM node_runs WHERE id = ?",
                (node_run_id,),
            ).fetchone()
        return self._inline_blob_output(dict(row)) if row is not None else None

    def set_node_run_pid(self, node_run_id: str, pid: int) -> None:
        """Record the OS pid of the node's own subprocess (REQ-PIPELINE-073).

        Called once, immediately after the subprocess is spawned, by every
        node executor in `runner.py` that creates a real OS process. This is
        the engine's sole cooperation the pause/restart mechanism needs: a
        `pause_node` request reads this column and signals the pid directly,
        with no further engine involvement. A missing `node_run_id` is a
        silent no-op rather than raising -- an ephemeral (non-persisted)
        execution has no row to update, matching the existing `db_path is
        None` no-op convention used throughout the caller's own module.
        """
        with self._connect() as conn:
            conn.execute(
                "UPDATE node_runs SET pid = ? WHERE id = ?",
                (pid, node_run_id),
            )

    def record_node_run_workspace_change(
        self,
        node_run_id: str,
        workspace_root: str | None,
        files_changed: int | None,
        commits_made: int | None,
        attribution: str,
    ) -> None:
        """Record what a node execution changed in its workspace (REQ-PIPELINE-151).

        Counts are stored only when `attribution` is `attributed`; a `not_attributable` or
        `unknown` row keeps NULL counts so a neighbour's figures are never claimed.
        """
        if attribution not in WORKSPACE_CHANGE_ATTRIBUTIONS:
            raise ValueError(
                f"attribution must be one of {sorted(WORKSPACE_CHANGE_ATTRIBUTIONS)}, "
                f"got {attribution!r}"
            )
        attributed = attribution == "attributed"
        with self._connect() as conn:
            conn.execute(
                "UPDATE node_runs SET workspace_root = ?, workspace_files_changed = ?, "
                "workspace_commits_made = ?, workspace_change_attribution = ? WHERE id = ?",
                (
                    workspace_root,
                    files_changed if attributed else None,
                    commits_made if attributed else None,
                    attribution,
                    node_run_id,
                ),
            )

    def concurrent_workspace_node_runs(
        self, node_run_id: str, workspace_root: str, start: str, end: str | None
    ) -> list[dict]:
        """Other non-container node runs on `workspace_root` whose interval meets [start, end].

        An open interval (`end` None, or a row still running) extends to now. Container node
        types span their children and never count; rows inside the node's own variable-scope
        subtree are its own children, not a concurrent writer.
        """
        own = self.get_node_run(node_run_id)
        own_scope = (own or {}).get("variable_scope") or ""
        upper = end or now_iso8601()
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM node_runs WHERE workspace_root = ? AND id != ? "
                "AND COALESCE(node_type, '') NOT IN ('pipeline', 'fan-out') "
                "AND start_timestamp <= ? AND COALESCE(end_timestamp, ?) >= ?",
                (workspace_root, node_run_id, upper, upper, start),
            ).fetchall()
        concurrent = [dict(row) for row in rows]
        if own_scope:
            concurrent = [
                row
                for row in concurrent
                if not (row.get("variable_scope") or "").startswith(own_scope + "/")
            ]
        return concurrent

    # ------------------------------------------------------------------
    # Message Batches jobs (REQ-PIPELINE-131)
    # ------------------------------------------------------------------

    def create_batch_job(
        self, run_id: str, node_id: str, batch_id: str, request_count: int
    ) -> dict:
        """Record the Message Batches job a batch node of a run submitted.

        One job per (run, node): every branch invocation of the node shares it.
        The job starts `in_progress` and is stamped with its submission time.

        Raises:
            sqlite3.IntegrityError: if the run does not exist or already has a job for the node.
        """
        job = {
            "id": new_batch_job_id(),
            "run_id": run_id,
            "node_id": node_id,
            "batch_id": batch_id,
            "request_count": request_count,
            "submitted_at": now_iso8601(),
            "status": "in_progress",
            "ended_at": None,
        }
        with self._lock:
            conn = self._connect()
            try:
                conn.execute(
                    "INSERT INTO batch_jobs "
                    "(id, run_id, node_id, batch_id, request_count, submitted_at, status, ended_at) "
                    "VALUES (:id, :run_id, :node_id, :batch_id, :request_count, :submitted_at, "
                    ":status, :ended_at)",
                    job,
                )
                conn.commit()
            finally:
                conn.close()
        return job

    def link_node_run_to_batch_job(self, node_run_id: str, batch_job_id: str) -> None:
        """Link a request's node run to its batch job; the node run id is the request's custom_id."""
        with self._lock:
            conn = self._connect()
            try:
                conn.execute(
                    "UPDATE node_runs SET batch_job_id = ? WHERE id = ?",
                    (batch_job_id, node_run_id),
                )
                conn.commit()
            finally:
                conn.close()

    def get_batch_job(self, batch_job_id: str) -> dict | None:
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM batch_jobs WHERE id = ?", (batch_job_id,)).fetchone()
        return dict(row) if row is not None else None

    def list_batch_jobs(self, run_id: str) -> list[dict]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM batch_jobs WHERE run_id = ? ORDER BY submitted_at, id", (run_id,)
            ).fetchall()
        return [dict(row) for row in rows]

    def list_open_batch_jobs(self) -> list[dict]:
        """Every `in_progress` job across all runs, oldest submission first."""
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM batch_jobs WHERE status = 'in_progress' ORDER BY submitted_at, id"
            ).fetchall()
        return [dict(row) for row in rows]

    def mark_batch_job_ended(self, batch_job_id: str) -> bool:
        """Record that the provider ended the job; `False` when it was no longer `in_progress`."""
        return self._close_batch_job(batch_job_id, "ended")

    def mark_batch_job_cancelled(self, batch_job_id: str) -> bool:
        """Record that the job was cancelled; `False` when it was no longer `in_progress`."""
        return self._close_batch_job(batch_job_id, "cancelled")

    def _close_batch_job(self, batch_job_id: str, final_status: str) -> bool:
        with self._lock:
            conn = self._connect()
            try:
                cursor = conn.execute(
                    "UPDATE batch_jobs SET status = ?, ended_at = ? "
                    "WHERE id = ? AND status = 'in_progress'",
                    (final_status, now_iso8601(), batch_job_id),
                )
                conn.commit()
                changed = cursor.rowcount > 0
            finally:
                conn.close()
        return changed

    def find_waiting_batch_node_run(self, run_id: str, node_id: str) -> dict | None:
        """The `waiting_for_batch` node run of a batch node in a run, or `None`."""
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM node_runs WHERE run_id = ? AND node_id = ? AND status = ? "
                "ORDER BY start_timestamp, id LIMIT 1",
                (run_id, node_id, NodeRunStatus.WAITING_FOR_BATCH.value),
            ).fetchone()
        return dict(row) if row is not None else None

    def find_completed_node_run(
        self, run_id: str, node_id: str, attempt: int | None = None
    ) -> dict | None:
        """The newest `completed` node run of a node in a run, or `None`.

        With *attempt* only a node run of that attempt counts.
        """
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM node_runs WHERE run_id = ? AND node_id = ? AND status = ? "
                "AND (? IS NULL OR attempt = ?) "
                "ORDER BY start_timestamp DESC, id DESC LIMIT 1",
                (run_id, node_id, NodeRunStatus.COMPLETED.value, attempt, attempt),
            ).fetchone()
        return dict(row) if row is not None else None

    def highest_attempt(self, run_id: str, node_ids: Sequence[str], variable_scope: str) -> int:
        """The highest attempt recorded for any of *node_ids* in one scope, 0 without a record."""
        placeholders = ",".join("?" for _ in node_ids)
        with self._connect() as conn:
            row = conn.execute(
                "SELECT COALESCE(MAX(attempt), 0) AS attempt FROM node_runs "
                f"WHERE run_id = ? AND variable_scope = ? AND node_id IN ({placeholders})",
                (run_id, variable_scope, *node_ids),
            ).fetchone()
        return row["attempt"]

    def load_assistant_session_messages(self, session_id: str) -> list[dict[str, str]]:
        """Return the message history of an in-process assistant session, oldest first."""
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT role, content FROM assistant_session_messages "
                "WHERE session_id = ? ORDER BY seq",
                (session_id,),
            ).fetchall()
        return [{"role": row["role"], "content": row["content"]} for row in rows]

    def append_assistant_session_messages(
        self, session_id: str, messages: list[dict[str, str]]
    ) -> None:
        """Append messages to the end of an in-process assistant session's history."""
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                next_seq = conn.execute(
                    "SELECT COALESCE(MAX(seq), -1) + 1 FROM assistant_session_messages "
                    "WHERE session_id = ?",
                    (session_id,),
                ).fetchone()[0]
                conn.executemany(
                    "INSERT INTO assistant_session_messages (session_id, seq, role, content) "
                    "VALUES (?, ?, ?, ?)",
                    [
                        (session_id, next_seq + offset, message["role"], message["content"])
                        for offset, message in enumerate(messages)
                    ],
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def run_has_batch_jobs(self, run_id: str) -> bool:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT 1 FROM batch_jobs WHERE run_id = ? LIMIT 1", (run_id,)
            ).fetchone()
        return row is not None

    def append_invocation_usage(
        self,
        *,
        run_id: str,
        node_run_id: str,
        node_id: str,
        invocation_kind: str,
        outcome_status: str,
        usage_reported: bool,
        attempt_number: int | None = None,
        usage_input_tokens: int | None = None,
        usage_output_tokens: int | None = None,
        usage_cache_creation_tokens: int | None = None,
        usage_cache_read_tokens: int | None = None,
        usage_thinking_tokens: int | None = None,
        reported_cost: float | None = None,
        served_model: str | None = None,
        toplevel_input_tokens: int | None = None,
        toplevel_output_tokens: int | None = None,
        toplevel_cost: float | None = None,
        cache_lapse: CacheLapse | None = None,
        session_id: str | None = None,
        resumed_session_id: str | None = None,
        session_input_tokens: int | None = None,
        session_output_tokens: int | None = None,
        session_cache_creation_tokens: int | None = None,
        session_cache_read_tokens: int | None = None,
        session_thinking_tokens: int | None = None,
        session_cost: float | None = None,
        reported_cost_scope: str | None = None,
        usage_partial: bool = False,
        partial_cause: str | None = None,
    ) -> str:
        """Append one row to the `node_run_usage` ledger (REQ-PIPELINE-082, AC-001).

        Called once per AI-tool invocation attempt, across all six
        `invocation_kind` values -- a node run that retries (schema-invalid
        output, review-rejected rerun, watchdog recovery, ...) appends one row
        per attempt rather than overwriting a prior one; the ledger is
        append-only (enforced by `trg_node_run_usage_append_only`). Callers
        distinguish "the AI tool reported no usage at all" (`usage_reported =
        False`, every token column left `None`) from "it reported and the
        measured value happened to be zero" (`usage_reported = True`, token
        columns hold integers, possibly `0`) per AC-002. Returns the new
        row's id.

        `attempt_number` defaults to `None`, in which case this method
        computes it itself as `1 + MAX(attempt_number)` for every existing
        row on this `node_run_id` (0 when there is none yet) -- callers that
        reuse the same `node_run_id` across retries (schema-invalid output,
        review-rejected rerun, watchdog recovery) never need to track their
        own attempt counter; the ledger is the single source of truth for
        it. A caller may still pass an explicit value (e.g. a test seeding
        specific rows out of order).

        REQ-PIPELINE-111: `usage_*` hold this invocation's own figures; the
        `session_*` columns hold the tool's session-cumulative figures for a
        resumed invocation, and `reported_cost_scope` (`own`,
        `session_cumulative` or None for a legacy row) states what
        `reported_cost` is. An unknown scope raises `ValueError`.

        REQ-BUG-034: `usage_partial` marks a row written for an agent call the
        engine ended; its token columns hold what the agent reported up to the end
        (zero when it reported nothing) and `partial_cause` names why, one of
        :data:`PARTIAL_USAGE_CAUSES`. A partial row names its cause and a row that
        names a cause is partial; anything else raises `ValueError`.

        This is a raw append; it does not itself update the `node_runs`
        derived cache -- call :meth:`refresh_node_run_usage_cache` afterwards
        for that.
        """
        if reported_cost_scope is not None and reported_cost_scope not in REPORTED_COST_SCOPES:
            raise ValueError(
                f"reported_cost_scope must be one of {sorted(REPORTED_COST_SCOPES)} or None, "
                f"got {reported_cost_scope!r}"
            )
        if usage_partial != (partial_cause is not None) or (
            partial_cause is not None and partial_cause not in PARTIAL_USAGE_CAUSES
        ):
            raise ValueError(
                f"a partial row names one cause of {sorted(PARTIAL_USAGE_CAUSES)} and a row "
                f"without a cause is not partial, got usage_partial={usage_partial!r}, "
                f"partial_cause={partial_cause!r}"
            )
        usage_id = new_usage_id()
        with self._connect() as conn:
            if attempt_number is None:
                row = conn.execute(
                    "SELECT COALESCE(MAX(attempt_number), 0) + 1 AS next_attempt "
                    "FROM node_run_usage WHERE node_run_id = ?",
                    (node_run_id,),
                ).fetchone()
                attempt_number = row["next_attempt"]
            conn.execute(
                "INSERT INTO node_run_usage ("
                "id, run_id, node_run_id, node_id, attempt_number, "
                "invocation_kind, outcome_status, usage_reported, "
                "usage_input_tokens, usage_output_tokens, "
                "usage_cache_creation_tokens, usage_cache_read_tokens, "
                "usage_thinking_tokens, reported_cost, served_model, "
                "toplevel_input_tokens, toplevel_output_tokens, toplevel_cost, "
                "cache_lapse_predecessor, cache_lapse_elapsed_seconds, "
                "cache_lapse_ttl_seconds, session_id, resumed_session_id, "
                "session_input_tokens, session_output_tokens, "
                "session_cache_creation_tokens, session_cache_read_tokens, "
                "session_thinking_tokens, session_cost, reported_cost_scope, "
                "usage_partial, partial_cause, created_at"
                ") VALUES (" + ", ".join(["?"] * 33) + ")",
                (
                    usage_id,
                    run_id,
                    node_run_id,
                    node_id,
                    attempt_number,
                    invocation_kind,
                    outcome_status,
                    1 if usage_reported else 0,
                    usage_input_tokens,
                    usage_output_tokens,
                    usage_cache_creation_tokens,
                    usage_cache_read_tokens,
                    usage_thinking_tokens,
                    reported_cost,
                    served_model,
                    toplevel_input_tokens,
                    toplevel_output_tokens,
                    toplevel_cost,
                    cache_lapse.predecessor_node_id if cache_lapse else None,
                    cache_lapse.elapsed_seconds if cache_lapse else None,
                    cache_lapse.effective_ttl_seconds if cache_lapse else None,
                    session_id,
                    resumed_session_id,
                    session_input_tokens,
                    session_output_tokens,
                    session_cache_creation_tokens,
                    session_cache_read_tokens,
                    session_thinking_tokens,
                    session_cost,
                    reported_cost_scope,
                    1 if usage_partial else 0,
                    partial_cause,
                    now_iso8601(),
                ),
            )
        return usage_id

    def list_invocation_usage(self, run_id: str, node_run_id: str | None = None) -> list[dict]:
        """Return ledger rows for `run_id`, oldest first.

        Narrows to a single node run when `node_run_id` is given.
        """
        query = "SELECT * FROM node_run_usage WHERE run_id = ?"
        params: list[str] = [run_id]
        if node_run_id is not None:
            query += " AND node_run_id = ?"
            params.append(node_run_id)
        query += " ORDER BY created_at, rowid"
        with self._connect() as conn:
            rows = conn.execute(query, params).fetchall()
        return [dict(row) for row in rows]

    def list_call_node_usage(self, run_id: str) -> list[dict]:
        """Return, per call node run, the usage of every node run it called (REQ-PIPELINE-126 AC-006).

        A ``pipeline`` node runs its callee under this run, so the ledger holds the
        callee's rows under the callee's own node ids; this attributes them to the
        call node. See :func:`artalized_pipeline.usage_rollup.query_call_node_usage`.
        """
        with self._connect() as conn:
            return query_call_node_usage(conn, run_id)

    def latest_session_cumulative(self, session_id: str) -> dict | None:
        """Return the newest session-cumulative figures recorded for `session_id`.

        REQ-PIPELINE-111 (D-9): the predecessor lookup for a resumed
        invocation. Takes the most recent ledger row that reported usage under
        this session id and returns per field the row's `session_*` figure,
        falling back to its own `usage_*` figure (a fresh session's own figures
        are its cumulative figures). `None` when no such row exists.
        """
        with self._connect() as conn:
            row = conn.execute(
                "SELECT "
                "COALESCE(session_input_tokens, usage_input_tokens) AS input_tokens, "
                "COALESCE(session_output_tokens, usage_output_tokens) AS output_tokens, "
                "COALESCE(session_cache_creation_tokens, usage_cache_creation_tokens) "
                "AS cache_creation_tokens, "
                "COALESCE(session_cache_read_tokens, usage_cache_read_tokens) "
                "AS cache_read_tokens, "
                "COALESCE(session_thinking_tokens, usage_thinking_tokens) AS thinking_tokens, "
                "COALESCE(session_cost, reported_cost) AS cost "
                "FROM node_run_usage WHERE session_id = ? AND usage_reported = 1 "
                "ORDER BY created_at DESC, rowid DESC LIMIT 1",
                (session_id,),
            ).fetchone()
        return None if row is None else dict(row)

    def append_turns_for_usage(self, usage_id: str, turns: list) -> int:
        """Persist per-turn rows for the invocation ledger row `usage_id`.

        REQ-PIPELINE-090 (AC-006). Run, node and attempt are read from the
        usage row so a turn can never disagree with its invocation. Each
        element of `turns` is a :class:`node_turns.NodeTurn`. Returns the
        number of rows written.
        """
        if not turns:
            return 0
        with self._connect() as conn:
            usage_row = conn.execute(
                "SELECT run_id, node_run_id, node_id, attempt_number "
                "FROM node_run_usage WHERE id = ?",
                (usage_id,),
            ).fetchone()
            if usage_row is None:
                return 0
            created_at = now_iso8601()
            conn.executemany(
                "INSERT INTO node_run_turns ("
                "id, run_id, node_run_id, node_id, attempt_number, turn_index, "
                "turn_kind, prompt_source, tool_name, cache_read_tokens, "
                "cache_write_tokens, input_tokens, output_tokens, "
                "sub_agent_tool_use_id, sub_agent_type, sub_agent_parent_turn_index, "
                "created_at"
                ") VALUES (" + ", ".join(["?"] * 17) + ")",
                [
                    (
                        new_usage_id(),
                        usage_row["run_id"],
                        usage_row["node_run_id"],
                        usage_row["node_id"],
                        usage_row["attempt_number"],
                        turn.turn_index,
                        turn.turn_kind,
                        turn.prompt_source,
                        turn.tool_name,
                        turn.cache_read_tokens,
                        turn.cache_write_tokens,
                        turn.input_tokens,
                        turn.output_tokens,
                        turn.sub_agent_tool_use_id,
                        turn.sub_agent_type,
                        turn.sub_agent_parent_turn_index,
                        created_at,
                    )
                    for turn in turns
                ],
            )
        return len(turns)

    def record_offered_context(self, usage_id: str, offered) -> bool:
        """Persist the offered-context row for the invocation ledger row `usage_id`.

        REQ-PLATFORM-062 (AC-001). Run, node and attempt are read from the
        usage row so the report can never disagree with its invocation.
        `offered` is an :class:`offered_context.OfferedContext`; unknown (None)
        lists and unknown component figures are stored as SQL NULL, never as an
        empty list or zero. A dict `prefix_derivation` (one method label per
        figure, REQ-PIPELINE-111) is stored as sorted JSON; a str verbatim.
        """
        with self._connect() as conn:
            usage_row = conn.execute(
                "SELECT run_id, node_run_id, node_id, attempt_number "
                "FROM node_run_usage WHERE id = ?",
                (usage_id,),
            ).fetchone()
            if usage_row is None:
                return False

            def as_json(value):
                return None if value is None else json.dumps(value)

            derivation = offered.prefix_derivation
            encoded_derivation = (
                json.dumps(derivation, sort_keys=True)
                if isinstance(derivation, dict)
                else derivation
            )

            conn.execute(
                "INSERT INTO node_run_offered_context ("
                "id, run_id, node_run_id, node_id, attempt_number, source, "
                "builtin_tools, mcp_servers, instruction_files, "
                "instruction_files_best_effort, prefix_tokens, prefix_derivation, "
                "prefix_assistant_base_tokens, prefix_mcp_tool_schema_tokens, "
                "prefix_instruction_file_tokens, prefix_listing_tokens, "
                "prefix_node_prompt_tokens, prefix_unattributed_tokens, "
                "prefix_instruction_sources, "
                "created_at) VALUES (" + ", ".join(["?"] * 20) + ")",
                (
                    new_usage_id(),
                    usage_row["run_id"],
                    usage_row["node_run_id"],
                    usage_row["node_id"],
                    usage_row["attempt_number"],
                    offered.source,
                    as_json(offered.builtin_tools),
                    as_json(offered.mcp_servers),
                    as_json(offered.instruction_files),
                    1 if offered.instruction_files_best_effort else 0,
                    offered.prefix_tokens,
                    encoded_derivation,
                    offered.prefix_assistant_base_tokens,
                    offered.prefix_mcp_tool_schema_tokens,
                    offered.prefix_instruction_file_tokens,
                    offered.prefix_listing_tokens,
                    offered.prefix_node_prompt_tokens,
                    offered.prefix_unattributed_tokens,
                    as_json(offered.prefix_instruction_sources),
                    now_iso8601(),
                ),
            )
        return True

    def list_offered_context(self, run_id: str, node_id: str | None = None) -> list[dict]:
        """Return offered-context rows for `run_id` (JSON columns decoded), oldest first."""
        query = "SELECT * FROM node_run_offered_context WHERE run_id = ?"
        params: list = [run_id]
        if node_id is not None:
            query += " AND node_id = ?"
            params.append(node_id)
        query += " ORDER BY attempt_number, created_at, rowid"
        with self._connect() as conn:
            rows = conn.execute(query, params).fetchall()
        decoded = []
        for row in rows:
            item = dict(row)
            for column in (
                "builtin_tools",
                "mcp_servers",
                "instruction_files",
                "prefix_instruction_sources",
            ):
                item[column] = None if item[column] is None else json.loads(item[column])
            item["instruction_files_best_effort"] = bool(item["instruction_files_best_effort"])
            item["prefix_derivation"] = _decode_prefix_derivation(item["prefix_derivation"])
            decoded.append(item)
        return decoded

    def record_invocation_transcript(
        self, usage_id: str, command: list[str], transcript: str, stderr: str
    ) -> bool:
        """Persist the redacted transcript of the invocation ledger row `usage_id`.

        REQ-PIPELINE-111 (AC-004). Run, node and attempt are read from the
        usage row. Large `transcript` / `stderr` text goes through the history
        blob store and is registered under the node run's blob references, so
        the size-cap retention removes it with the execution's other detail.
        Callers pass already-redacted text; this method stores it as given.
        """
        with self._connect() as conn:
            usage_row = conn.execute(
                "SELECT run_id, node_run_id, node_id, attempt_number "
                "FROM node_run_usage WHERE id = ?",
                (usage_id,),
            ).fetchone()
            if usage_row is None:
                return False
            attempt = usage_row["attempt_number"]
            stored_transcript = self._blob_if_large(transcript)
            stored_stderr = self._blob_if_large(stderr)
            conn.execute(
                "INSERT INTO node_run_transcripts ("
                "id, usage_id, run_id, node_run_id, node_id, attempt_number, "
                "command, transcript, stderr, created_at"
                ") VALUES (" + ", ".join(["?"] * 10) + ")",
                (
                    new_usage_id(),
                    usage_id,
                    usage_row["run_id"],
                    usage_row["node_run_id"],
                    usage_row["node_id"],
                    attempt,
                    json.dumps(command),
                    stored_transcript,
                    stored_stderr,
                    now_iso8601(),
                ),
            )
            record_blob_reference(
                conn, usage_row["node_run_id"], f"transcript/{attempt}", stored_transcript
            )
            record_blob_reference(
                conn, usage_row["node_run_id"], f"transcript_stderr/{attempt}", stored_stderr
            )
        return True

    def record_replay_snapshot(self, node_run_id: str, **parts: str | None) -> bool:
        """Create or extend the replay snapshot of a node run (REQ-PIPELINE-108 AC-006).

        `parts` names any of `rendered_prompt`, `session_transcript` and
        `workspace_diff`; a part passed as `None` records "nothing to capture".
        Large text goes through the history blob store and is registered under
        the node run's blob references so the size-cap retention prunes it with
        the execution. Best-effort: a storage failure returns `False` and never
        fails the node.
        """
        return capture_parts(
            self._db_path, node_run_id, parts, threshold_bytes=self._blob_threshold_bytes
        )

    def list_invocation_transcripts(self, node_run_id: str) -> list[dict]:
        """Return the stored transcripts of one node run by attempt (blob text resolved)."""
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM node_run_transcripts WHERE node_run_id = ? "
                "ORDER BY attempt_number, created_at, rowid",
                (node_run_id,),
            ).fetchall()
        decoded = []
        for row in rows:
            item = resolve_blob_fields(self._blob_root, dict(row), ("transcript", "stderr"))
            item["command"] = json.loads(item["command"])
            decoded.append(item)
        return decoded

    def list_node_run_turns(
        self, run_id: str, node_id: str, attempt_number: int | None = None
    ) -> list[dict]:
        """Return the ordered turns of one node invocation (latest attempt by default)."""
        with self._connect() as conn:
            if attempt_number is None:
                row = conn.execute(
                    "SELECT MAX(attempt_number) AS latest FROM node_run_turns "
                    "WHERE run_id = ? AND node_id = ?",
                    (run_id, node_id),
                ).fetchone()
                attempt_number = row["latest"]
            if attempt_number is None:
                return []
            rows = conn.execute(
                "SELECT * FROM node_run_turns WHERE run_id = ? AND node_id = ? "
                "AND attempt_number = ? ORDER BY sub_agent_tool_use_id IS NOT NULL, "
                "turn_index, rowid",
                (run_id, node_id, attempt_number),
            ).fetchall()
        return [dict(row) for row in rows]

    def aggregate_node_usage(self, node_run_id: str) -> dict:
        """Sum ledger rows for one node run into a single usage summary.

        Returns `None` for every usage/cost column, and `usage_reported =
        False`, when no ledger row for this node run has `usage_reported =
        1` -- SQL `SUM` over an all-`NULL` column already yields `NULL`, so
        this is a direct read of that aggregate, never a `COALESCE` to `0`
        (AC-002). REQ-PIPELINE-111 (AC-003): tokens sum the rows' own `usage_*`
        figures; `reported_cost` sums only rows whose scope is `own` or NULL
        (legacy), so a session-cumulative cost is never added to a total.

        REQ-BUG-034: a partial row (an agent call the engine ended) is an ordinary
        counted row; the server's read side marks the node run partial from the rows.
        """
        with self._connect() as conn:
            row = conn.execute(
                "SELECT "
                "SUM(usage_input_tokens) AS usage_input_tokens, "
                "SUM(usage_output_tokens) AS usage_output_tokens, "
                "SUM(usage_cache_creation_tokens) AS usage_cache_creation_tokens, "
                "SUM(usage_cache_read_tokens) AS usage_cache_read_tokens, "
                "SUM(usage_thinking_tokens) AS usage_thinking_tokens, "
                f"{_OWN_COST_SUM} AS reported_cost, "
                "MAX(usage_reported) AS any_usage_reported "
                "FROM node_run_usage WHERE node_run_id = ? AND usage_reported = 1",
                (node_run_id,),
            ).fetchone()
        return {
            "usage_reported": bool(row["any_usage_reported"]),
            "usage_input_tokens": row["usage_input_tokens"],
            "usage_output_tokens": row["usage_output_tokens"],
            "usage_cache_creation_tokens": row["usage_cache_creation_tokens"],
            "usage_cache_read_tokens": row["usage_cache_read_tokens"],
            "usage_thinking_tokens": row["usage_thinking_tokens"],
            "reported_cost": row["reported_cost"],
        }

    def aggregate_run_usage(self, run_id: str) -> dict:
        """Sum every ledger row for `run_id` into a single run-level summary.

        Same NULL-vs-zero and own-figures-only semantics as
        :meth:`aggregate_node_usage`.
        """
        with self._connect() as conn:
            row = conn.execute(
                "SELECT "
                "SUM(usage_input_tokens) AS usage_input_tokens, "
                "SUM(usage_output_tokens) AS usage_output_tokens, "
                "SUM(usage_cache_creation_tokens) AS usage_cache_creation_tokens, "
                "SUM(usage_cache_read_tokens) AS usage_cache_read_tokens, "
                "SUM(usage_thinking_tokens) AS usage_thinking_tokens, "
                f"{_OWN_COST_SUM} AS reported_cost, "
                "MAX(usage_reported) AS any_usage_reported "
                "FROM node_run_usage WHERE run_id = ? AND usage_reported = 1",
                (run_id,),
            ).fetchone()
        return {
            "usage_reported": bool(row["any_usage_reported"]),
            "usage_input_tokens": row["usage_input_tokens"],
            "usage_output_tokens": row["usage_output_tokens"],
            "usage_cache_creation_tokens": row["usage_cache_creation_tokens"],
            "usage_cache_read_tokens": row["usage_cache_read_tokens"],
            "usage_thinking_tokens": row["usage_thinking_tokens"],
            "reported_cost": row["reported_cost"],
        }

    def refresh_node_run_usage_cache(self, node_run_id: str) -> None:
        """Recompute `node_runs.usage_*` from the ledger (REQ-PIPELINE-082, OQ-001).

        `node_runs.usage_*` / `reported_cost` / `served_model` are now only a
        derived cache of the `node_run_usage` ledger, kept for cheap reads by
        existing single-node-run queries; the ledger itself remains the
        single source of truth. `served_model` is taken from the
        latest-inserted ledger row that reported usage, since a retried node
        run may switch served model across attempts. A missing `node_run_id`
        is a silent no-op, matching :meth:`set_node_run_pid`'s convention.
        """
        summary = self.aggregate_node_usage(node_run_id)
        with self._connect() as conn:
            served_model_row = conn.execute(
                "SELECT served_model FROM node_run_usage "
                "WHERE node_run_id = ? AND usage_reported = 1 "
                "ORDER BY created_at DESC, rowid DESC LIMIT 1",
                (node_run_id,),
            ).fetchone()
            served_model = served_model_row["served_model"] if served_model_row else None
            conn.execute(
                "UPDATE node_runs SET "
                "usage_input_tokens = ?, usage_output_tokens = ?, "
                "usage_cache_creation_tokens = ?, usage_cache_read_tokens = ?, "
                "usage_thinking_tokens = ?, reported_cost = ?, served_model = ? "
                "WHERE id = ?",
                (
                    summary["usage_input_tokens"],
                    summary["usage_output_tokens"],
                    summary["usage_cache_creation_tokens"],
                    summary["usage_cache_read_tokens"],
                    summary["usage_thinking_tokens"],
                    summary["reported_cost"],
                    served_model,
                    node_run_id,
                ),
            )

    def _blob_if_large(self, text: str | None) -> str | None:
        """Return *text*, or its blob reference when blobs are enabled and it is large."""
        if text is None or self._blob_threshold_bytes is None:
            return text
        return store_if_large(self._blob_root, text, self._blob_threshold_bytes)

    def _inline_blob_output(self, row: dict) -> dict:
        """Replace blob-reference `output` / `output_detail` with the stored text."""
        return resolve_blob_fields(self._blob_root, row, ("output", "output_detail"))

    def list_node_runs(self, run_id: str) -> list[dict]:
        """Return every node run for ``run_id``, oldest attempt first.

        Ordered by :data:`FAILED_NODE_ORDER_BY` (start timestamp, `rowid` as a
        deterministic tie-breaker) so a caller selecting the run's causal
        failed node via `failure_reason.select_failed_node` sees rows in the
        order that rule requires -- the same ordering the server splices into
        its own `node_runs` query, so the two components cannot attribute a
        run to different nodes because of a scan-order difference.
        """
        with self._connect() as conn:
            rows = conn.execute(
                f"SELECT * FROM node_runs WHERE run_id = ? ORDER BY {FAILED_NODE_ORDER_BY}",
                (run_id,),
            ).fetchall()
        return [self._inline_blob_output(dict(row)) for row in rows]

    # ------------------------------------------------------------------
    # REQ-PLATFORM-030: Autonomous Pipeline Monitor pending-patch queue
    # ------------------------------------------------------------------

    def get_pending_node_patch(self, run_id: str, node_id: str) -> dict | None:
        """Return the pending autonomous-mode patch for `(run_id, node_id)`, or `None`.

        Called by the `run_pipeline` dispatch loop immediately before a node
        is executed. The row (if any) was written by the server's
        `propose_or_apply_node_amendment` MCP tool handler while the node had
        not yet reached this loop -- see `pending_node_patches` in
        `_SCHEMA_DDL` for the two-writer contract.
        """
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM pending_node_patches WHERE run_id = ? AND node_id = ?",
                (run_id, node_id),
            ).fetchone()
        return dict(row) if row is not None else None

    def delete_pending_node_patch(self, run_id: str, node_id: str) -> bool:
        """Consume (delete) the pending patch row for `(run_id, node_id)`.

        Called once the dispatch loop has read and applied the patch, so a
        stale row can never be re-applied to a later re-execution of the same
        node (e.g. an AC-008 output-validation retry). Returns True when a row
        was actually deleted.
        """
        with self._connect() as conn:
            cursor = conn.execute(
                "DELETE FROM pending_node_patches WHERE run_id = ? AND node_id = ?",
                (run_id, node_id),
            )
        return cursor.rowcount > 0

    # ------------------------------------------------------------------
    # Node-run output chunks (REQ-PIPELINE-058)
    # ------------------------------------------------------------------

    def append_output_chunk(
        self,
        node_run_id: str,
        run_id: str,
        seq: int | None,
        content: str,
        stream: str = "stdout",
    ) -> dict:
        """Persist one incremental output chunk for a node run.

        `seq` is a monotonic per-node-run ordinal that fixes the replay order
        and doubles as the server poll-loop high-water mark. Passing ``None``
        allocates the next ordinal atomically inside the write transaction —
        the safe choice when more than one producer appends to the same node
        run (e.g. an agent's streamed stdout interleaving with headline lines
        from the runtime headline file). The `(node_run_id, seq)` UNIQUE
        constraint makes reruns of an explicitly supplied ordinal a hard error
        rather than a silent duplicate.

        Raises:
            sqlite3.IntegrityError: if `node_run_id`/`run_id` do not exist or
                `(node_run_id, seq)` already exists.
        """
        chunk_id = new_output_chunk_id()
        created_at = now_iso8601()
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                if seq is None:
                    # Allocated inside the IMMEDIATE transaction so concurrent
                    # producers (across store instances and processes) cannot
                    # race the same ordinal.
                    seq = conn.execute(
                        "SELECT COALESCE(MAX(seq) + 1, 0) "
                        "FROM node_run_output_chunks WHERE node_run_id = ?",
                        (node_run_id,),
                    ).fetchone()[0]
                conn.execute(
                    "INSERT INTO node_run_output_chunks "
                    "(id, node_run_id, run_id, seq, stream, content, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (
                        chunk_id,
                        node_run_id,
                        run_id,
                        seq,
                        stream,
                        content,
                        created_at,
                    ),
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()
        return {
            "id": chunk_id,
            "node_run_id": node_run_id,
            "run_id": run_id,
            "seq": seq,
            "stream": stream,
            "content": content,
            "created_at": created_at,
        }

    def list_output_chunks(self, node_run_id: str) -> list[dict]:
        """Return all persisted output chunks for a node run, ordered by seq."""
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM node_run_output_chunks WHERE node_run_id = ? ORDER BY seq ASC",
                (node_run_id,),
            ).fetchall()
        return [dict(row) for row in rows]

    def max_output_chunk_seq(self, node_run_id: str) -> int | None:
        """Return the highest persisted ``seq`` for a node run, or ``None`` if none exist.

        Used by ``_ChunkSink`` (bug-012 fix) to resume the seq counter across
        AC-008 retry attempts that reuse the same ``node_run_id``: a fresh
        ``_ChunkSink`` built at the start of a retried attempt would otherwise
        start over at ``seq=0`` and collide with the prior attempt's rows
        under the ``UNIQUE(node_run_id, seq)`` constraint, silently dropping
        the retried attempt's streamed chunks.
        """
        with self._connect() as conn:
            row = conn.execute(
                "SELECT MAX(seq) AS max_seq FROM node_run_output_chunks WHERE node_run_id = ?",
                (node_run_id,),
            ).fetchone()
        return row["max_seq"] if row is not None and row["max_seq"] is not None else None

    def list_output_chunks_for_run(self, run_id: str) -> list[dict]:
        """Return all persisted output chunks for a run, ordered by seq.

        Used for post-run replay: the server surfaces the full reasoning /
        tool-call stream for a completed run's agent nodes.
        """
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM node_run_output_chunks "
                "WHERE run_id = ? ORDER BY node_run_id ASC, seq ASC",
                (run_id,),
            ).fetchall()
        return [dict(row) for row in rows]

    def record_node_run_recovery(
        self,
        node_run_id: str,
        *,
        attempt: int,
        max_attempts: int,
        binding: str,
        failure_reason: str | None = None,
    ) -> dict:
        """Mark a failed node run as under Agent Watchdog recovery (REQ-UI-114).

        Called by the engine immediately before each recovery cycle. The first
        call moves the node run `running -> recovering` (validated against the
        D5 table); a later call for the next attempt finds it already
        `recovering` and updates only the counter. `attempt`, `max_attempts`
        and `binding` (`skill` or `pipeline`) are written to the
        `recovery_*` columns on every call.

        `failure_reason` is the node's original failure, stored for the
        recovery window so the monitor can show it while recovery runs. It is
        sanitized here exactly as `transition_node_run` sanitizes it (callers
        never pre-sanitize) and written first-non-null-wins, so the terminal
        `failed` write that may follow keeps the same value.

        Never writes a terminal status: the single terminal write that ends
        the recovery stays with the engine's existing completion/failure path.

        Raises:
            ValueError: if `binding` is not a recovery binding kind, or the
                counter is not a positive attempt within `max_attempts`.
            InvalidStateTransition: if the node run is neither `running` nor
                `recovering`.
            EntityNotFound: if `node_run_id` does not exist.
        """
        if binding not in RECOVERY_BINDINGS:
            raise ValueError(
                f"recovery binding must be one of {sorted(RECOVERY_BINDINGS)} (got {binding!r})"
            )
        if max_attempts < 1 or not 1 <= attempt <= max_attempts:
            raise ValueError(
                f"recovery attempt {attempt} of {max_attempts} is not a valid attempt counter"
            )
        sanitized_failure_reason = (
            _sanitize_failure_message(failure_reason) if failure_reason is not None else None
        )
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT * FROM node_runs WHERE id = ?",
                    (node_run_id,),
                ).fetchone()
                if row is None:
                    raise EntityNotFound(f"node run not found: {node_run_id}")
                current = NodeRunStatus(row["status"])
                if (
                    current is not NodeRunStatus.RECOVERING
                    and NodeRunStatus.RECOVERING not in _VALID_NODE_RUN_TRANSITIONS[current]
                ):
                    raise InvalidStateTransition(
                        f"node run {node_run_id}: "
                        f"{current.value} -> {NodeRunStatus.RECOVERING.value} is not permitted"
                    )
                conn.execute(
                    "UPDATE node_runs SET status = ?, "
                    "recovery_attempt = ?, recovery_max_attempts = ?, recovery_binding = ?, "
                    "failure_reason = COALESCE(failure_reason, ?) WHERE id = ?",
                    (
                        NodeRunStatus.RECOVERING.value,
                        attempt,
                        max_attempts,
                        binding,
                        sanitized_failure_reason,
                        node_run_id,
                    ),
                )
                conn.commit()
                updated = dict(row)
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()
        updated["status"] = NodeRunStatus.RECOVERING.value
        updated["recovery_attempt"] = attempt
        updated["recovery_max_attempts"] = max_attempts
        updated["recovery_binding"] = binding
        if updated.get("failure_reason") is None:
            updated["failure_reason"] = sanitized_failure_reason
        return updated

    def record_node_run_prompt_resolution(self, node_run_id: str, resolution: dict) -> None:
        """Record the regions kept and dropped and the values substituted in a node run's instruction text (REQ-PIPELINE-143).

        Overwrites an earlier record of the same node run, so a retry of the node leaves the
        one record its text resolved to. Writes no status, so it is valid in any node-run state.

        Raises:
            EntityNotFound: if `node_run_id` does not exist.
        """
        with self._lock:
            conn = self._connect()
            try:
                cursor = conn.execute(
                    "UPDATE node_runs SET prompt_resolution = ? WHERE id = ?",
                    (json.dumps(resolution, sort_keys=True), node_run_id),
                )
                if cursor.rowcount == 0:
                    raise EntityNotFound(f"node run not found: {node_run_id}")
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def merge_node_run_prompt_resolution(
        self, node_run_id: str, resolution: dict, source: str
    ) -> None:
        """Add one instruction text's resolution to a node run's record, replacing that text's earlier entries (REQ-PIPELINE-143).

        A node's reference text resolves when a repair reads it, after the node ran, so its
        decisions join the record the node's start may already have written instead of
        replacing it. Entries of the same *source* are replaced, so each repair cycle of the
        node leaves the one record its text resolved to. Writes no status.

        Raises:
            EntityNotFound: if `node_run_id` does not exist.
        """
        with self._lock:
            conn = self._connect()
            try:
                row = conn.execute(
                    "SELECT prompt_resolution FROM node_runs WHERE id = ?", (node_run_id,)
                ).fetchone()
                if row is None:
                    raise EntityNotFound(f"node run not found: {node_run_id}")
                merged = _merged_prompt_resolution(row[0], resolution, source)
                conn.execute(
                    "UPDATE node_runs SET prompt_resolution = ? WHERE id = ?",
                    (json.dumps(merged, sort_keys=True), node_run_id),
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def record_node_run_served_by(self, node_run_id: str, served_by: str) -> None:
        """Record which path served a `single_shot` node run (REQ-FEATURE-004).

        `served_by` is `messages_api`, `messages_batch` or `claude_code_fallback`. Writes no status, so it is
        valid in any node-run state.

        Raises:
            EntityNotFound: if `node_run_id` does not exist.
        """
        with self._lock:
            conn = self._connect()
            try:
                cursor = conn.execute(
                    "UPDATE node_runs SET served_by = ? WHERE id = ?", (served_by, node_run_id)
                )
                if cursor.rowcount == 0:
                    raise EntityNotFound(f"node run not found: {node_run_id}")
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def record_node_run_recovery_output(
        self, node_run_id: str, *, attempt: int, output: str | None
    ) -> None:
        """Record one skill-bound Agent Watchdog recovery attempt's final output (REQ-UI-116).

        The output is stored on the failed node run in `recovery_outputs`, apart from the
        node's own `output`, so a reader can show the original attempt's output and each
        recovery invocation's output side by side. Recording an attempt again replaces that
        attempt's entry; entries stay ordered by attempt. Writes no status, so it is valid
        in any node-run state. A `None` output records an empty string: the attempt ran and
        returned nothing.

        Raises:
            EntityNotFound: if `node_run_id` does not exist.
        """
        text = output if output is not None else ""
        if len(text) > RECOVERY_OUTPUT_LIMIT:
            text = f"{text[:RECOVERY_OUTPUT_LIMIT]}\n[truncated: output exceeded {RECOVERY_OUTPUT_LIMIT} characters]"
        entry = {"attempt": attempt, "output": text}
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT recovery_outputs FROM node_runs WHERE id = ?", (node_run_id,)
                ).fetchone()
                if row is None:
                    raise EntityNotFound(f"node run not found: {node_run_id}")
                existing = json.loads(row["recovery_outputs"]) if row["recovery_outputs"] else []
                merged = [e for e in existing if e.get("attempt") != attempt] + [entry]
                merged.sort(key=lambda e: e["attempt"])
                conn.execute(
                    "UPDATE node_runs SET recovery_outputs = ? WHERE id = ?",
                    (json.dumps(merged), node_run_id),
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def resume_answered_node_run(self, node_run_id: str) -> bool:
        """Move a node run whose person answered from ``hitl_needed`` to ``running``; True when it moved.

        The server records the same move right after it stores the answer, so either side can be
        first. The status check and the write are one statement: a separate read followed by
        :meth:`transition_node_run` fails when the server's write lands between the two.
        """
        with self._lock:
            conn = self._connect()
            try:
                cursor = conn.execute(
                    "UPDATE node_runs SET status = ? WHERE id = ? AND status = ?",
                    (NodeRunStatus.RUNNING.value, node_run_id, NodeRunStatus.HITL_NEEDED.value),
                )
                conn.commit()
            finally:
                conn.close()
        return cursor.rowcount > 0

    def transition_node_run(
        self,
        node_run_id: str,
        new_status: NodeRunStatus | str,
        end_timestamp: str | None = None,
        failure_reason: str | None = None,
        output: str | None = None,
        output_detail: str | None = None,
        failure_diagnostic: str | None = None,
    ) -> dict:
        """Transition a node run's status, enforcing the D5 state machine.

        Terminal transitions auto-set `end_timestamp` unless one is provided.
        Passing an explicit `end_timestamp` on a non-terminal target
        (`hitl_needed`, `paused`, `recovering`, `running`) is rejected with
        `ValueError`, in parity with `transition_run`.

        A `recovering -> completed` transition (REQ-UI-114: the Agent Watchdog
        recovered the node) clears the original failure reason that
        `record_node_run_recovery` stored for the recovery window, so a
        recovered node reads exactly like any other completed node.

        `failure_reason` is persisted via `COALESCE` — first non-null write
        wins. Callers should pass it on terminal `failed` transitions to
        capture the error string for the monitor pane; passing it on
        success transitions is harmless (the column is just left NULL by
        the COALESCE since the engine already set it on the earlier failed
        path, which would never have reached success).

        `failure_reason` is sanitized (secret-shaped fragments redacted,
        length capped) before it is written -- see
        `_sanitize_failure_message` above (bug-006). This is the engine's
        only write path for node-failure reasons, so callers must never
        pre-sanitize; doing it here guarantees coverage regardless of which
        exception path produced the message.

        `output` / `output_detail` (REQ-PIPELINE-057) capture the node's
        execution result for the monitor pane. Unlike `failure_reason` they
        are written with a last-non-null-wins assignment (the engine writes
        them once on the COMPLETED transition), so passing `None` leaves the
        existing value untouched. `output` is the human-readable text;
        `output_detail` is a JSON blob with type-specific extras.

        `failure_diagnostic` (REQ-PIPELINE-072) is the composed failed-node
        diagnostic payload -- declared input/output contract beside observed
        values, granted capabilities -- as a JSON blob, written the same
        last-non-null-wins way as `output`/`output_detail`. `None` for every
        successful node run, which never composes one.

        Raises:
            InvalidStateTransition: if the transition is not permitted.
            ValueError: if `end_timestamp` is provided for a non-terminal target.
            EntityNotFound: if `node_run_id` does not exist.
        """
        target = NodeRunStatus(new_status)
        if target in _NON_TERMINAL_NODE_RUN_STATUSES and end_timestamp is not None:
            raise ValueError(
                f"end_timestamp may only be set on terminal transitions (got target={target.value})"
            )
        sanitized_failure_reason = (
            _sanitize_failure_message(failure_reason) if failure_reason is not None else None
        )
        stored_output = self._blob_if_large(output)
        stored_output_detail = self._blob_if_large(output_detail)
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT * FROM node_runs WHERE id = ?",
                    (node_run_id,),
                ).fetchone()
                if row is None:
                    raise EntityNotFound(f"node run not found: {node_run_id}")
                current = NodeRunStatus(row["status"])
                if target not in _VALID_NODE_RUN_TRANSITIONS[current]:
                    raise InvalidStateTransition(
                        f"node run {node_run_id}: "
                        f"{current.value} -> {target.value} is not permitted"
                    )
                effective_end = end_timestamp
                if target in _TERMINAL_NODE_RUN_STATUSES and effective_end is None:
                    effective_end = now_iso8601()
                if current is NodeRunStatus.RECOVERING and target is NodeRunStatus.COMPLETED:
                    conn.execute(
                        "UPDATE node_runs SET failure_reason = NULL WHERE id = ?",
                        (node_run_id,),
                    )
                conn.execute(
                    "UPDATE node_runs SET status = ?, "
                    "end_timestamp = COALESCE(?, end_timestamp), "
                    "failure_reason = COALESCE(failure_reason, ?), "
                    "output = COALESCE(?, output), "
                    "output_detail = COALESCE(?, output_detail), "
                    "failure_diagnostic = COALESCE(?, failure_diagnostic) WHERE id = ?",
                    (
                        target.value,
                        effective_end,
                        sanitized_failure_reason,
                        stored_output,
                        stored_output_detail,
                        failure_diagnostic,
                        node_run_id,
                    ),
                )
                record_blob_reference(conn, node_run_id, "output", stored_output)
                record_blob_reference(conn, node_run_id, "output_detail", stored_output_detail)
                conn.commit()
                updated = dict(row)
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()
        updated["status"] = target.value
        if effective_end is not None:
            updated["end_timestamp"] = effective_end
        if output is not None:
            updated["output"] = output
        if output_detail is not None:
            updated["output_detail"] = output_detail
        if failure_diagnostic is not None:
            updated["failure_diagnostic"] = failure_diagnostic
        if target in _TERMINAL_NODE_RUN_STATUSES:
            self._notify_terminal_node_run(updated)
        return updated
